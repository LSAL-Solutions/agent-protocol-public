"""Events: signed webhooks become events, every run's end is one, and an agent's subscription wakes its thread with
the event, as the person it acts for. On a bus in this process; `test_events_nats.py` runs the same against a real
JetStream."""

import asyncio
import hashlib
import hmac
import json
from typing import Annotated, TypedDict

import httpx
import pytest
from langchain_core.messages import AIMessage, AnyMessage
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from test_approvals import BOB, LEO, mailer_agent, say, started

from ap_server import events, webhooks
from ap_server.echo import echo_graph
from ap_server.main import create_app
from ap_server.registry import AgentSpec, Registry, ToolSpec

pytestmark = pytest.mark.anyio
SECRET = "s3cret"


class Chat(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


def watcher_graph():
    """Subscribes to merges of o/r when asked to watch; reports on each event it is woken with."""

    async def act(state, config):
        handle = config["configurable"]["aps_events"]
        text = state["messages"][-1].text
        if text == "watch":
            sub = await handle.subscribe("github.pull_request.merged", match={"repo": "o/r"}, note="merges of o/r")
            return {"messages": [AIMessage(f"watching {sub['id']}")]}
        if text.startswith("Event "):
            seen = json.loads(text.split("```json\n", 1)[1].rsplit("\n```", 1)[0])
            published = await handle.publish("merge_report", {"number": seen["data"]["number"]},
                                             in_reply_to=seen["id"])
            return {"messages": [AIMessage(f"reported {published['id']}")]}
        return {"messages": [AIMessage("ok")]}

    builder = StateGraph(Chat)
    builder.add_node("act", act)
    builder.add_edge(START, "act")
    return builder.compile()


def registry(bus=None):
    return Registry([AgentSpec("watcher", watcher_graph()), AgentSpec("echo", echo_graph()),
                     AgentSpec("mailer", mailer_agent())],
                    tools=[ToolSpec("send_email", effect="outward")], bus=bus or events.MemoryBus())


def client_for(r, sources=None):
    app = create_app(r, public_url="http://test", webhook_sources=sources)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def github_sources(tenant="default"):
    return webhooks.sources({"APS_WEBHOOKS": json.dumps({"github": {"tenant": tenant, "secret_env": "GH"},
                                                         "grafana": {"tenant": tenant, "secret_env": "GF"}}),
                             "GH": SECRET, "GF": SECRET})


def signed(body, header="X-Hub-Signature-256"):
    return {header: "sha256=" + hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()}


def merged_pr(number=7, repo="o/r"):
    return {"action": "closed", "repository": {"full_name": repo}, "sender": {"login": "leo"},
            "pull_request": {"number": number, "title": "Fix the cache", "html_url": f"https://github.com/{repo}/pull/7",
                             "user": {"login": "claude"}, "state": "closed", "draft": False, "merged": True,
                             "merged_by": {"login": "leo"}, "merged_at": "2026-10-08T07:20:00Z",
                             "base": {"ref": "main"}, "head": {"ref": "fix", "sha": "abc123"}, "labels": []}}


async def hook(client, payload, *, event="pull_request", delivery="d-1", headers=None):
    body = json.dumps(payload).encode()
    return await client.post("/webhooks/github", content=body,
                             headers={"X-GitHub-Event": event, "X-GitHub-Delivery": delivery,
                                      **signed(body), **(headers or {})})


async def settled(r):
    """Wait for every run in flight to end."""
    for _ in range(200):
        tasks = [run.task for run in r.runs.records.values() if run.task is not None and not run.task.done()]
        if not tasks:
            return
        await asyncio.wait(tasks)


def test_events_are_named_by_tenant_source_and_kind():
    e = events.event("acme", "github", "pull_request.merged", {"number": 7})
    assert events.subject("hx.prod", e) == "hx.prod.events.acme.github.pull_request.merged"
    assert events.matches("github.pull_request.*", "github.pull_request.merged")
    assert events.matches("github.>", "github.check_suite.completed") and events.matches("runs.*", "runs.error")
    assert not events.matches("github.pull_request.*", "github.pull_request_review.submitted")
    assert not events.matches("github.*", "github.pull_request.merged") and not events.matches("runs.>", "runs")
    assert events.contains({"repo": "o/r", "number": 7}, {"repo": "o/r"}) and not events.contains({}, {"repo": "o/r"})
    for bad in ("", "a..b", "a b", "a.>.b"):
        with pytest.raises(ValueError):
            events.tokens(bad, wildcards=True)
    with pytest.raises(ValueError):
        events.event("acme", "github", "pull request", {})


async def test_a_signed_github_merge_becomes_one_event_and_an_unsigned_one_none():
    r = registry()
    async with client_for(r, github_sources()) as client:
        accepted = await hook(client, merged_pr())
        again = await hook(client, merged_pr())                       # GitHub redelivers: the same event
        forged = await client.post("/webhooks/github", content=b"{}", headers={
            "X-GitHub-Event": "pull_request", "X-Hub-Signature-256": "sha256=00"})
        ping = await hook(client, {"zen": "Keep it simple."}, event="ping", delivery="d-0")
        unknown = await client.post("/webhooks/jira", content=b"{}")
        body = json.dumps({"kind": "alert.firing", "rule": "disk"}).encode()
        generic = await client.post("/webhooks/grafana", content=body, headers=signed(body, "X-Signature-256"))
    assert accepted.status_code == 202 and accepted.json()["subject"] == (
        "hx.dev.events.default.github.pull_request.merged")
    assert again.json()["duplicate"] and forged.status_code == 401 and ping.status_code == 200
    assert unknown.status_code == 404 and generic.status_code == 202
    merge, alert = r.events.bus.events
    assert merge["id"] == "d-1" and merge["kind"] == "pull_request.merged" and merge["data"]["merged_by"] == "leo"
    assert merge["data"]["number"] == 7 and merge["data"]["head_sha"] == "abc123"
    assert alert["source"] == "grafana" and alert["kind"] == "alert.firing" and alert["data"]["rule"] == "disk"


async def test_every_run_ends_with_an_event_in_its_tenant():
    r = registry()
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "echo", "input": say("hi")}, headers=LEO)
    run = done.json()["run"]
    [ended] = [e for e in r.events.bus.events if e["source"] == "runs"]
    assert ended["kind"] == "success" and ended["tenant"] == "default"
    assert ended["data"]["run_id"] == run["run_id"] and ended["origin"]["agent_id"] == "echo"


async def test_a_subscription_wakes_its_thread_as_its_person_and_the_agent_reports():
    r = registry()
    async with client_for(r, github_sources()) as client:
        thread = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        watching = await client.post("/runs/wait", json={"thread_id": thread, "agent_id": "watcher",
                                                         "input": say("watch")}, headers=LEO)
        assert watching.json()["run"]["status"] == "success"
        [sub] = await r.events.subscriptions("default", "watcher")
        assert sub["thread_id"] == thread and sub["user_id"] == "leo@example.com"

        await hook(client, merged_pr(number=8, repo="other/repo"), delivery="d-other")   # no match
        await hook(client, merged_pr(), delivery="d-7")
        delivered = []
        for e in list(r.events.bus.events):
            delivered += await r.events.deliver(r, e)
        await settled(r)
        assert [run.thread_id for run in delivered] == [thread]
        messages = (await r.threads.values(r.threads.records[thread]))["messages"]
        assert messages[-1]["content"].startswith("reported ")
        assert "d-7" in messages[-2]["content"] and "merges of o/r" in messages[-2]["content"]
        report = next(e for e in r.events.bus.events if e["source"] == "agent")
        assert report["kind"] == "watcher.merge_report" and report["data"] == {"number": 7}
        assert report["origin"]["in_reply_to"] == "d-7" and report["origin"]["thread_id"] == thread
        # Bob can't see Leo's thread; the delivery acted for Leo, so it could.
        assert (await client.get(f"/threads/{thread}", headers=BOB)).status_code == 404
        # The agent's own report, and its runs' ends, never wake it.
        assert await r.events.deliver(r, report) == []


async def test_an_event_reaches_only_its_tenants_subscriptions():
    r = registry()
    async with client_for(r, github_sources(tenant="acme")) as client:
        thread = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        await client.post("/runs/wait", json={"thread_id": thread, "agent_id": "watcher", "input": say("watch")},
                          headers=LEO)
        await hook(client, merged_pr())
    [merge] = [e for e in r.events.bus.events if e["source"] == "github"]
    assert merge["tenant"] == "acme" and await r.events.deliver(r, merge) == []


async def test_a_thread_waiting_on_a_person_keeps_its_question_and_the_event_starts_a_new_thread():
    r = registry()
    async with client_for(r) as client:
        thread = await started(client, "mailer", say("restart the cache"), LEO)
        caller = next(run.subject for run in r.runs.records.values() if run.thread_id == thread)
        handle = r.events.handle(caller, "mailer", thread, "run-1")
        await handle.subscribe("runs.*", match={"agent_id": "echo"})
        await client.post("/runs/wait", json={"agent_id": "echo", "input": say("hi")}, headers=LEO)
        [ended] = [e for e in r.events.bus.events if e["data"].get("agent_id") == "echo"]
        [run] = await r.events.deliver(r, ended)
        assert run.thread_id != thread
        await settled(r)
        assert r.threads.records[thread].status == "interrupted"
        assert r.threads.records[run.thread_id].user_id == "leo@example.com"


async def test_an_agent_lists_and_drops_only_its_own_subscriptions():
    r = registry()
    async with client_for(r) as client:
        await client.post("/runs/wait", json={"agent_id": "echo", "input": say("hi")}, headers=LEO)
    caller = next(iter(r.runs.records.values())).subject
    mine, theirs = r.events.handle(caller, "watcher@1", "t1", "r1"), r.events.handle(caller, "echo", "t2", "r2")
    sub = await mine.subscribe("github.>", wake=False)
    assert sub["thread_id"] is None and [s["id"] for s in await mine.subscriptions()] == [sub["id"]]
    assert await theirs.subscriptions() == [] and not await theirs.unsubscribe(sub["id"])
    assert await mine.unsubscribe(sub["id"]) and await mine.subscriptions() == []
    with pytest.raises(ValueError):
        await mine.subscribe("github pull")
    assert [e["kind"] for e in await mine.recent("runs.*")] == ["success"]


async def test_a_redelivered_event_starts_runs_only_where_none_started():
    r = registry()
    async with client_for(r) as client:
        await client.post("/runs/wait", json={"agent_id": "echo", "input": say("hi")}, headers=LEO)
        caller = next(iter(r.runs.records.values())).subject
        for agent in ("watcher", "echo", "gone"):
            await r.events.handle(caller, agent, "t1", "r1").subscribe("github.>", wake=False)
        start, refused = r.runs.start, []

        async def flaky(body, caller, **given):
            if body["agent_id"] == "echo" and not refused:
                refused.append(body)
                raise RuntimeError("the checkpointer blinked")
            return await start(body, caller, **given)

        r.runs.start = flaky
        merge = events.event("default", "github", "pull_request.merged", {"repo": "o/r", "number": 7})
        with pytest.raises(RuntimeError):
            await r.events.deliver(r, merge)  # watcher's run started; gone's was refused, for good
        [again] = await r.events.deliver(r, merge)
        assert again.agent_id == "echo" and await r.events.deliver(r, merge) == []
        await settled(r)
    woken = [run.agent_id for run in r.runs.records.values() if run.metadata.get("event_id") == merge["id"]]
    assert sorted(woken) == ["echo", "watcher"]


async def test_the_consumer_delivers_what_is_published():
    r = registry()
    async with client_for(r, github_sources()) as client:
        thread = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        await client.post("/runs/wait", json={"thread_id": thread, "agent_id": "watcher", "input": say("watch")},
                          headers=LEO)
        consumer = asyncio.create_task(r.events.keep(r))
        try:
            await hook(client, merged_pr(), delivery="d-9")
            for _ in range(100):
                if any(e["source"] == "agent" for e in r.events.bus.events):
                    break
                await asyncio.sleep(0.02)
        finally:
            consumer.cancel()
        await settled(r)
    assert any(e["source"] == "agent" and e["origin"]["in_reply_to"] == "d-9" for e in r.events.bus.events)


def test_webhook_sources_are_checked():
    with pytest.raises(ValueError):
        webhooks.sources({"APS_WEBHOOKS": json.dumps({"github": {"tenant": "acme", "secret_env": "MISSING"}})})
    with pytest.raises(ValueError):
        webhooks.sources({"APS_WEBHOOKS": json.dumps({"github": {"tenant": "ACME", "secret_env": "GH"}}), "GH": "x"})
    kind, data = webhooks.github_event("check_suite", {"action": "completed", "repository": {"full_name": "o/r"},
                                                       "check_suite": {"head_sha": "abc", "conclusion": "failure",
                                                                       "pull_requests": [{"number": 7}]}})
    assert kind == "check_suite.completed" and data["conclusion"] == "failure" and data["pull_requests"] == [7]


# ---- platforms' events, and the server's own subscriptions ----

PLATFORM_KEY = "quantlay-research-key"
PLATFORM = {"Authorization": f"Bearer {PLATFORM_KEY}"}


class Flow(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    workflow: str


RELEASE = {}  # a test's gate for `flow_graph`'s runs: the run waits until its event's id is set here


def flow_graph():
    """Answers with the workflow its input named and the event its config carries; waits for the test's say-so
    when the event asks it to."""

    async def act(state, config):
        e = config["configurable"].get("aps_event") or {}
        waits = RELEASE.get(e.get("id"))
        if waits is not None:
            await waits.wait()
        return {"messages": [AIMessage(f"workflow={state.get('workflow')} event={e.get('id')}")]}

    builder = StateGraph(Flow)
    builder.add_node("act", act)
    builder.add_edge(START, "act")
    return builder.compile()


def platform_registry(subscriptions=(), policy=None):
    from ap_server.identity import Identities

    ids = Identities(secret="test-secret", platforms={hashlib.sha256(PLATFORM_KEY.encode()).hexdigest(): {
        "platform_id": "quantlay-research", "tenant_id": "quantlay-research-lab"}})
    return Registry([AgentSpec("flow", flow_graph()), AgentSpec("echo", echo_graph())], identities=ids,
                    bus=events.MemoryBus(), subscriptions=subscriptions, **({"policy": policy} if policy else {}))


def game_report(**given):
    return events.declared(json.dumps([{"tenant_id": "quantlay-research-lab", "agent_id": "flow",
                                        "pattern": "quantlay-research.game.ready",
                                        "input": {"workflow": "quantlay-game-report"}, "note": "the game's report",
                                        **given}]), "default")


async def test_a_platform_posts_events_as_itself_in_its_own_tenant():
    from ap_server.policy import Policy

    r = platform_registry()
    async with client_for(r, github_sources()) as client:
        posted = await client.post("/events", headers=PLATFORM, json={
            "kind": "game.ready", "id": "lab:2026_06_DAL_PHI:pregame", "data": {"gameId": "2026_06_DAL_PHI"}})
        again = await client.post("/events", headers=PLATFORM, json={
            "kind": "game.ready", "id": "lab:2026_06_DAL_PHI:pregame", "data": {"gameId": "2026_06_DAL_PHI"}})
        person = await client.post("/events", headers=LEO, json={"kind": "game.ready", "data": {}})
        nobody = await client.post("/events", json={"kind": "game.ready", "data": {}})
        bad_kind = await client.post("/events", headers=PLATFORM, json={"kind": "game ready", "data": {}})
        extra = await client.post("/events", headers=PLATFORM, json={"kind": "a", "data": {}, "tenant": "x"})
        bad_data = await client.post("/events", headers=PLATFORM, json={"kind": "a", "data": [1]})
        bad_id = await client.post("/events", headers=PLATFORM, json={"kind": "a", "data": {}, "id": "a b"})
        too_large = await client.post("/events", headers=PLATFORM,
                                      json={"kind": "a", "data": {"x": "y" * 70_000}})
    assert posted.status_code == 202, posted.text
    assert posted.json() == {"id": "lab:2026_06_DAL_PHI:pregame", "duplicate": False,
                             "subject": "hx.dev.events.quantlay-research-lab.quantlay-research.game.ready"}
    assert again.json()["duplicate"] is True
    assert person.status_code == nobody.status_code == 403 and person.json()["code"] == "platforms_only"
    assert bad_kind.status_code == extra.status_code == bad_data.status_code == bad_id.status_code == 400
    assert too_large.status_code == 413
    [e] = r.events.bus.events
    assert (e["tenant"], e["source"], e["kind"]) == ("quantlay-research-lab", "quantlay-research", "game.ready")

    # A platform named like a webhook can't speak for it; the policy can keep a platform quiet.
    speaks_for = webhooks.sources({"APS_WEBHOOKS": json.dumps({"quantlay-research": {"tenant": "x", "secret_env": "S"}}),
                                   "S": SECRET})
    async with client_for(platform_registry(), speaks_for) as client:
        spoken = await client.post("/events", headers=PLATFORM, json={"kind": "game.ready", "data": {}})
    quiet = Policy('forbid (principal, action == Action::"event.publish", resource) '
                   'when { resource.kind == "game.ready" };')
    async with client_for(platform_registry(policy=quiet)) as client:
        denied = await client.post("/events", headers=PLATFORM, json={"kind": "game.ready", "data": {}})
        allowed = await client.post("/events", headers=PLATFORM, json={"kind": "week.ready", "data": {}})
    assert spoken.status_code == 403 and spoken.json()["code"] == "source_spoken_for"
    assert denied.status_code == 403 and denied.json()["code"] == "policy_deny" and allowed.status_code == 202


def test_declared_subscriptions_are_checked_and_keep_their_ids():
    [sub] = game_report()
    assert sub["id"].startswith("decl-") and sub["tenant"] == "quantlay-research-lab" and sub["declared"]
    assert sub["input"] == {"workflow": "quantlay-game-report"} and sub["concurrency"] is None
    assert game_report(concurrency=2, note="other")[0]["id"] == sub["id"]  # its limit and note aren't its identity
    assert game_report(input={"workflow": "other"})[0]["id"] != sub["id"]
    for bad, error in (({"input": {"messages": []}}, TypeError), ({"concurrency": 0}, ValueError),
                       ({"concurrency": True}, ValueError), ({"match": [1]}, TypeError), ({"every": 1}, ValueError),
                       ({"pattern": "a b"}, ValueError)):
        with pytest.raises(error):
            game_report(**bad)
    assert events.declared("", "default") == []


async def test_a_declared_subscription_starts_its_agent_on_its_input_with_the_event():
    [sub] = subs = game_report()
    r = platform_registry(subs)
    e = events.event("quantlay-research-lab", "quantlay-research", "game.ready", {"gameId": "G1"}, id="ready-1")
    other_tenant = events.event("quantlay-research-prod", "quantlay-research", "game.ready", {"gameId": "G1"})
    assert await r.events.deliver(r, other_tenant) == []
    [run] = await r.events.deliver(r, e)
    await settled(r)
    assert run.thread_id == events.delivery_thread(e, sub) and run.status == "success"
    assert run.metadata["subscription_id"] == sub["id"] and run.metadata["event_id"] == "ready-1"
    assert run.subject.identity == "platform:events" and run.subject.tenant_id == "quantlay-research-lab"
    messages = (await r.threads.values(r.threads.records[run.thread_id]))["messages"]
    assert messages[0]["content"].startswith("Event ready-1 matched your subscription")
    assert messages[-1]["content"] == "workflow=quantlay-game-report event=ready-1"
    assert run.event == e and (await r.events.subscriptions("quantlay-research-lab", "flow")) == [sub]


async def test_an_event_starts_one_run_per_subscription_even_after_a_restart():
    subs = game_report()
    r = platform_registry(subs)
    e = events.event("quantlay-research-lab", "quantlay-research", "game.ready", {"gameId": "G1"}, id="ready-1")
    [run] = await r.events.deliver(r, e)
    await settled(r)
    r.events.handled.clear()  # a new process remembers nothing it delivered: the runs it loaded say what was
    assert await r.events.deliver(r, e) == []
    assert [x.run_id for x in r.runs.records.values() if x.metadata.get("event_id") == "ready-1"] == [run.run_id]


async def test_an_event_that_arrives_as_the_server_stops_is_left_for_the_next():
    from ap_server.registry import Problem

    r = platform_registry(game_report())
    e = events.event("quantlay-research-lab", "quantlay-research", "game.ready", {"gameId": "G1"}, id="ready-2")
    r.runs.stopping = True
    with pytest.raises(Problem) as stopped:
        await r.events.deliver(r, e)  # raised: the consumer naks it, and JetStream delivers it again
    assert stopped.value.status == 503 and not r.runs.records and not r.events.handled
    r.runs.stopping = False  # the next process
    [run] = await r.events.deliver(r, e)
    await settled(r)
    assert run.status == "success"


async def test_a_subscription_holds_its_runs_to_its_concurrency_in_the_order_they_came():
    from ap_server.registry import RunRecord

    r = platform_registry(game_report(concurrency=1))
    first, second = (events.event("quantlay-research-lab", "quantlay-research", "game.ready", {"gameId": g},
                                  id=f"ready-{g}") for g in ("G1", "G2"))
    RELEASE.update({first["id"]: asyncio.Event(), second["id"]: asyncio.Event()})
    try:
        [one] = await r.events.deliver(r, first)
        [two] = await r.events.deliver(r, second)
        RELEASE[second["id"]].set()  # the second could finish at once; its turn still comes after the first's
        for _ in range(50):
            await asyncio.sleep(0.01)
        assert (one.status, two.status) == ("running", "pending")
        RELEASE[first["id"]].set()
        await settled(r)
    finally:
        RELEASE.clear()
    assert (one.status, two.status) == ("success", "success") and one.updated_at <= two.updated_at
    assert one.gate == two.gate == {"key": f"subscription:quantlay-research-lab:{one.metadata['subscription_id']}",
                                    "limit": 1}
    kept = RunRecord.restored(two.stored())  # what a restart resumes: its gate and its event
    assert kept.gate == two.gate and kept.event == second


async def test_a_platform_event_can_expire():
    r = platform_registry()
    async with client_for(r) as client:
        posted = await client.post("/events", headers=PLATFORM, json={
            "kind": "game.ready", "data": {}, "expires": "2026-10-19T20:15:00-04:00"})
        bad = [await client.post("/events", headers=PLATFORM, json={"kind": "game.ready", "data": {}, "expires": v})
               for v in ("2026-10-20T00:15:00", "kickoff", 1760919300)]
    assert posted.status_code == 202, posted.text
    assert r.events.bus.events[-1]["expires"] == "2026-10-20T00:15:00+00:00"  # kept in UTC
    assert [b.status_code for b in bad] == [400, 400, 400] and "offset" in bad[0].json()["message"]
    assert "expires" not in events.event("t", "s", "k", {})                   # none unless given


async def test_a_run_whose_event_expired_while_it_waited_ends_timeout_without_running():
    from datetime import UTC, datetime, timedelta

    from ap_server.registry import expired

    r = platform_registry(game_report(concurrency=1))
    soon = datetime.now(UTC)
    first, stale, fresh = (events.event("quantlay-research-lab", "quantlay-research", "game.ready", {"gameId": g},
                                        id=f"ready-{g}", expires=x)
                           for g, x in (("G1", None), ("G2", (soon - timedelta(minutes=1)).isoformat()),
                                        ("G3", (soon + timedelta(hours=1)).isoformat())))
    RELEASE.update({first["id"]: asyncio.Event()})
    try:
        [one] = await r.events.deliver(r, first)
        [two] = await r.events.deliver(r, stale)
        [three] = await r.events.deliver(r, fresh)
        for _ in range(20):
            await asyncio.sleep(0.01)
        assert (one.status, two.status, three.status) == ("running", "pending", "pending")
        RELEASE[first["id"]].set()  # the first ends: the stale run's turn comes after its moment, the fresh one's before
        await settled(r)
    finally:
        RELEASE.clear()
    assert (one.status, two.status, three.status) == ("success", "timeout", "success")
    assert two.error.startswith(f"its event expired at {stale['expires']}") and not two.events  # its graph never ran
    assert two.updated_at <= three.updated_at                                  # it passed the turn on
    assert {(e["kind"], e["data"]["run_id"]) for e in r.events.bus.events if e["source"] == "runs"} >= {
        ("timeout", two.run_id), ("success", three.run_id)}
    assert expired(three) is None and expired(three, at=soon + timedelta(hours=2))


# ---- reconcilers: dotted matches, run ends that say what started them, any-tenant listeners, coalescing ----

def test_a_dotted_match_reaches_into_nested_fields():
    data = {"status": "success", "metadata": {"board": "dispatch", "card": 7}, "a.b": 1}
    assert events.contains(data, {"metadata.board": "dispatch", "status": "success"})
    assert not events.contains(data, {"metadata.board": "other"})
    assert events.field(data, "metadata.missing") is None and events.field(data, "a.b") == 1


async def test_a_runs_end_says_what_started_it():
    r = registry()
    async with client_for(r) as client:
        await client.post("/runs/wait", json={"agent_id": "echo", "input": say("hi"), "metadata": {"board": "dispatch"}},
                          headers=LEO)
    [ended] = [e for e in r.events.bus.events if e["source"] == "runs"]
    assert ended["data"]["metadata"] == {"board": "dispatch"}


def board_dispatch(**given):
    return events.declared(json.dumps([{
        "tenant_id": "quantlay-research-lab", "agent_id": "flow", "pattern": "runs.>",
        "match": {"metadata.board": "dispatch"}, "any_tenant": True, "acting_for": "platform:board-dispatch",
        "concurrency": 1, **given}]), "default")


async def test_an_any_tenant_subscription_hears_every_tenant_and_runs_in_its_own():
    [sub] = subs = board_dispatch()
    assert sub["any_tenant"] and sub["user_id"] == "platform:board-dispatch"
    r = platform_registry(subs)
    elsewhere = events.event("resume-visitors", "runs", "success",
                             {"run_id": "r-9", "metadata": {"board": "dispatch"}}, id="end-1")
    unrelated = events.event("resume-visitors", "runs", "success", {"run_id": "r-10", "metadata": {}}, id="end-2")
    assert await r.events.deliver(r, unrelated) == []
    [run] = await r.events.deliver(r, elsewhere)
    await settled(r)
    assert run.subject.tenant_id == "quantlay-research-lab" and run.subject.acting_for == "platform:board-dispatch"
    assert run.subject.identity == "platform:events" and run.status == "success"
    r.events.handled.clear()
    assert await r.events.deliver(r, elsewhere) == []   # once, across a restart too
    for bad, error in (({"any_tenant": "yes"}, TypeError), ({"coalesce": 1}, TypeError),
                       ({"acting_for": "leo@example.com"}, ValueError)):
        with pytest.raises(error):
            board_dispatch(**bad)


async def test_a_coalescing_subscription_keeps_at_most_one_run_waiting():
    r = platform_registry(game_report(concurrency=1, coalesce=True))
    burst = [events.event("quantlay-research-lab", "quantlay-research", "game.ready", {"gameId": "G1"},
                          id=f"change-{i}") for i in range(4)]
    RELEASE.update({e["id"]: asyncio.Event() for e in burst})
    try:
        [first] = await r.events.deliver(r, burst[0])
        for _ in range(20):
            await asyncio.sleep(0.01)
        assert first.status == "running"
        [second] = await r.events.deliver(r, burst[1])          # waits behind the first
        assert await r.events.deliver(r, burst[2]) == []        # the waiting one will see this change too
        assert await r.events.deliver(r, burst[3]) == []
        for e in burst:
            RELEASE[e["id"]].set()
        await settled(r)
    finally:
        RELEASE.clear()
    assert (first.status, second.status) == ("success", "success")
    assert len([x for x in r.runs.records.values() if x.metadata.get("subscription_id")]) == 2
    after = events.event("quantlay-research-lab", "quantlay-research", "game.ready", {"gameId": "G1"}, id="change-9")
    assert len(await r.events.deliver(r, after)) == 1      # nothing waiting now: a change starts a run again
    await settled(r)
