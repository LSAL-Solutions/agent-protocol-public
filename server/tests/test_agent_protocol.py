import asyncio
import json

import pytest
from conftest import SPEC, conforms

pytestmark = pytest.mark.anyio


NOPE = "11111111-1111-4111-8111-111111111111"
FRESH = "22222222-2222-4222-8222-222222222222"


def say(text):
    return {"messages": [{"role": "user", "content": text}]}


async def test_every_operation_in_the_spec_has_a_route(client):
    for path, operations in SPEC["paths"].items():
        concrete = (
            path.replace("{agent_id}", "echo")
            .replace("{thread_id}", "00000000-0000-0000-0000-000000000000")
            .replace("{run_id}", "00000000-0000-0000-0000-000000000000")
        )
        for method in operations:
            if method in ("get", "post", "put", "patch", "delete"):
                r = await client.request(
                    method.upper(), concrete, json={} if method != "get" else None
                )
                assert r.status_code not in (404, 405) or r.json().get("code"), (
                    f"{method} {path} has no route"
                )


async def test_agents(client):
    found = conforms(
        await client.post("/agents/search", json={}), "POST", "/agents/search"
    ).json()
    assert [a["agent_id"] for a in found] == ["echo"] and found[0]["capabilities"][
        "ap.io.messages"
    ] is True
    conforms(await client.get("/agents/echo"), "GET", "/agents/{agent_id}")
    schemas = conforms(
        await client.get("/agents/echo/schemas"), "GET", "/agents/{agent_id}/schemas"
    ).json()
    assert "messages" in json.dumps(schemas["input_schema"])
    missing = conforms(await client.get("/agents/nobody"), "GET", "/agents/{agent_id}")
    assert missing.status_code == 404 and missing.json()["code"] == "agent_not_found"


async def test_a_thread_keeps_a_conversation(client):
    thread = conforms(
        await client.post("/threads", json={"metadata": {"team": "ops"}}),
        "POST",
        "/threads",
    ).json()
    tid = thread["thread_id"]
    assert thread["status"] == "idle" and thread["values"] == {}
    for text in ("hello", "again"):
        done = conforms(
            await client.post(
                "/runs/wait",
                json={"thread_id": tid, "agent_id": "echo", "input": say(text)},
            ),
            "POST",
            "/runs/wait",
        ).json()
        assert done["run"]["status"] == "success"
    assert [m["content"] for m in done["messages"]] == [
        "hello",
        "echo: hello",
        "again",
        "echo: again",
    ]
    assert [m["role"] for m in done["messages"]] == [
        "user",
        "assistant",
        "user",
        "assistant",
    ]
    got = conforms(
        await client.get(f"/threads/{tid}"), "GET", "/threads/{thread_id}"
    ).json()
    assert len(got["values"]["messages"]) == 4 and got["status"] == "idle"
    history = conforms(
        await client.get(f"/threads/{tid}/history", params={"limit": 3}),
        "GET",
        "/threads/{thread_id}/history",
    ).json()
    assert len(history) == 3 and history[0]["checkpoint"]["checkpoint_id"]
    found = conforms(
        await client.post("/threads/search", json={"metadata": {"team": "ops"}}),
        "POST",
        "/threads/search",
    ).json()
    assert [t["thread_id"] for t in found] == [tid]
    patched = conforms(
        await client.patch(f"/threads/{tid}", json={"metadata": {"owner": "leo"}}),
        "PATCH",
        "/threads/{thread_id}",
    ).json()
    assert patched["metadata"] == {
        "team": "ops",
        "owner": "leo",
        "tenant_id": "public",
        "user_id": "anonymous",
        "agent_id": "echo",
    }
    copy = conforms(
        await client.post(f"/threads/{tid}/copy"), "POST", "/threads/{thread_id}/copy"
    ).json()
    assert copy["thread_id"] != tid and len(copy["values"]["messages"]) == 4
    assert (await client.delete(f"/threads/{tid}")).status_code == 204
    assert (await client.get(f"/threads/{tid}")).status_code == 404
    taken = await client.post("/threads", json={"thread_id": copy["thread_id"]})
    assert taken.status_code == 409


async def test_a_run_without_a_thread_leaves_nothing_behind(client):
    done = conforms(
        await client.post("/runs/wait", json={"input": say("once")}),
        "POST",
        "/runs/wait",
    ).json()
    assert done["values"]["messages"][-1]["content"] == "echo: once"
    assert (
        conforms(
            await client.post("/threads/search", json={}), "POST", "/threads/search"
        ).json()
        == []
    )


async def test_background_runs_wait_stream_and_search(client):
    tid = (await client.post("/threads", json={})).json()["thread_id"]
    run = conforms(
        await client.post(
            "/runs",
            json={"thread_id": tid, "input": say("later"), "metadata": {"k": "v"}},
        ),
        "POST",
        "/runs",
    ).json()
    done = conforms(
        await client.get(f"/runs/{run['run_id']}/wait"), "GET", "/runs/{run_id}/wait"
    ).json()
    assert (
        done["run"]["status"] == "success"
        and done["values"]["messages"][-1]["content"] == "echo: later"
    )
    got = conforms(
        await client.get(f"/runs/{run['run_id']}"), "GET", "/runs/{run_id}"
    ).json()
    assert (
        got["status"] == "success"
        and got["thread_id"] == tid
        and got["agent_id"] == "echo"
    )
    found = conforms(
        await client.post("/runs/search", json={"metadata": {"k": "v"}}),
        "POST",
        "/runs/search",
    ).json()
    assert [r["run_id"] for r in found] == [run["run_id"]]
    replay = await client.get(f"/runs/{run['run_id']}/stream")
    events = [
        line.split(": ", 1)[1]
        for line in replay.text.splitlines()
        if line.startswith("event: ")
    ]
    assert (
        replay.headers["content-type"].startswith("text/event-stream")
        and events[0] == "values"
        and events[-1] == "end"
    )
    assert (await client.delete(f"/runs/{run['run_id']}")).status_code == 204
    assert (await client.get(f"/runs/{run['run_id']}")).status_code == 404


async def test_create_and_stream_sends_each_mode(client):
    tid = (await client.post("/threads", json={})).json()["thread_id"]
    r = await client.post(
        "/runs/stream",
        json={
            "thread_id": tid,
            "input": say("hi"),
            "stream_mode": ["values", "updates"],
        },
    )
    events = [
        line.split(": ", 1)[1]
        for line in r.text.splitlines()
        if line.startswith("event: ")
    ]
    assert {"values", "updates"} <= set(events) and events[-1] == "end"
    data = [
        json.loads(line[6:])
        for line in r.text.splitlines()
        if line.startswith("data: ") and line != "data: null"
    ]
    assert any(d.get("reply", {}).get("messages") for d in data if isinstance(d, dict))


async def test_runs_the_protocol_refuses(client):
    missing = conforms(
        await client.post("/runs/wait", json={"thread_id": NOPE, "input": say("x")}),
        "POST",
        "/runs/wait",
    )
    assert missing.status_code == 404
    made = conforms(
        await client.post(
            "/runs/wait",
            json={"thread_id": FRESH, "if_not_exists": "create", "input": say("x")},
        ),
        "POST",
        "/runs/wait",
    )
    assert made.status_code == 200 and made.json()["run"]["thread_id"] == FRESH
    bad = conforms(
        await client.post(
            "/runs", json={"input": say("x"), "stream_mode": "everything"}
        ),
        "POST",
        "/runs",
    )
    assert bad.status_code == 422
    other = await client.post(
        "/runs/wait", json={"thread_id": FRESH, "agent_id": "nobody", "input": say("x")}
    )
    assert other.status_code == 404
    not_a_uuid = conforms(
        await client.post("/runs/wait", json={"thread_id": "fresh", "input": say("x")}),
        "POST",
        "/runs/wait",
    )
    assert (
        not_a_uuid.status_code == 422 and not_a_uuid.json()["code"] == "invalid_request"
    )
    assert "thread_id" in not_a_uuid.json()["message"]


async def test_the_store(client):
    """A caller's namespaces start with its tenant: an anonymous caller's is `public`."""
    put = await client.put(
        "/store/items",
        json={"namespace": ["public", "team", "ops"], "key": "brief", "value": {"text": "hi"}},
    )
    assert put.status_code == 204
    await client.put(
        "/store/items",
        json={"namespace": ["public", "team", "ml"], "key": "brief", "value": {"text": "yo"}},
    )
    item = conforms(
        await client.get(
            "/store/items",
            params=[
                ("namespace", "public"),
                ("namespace", "team"),
                ("namespace", "ops"),
                ("key", "brief"),
            ],
        ),
        "GET",
        "/store/items",
    ).json()
    assert item["value"] == {"text": "hi"} and item["namespace"] == ["public", "team", "ops"]
    found = conforms(
        await client.post("/store/items/search", json={"namespace_prefix": ["public", "team"]}),
        "POST",
        "/store/items/search",
    ).json()
    assert sorted(i["value"]["text"] for i in found["items"]) == ["hi", "yo"]
    spaces = conforms(
        await client.post("/store/namespaces", json={"prefix": ["public", "team"]}),
        "POST",
        "/store/namespaces",
    ).json()
    assert sorted(spaces) == [["public", "team", "ml"], ["public", "team", "ops"]]
    assert (
        await client.request(
            "DELETE",
            "/store/items",
            json={"namespace": ["public", "team", "ops"], "key": "brief"},
        )
    ).status_code == 204
    gone = conforms(
        await client.get(
            "/store/items",
            params=[
                ("namespace", "public"),
                ("namespace", "team"),
                ("namespace", "ops"),
                ("key", "brief"),
            ],
        ),
        "GET",
        "/store/items",
    )
    assert gone.status_code == 404


async def test_thread_streaming_channels_say_they_are_not_served_yet(client):
    r = await client.post(
        "/threads/00000000-0000-0000-0000-000000000000/commands",
        json={"id": 1, "method": "run.start"},
    )
    assert r.status_code == 501 and r.json()["code"] == "not_implemented"


async def test_a_quiet_run_keeps_its_stream_alive_with_comments_and_ends_with_end():
    """A run is quiet while it waits its turn and while its grader thinks in a run of its own: its stream sends a
    comment each heartbeat, so a client that bounds silence is bounding a dead server."""
    from types import SimpleNamespace

    from ap_server.deps import sse

    class Runs:
        def events(self, run_id):
            async def gen():
                await asyncio.sleep(0.3)
                yield ("values", {"messages": []})
                await asyncio.sleep(0.3)
                yield ("messages", [{"content": "x"}, {}])
            return gen()

    response = sse(SimpleNamespace(runs=Runs()), "r1", head=[("metadata", {"run_id": "r1"})], heartbeat=0.05)
    text = "".join([chunk async for chunk in response.body_iterator])
    assert text.count(": keepalive\n\n") >= 8  # twelve beats of 0.05 s in 0.6 s, give or take the scheduler
    frames = [f for f in text.split("\n\n") if f and not f.startswith(":")]
    assert [f.splitlines()[1] for f in frames] == [
        "event: metadata", "event: values", "event: messages", "event: end"]
    assert frames[-1].endswith("data: null")


async def test_a_reader_that_goes_away_stops_the_streams_wait():
    from types import SimpleNamespace

    from ap_server.deps import sse

    waiting = asyncio.Event()
    cancelled = []

    class Runs:
        def events(self, run_id):
            async def gen():
                try:
                    waiting.set()
                    await asyncio.sleep(3600)  # a run with nothing to say
                    yield ("values", {})
                except asyncio.CancelledError:
                    cancelled.append(run_id)
                    raise
            return gen()

    stream = sse(SimpleNamespace(runs=Runs()), "r2", heartbeat=0.02).body_iterator
    assert await stream.__anext__() == ": keepalive\n\n"
    await stream.aclose()  # the client hung up
    assert waiting.is_set() and cancelled == ["r2"]


async def test_an_ended_run_lets_its_events_go_and_still_answers(client, registry):
    """An ended run's events go once its grace is up (`Runs.events_kept`): they were the server's memory growing until
    its limit killed it. A stream that joins later ends at once, and the run's values are still its thread's."""
    registry.runs.events_kept = 0
    tid = (await client.post("/threads", json={})).json()["thread_id"]
    run = (await client.post("/runs", json={"thread_id": tid, "input": say("gone")})).json()
    done = (await client.get(f"/runs/{run['run_id']}/wait")).json()
    assert done["values"]["messages"][-1]["content"] == "echo: gone"
    await asyncio.sleep(0.05)  # the release's call_later(0)
    assert registry.runs.records[run["run_id"]].events == []
    replay = await asyncio.wait_for(client.get(f"/runs/{run['run_id']}/stream"), timeout=5)
    events = [line.split(": ", 1)[1] for line in replay.text.splitlines() if line.startswith("event: ")]
    assert events == ["end"]
    again = (await client.get(f"/runs/{run['run_id']}/wait")).json()
    assert again["values"]["messages"][-1]["content"] == "echo: gone"


def test_a_failed_run_keeps_its_error_when_its_events_go():
    from ap_server.registry import RunRecord, Runs

    run = RunRecord("r", "t", "echo", "now", "now", {}, ["values"], status="error")
    run.events = [("values", {"a": 1}), ("error", {"error": "ValueError", "message": "no"})]
    Runs._release(run)
    assert run.events == [("error", {"error": "ValueError", "message": "no"})]
    running = RunRecord("r2", "t", "echo", "now", "now", {}, ["values"], status="running")
    running.events = [("values", {"a": 1})]
    Runs._release(running)  # a run started again keeps its own
    assert running.events == [("values", {"a": 1})]
