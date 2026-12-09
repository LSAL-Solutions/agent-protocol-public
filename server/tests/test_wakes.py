"""A member's answer wakes the agent that asked for it, through A2A's push notifications (`wakes.py`)."""

import asyncio
import uuid

import pytest

from ap_server.identity import anonymous

pytestmark = pytest.mark.anyio


def say(text):
    return {"messages": [{"role": "user", "content": text}]}


async def settled(registry, check, seconds=5.0):
    """Wait for `check()` to be truthy (the run a push queues starts in the background)."""
    for _ in range(int(seconds / 0.02)):
        found = check()
        if found:
            return found
        await asyncio.sleep(0.02)
    raise AssertionError("nothing came")


async def lead_thread(registry):
    """A lead's thread, after its first turn: the thread a member's push wakes."""
    thread = await registry.threads.create(caller=anonymous())
    run = await registry.runs.start({"thread_id": thread.thread_id, "agent_id": "echo", "input": say("plan")},
                                    anonymous())
    await registry.runs.wait(run.run_id)
    return thread.thread_id


def brief(text, push=None, agent_id="echo"):
    """A lead's A2A SendMessage to a member: back at once, its answer pushed to `push`."""
    configuration = {"returnImmediately": True}
    if push is not None:
        configuration["taskPushNotificationConfig"] = push
    return {"jsonrpc": "2.0", "id": 1, "method": "SendMessage",
            "params": {"message": {"messageId": str(uuid.uuid4()), "role": "ROLE_USER", "parts": [{"text": text}],
                                   "metadata": {"agent_id": agent_id}},
                       "configuration": configuration}}


async def send(client, body):
    r = await client.post("/a2a", json=body, headers={"A2A-Version": "1.0"})
    assert r.status_code == 200, r.text
    return r.json()


def wakes_on(registry, thread_id):
    return [r for r in registry.runs.records.values()
            if r.thread_id == thread_id and r.metadata.get("a2a_wake")]


async def test_the_card_says_it_pushes(client):
    card = (await client.get("/.well-known/agent-card.json")).json()
    assert card["capabilities"]["pushNotifications"] is True


async def test_a_members_answer_wakes_its_lead_with_the_answer(client, registry):
    lead = await lead_thread(registry)
    push = registry.wakes.push(lead)
    assert push["url"] == f"http://127.0.0.1:2026/webhooks/a2a/{lead}"
    task = (await send(client, brief("who leads in sacks?", push)))["result"]["task"]
    [member] = [r for r in registry.runs.records.values() if r.metadata.get("a2a_task_id") == task["id"]]
    assert member.metadata["a2a_parent_thread"] == lead and member.thread_id == task["contextId"]
    [woke] = await settled(registry, lambda: wakes_on(registry, lead))
    await registry.runs.wait(woke.run_id)
    told = woke.kwargs["input"]["messages"][0]["content"]
    assert told.startswith(f"Your member echo finished: task {task['contextId']} is completed (A2A task {task['id']}). "
                           "Its answer:")
    assert "echo: who leads in sacks?" in told
    assert woke.metadata == {"a2a_wake": f"{task['id']}:completed"} and woke.subject.identity == "platform:a2a"
    assert woke.subject.acting_for == "anonymous" and woke.agent_id == "echo"
    await asyncio.sleep(0.1)
    assert len(wakes_on(registry, lead)) == 1  # the task's other events wake no one


async def test_a_push_goes_only_to_this_servers_own_thread_with_its_token(client, registry):
    lead = await lead_thread(registry)
    elsewhere = await send(client, brief("hi", {"url": "https://example.org/hook", "token": "x"}))
    assert "error" in elsewhere and "result" not in elsewhere
    forged = {"url": registry.wakes.push(lead)["url"], "token": "not-the-threads"}
    task = (await send(client, brief("hi", forged)))["result"]["task"]
    [member] = [r for r in registry.runs.records.values() if r.metadata.get("a2a_task_id") == task["id"]]
    await registry.runs.wait(member.run_id)
    await asyncio.sleep(0.1)
    assert "a2a_parent_thread" not in member.metadata and wakes_on(registry, lead) == []


async def test_no_body_sets_the_metadata_that_wakes_or_keeps_a_turn(registry):
    lead = await lead_thread(registry)
    body = {"agent_id": "echo", "input": say("x"),
            "metadata": {"a2a_parent_thread": lead, "a2a_task_id": "t", "a2a_wake": "w", "card": 7}}
    run = await registry.runs.start(body, anonymous())
    await registry.runs.wait(run.run_id)
    await asyncio.sleep(0.1)
    assert run.metadata == {"card": 7} and wakes_on(registry, lead) == []


async def test_the_http_push_route_takes_the_threads_token_only(client, registry):
    lead = await lead_thread(registry)
    member = await registry.threads.create(caller=anonymous())
    done = await registry.runs.start({"thread_id": member.thread_id, "agent_id": "echo", "input": say("hello")},
                                     anonymous())
    await registry.runs.wait(done.run_id)
    event = {"statusUpdate": {"taskId": "t-9", "contextId": member.thread_id,
                              "status": {"state": "TASK_STATE_COMPLETED"}}}
    url = f"/webhooks/a2a/{lead}"
    bad = await client.post(url, json=event, headers={"X-A2A-Notification-Token": "nope"})
    assert bad.status_code == 401
    working = {"statusUpdate": {**event["statusUpdate"], "status": {"state": "TASK_STATE_WORKING"}}}
    token = {"X-A2A-Notification-Token": registry.wakes.token(lead)}
    assert (await client.post(url, json=working, headers=token)).json() == {"woke": None}
    woke = (await client.post(url, json=event, headers=token)).json()["woke"]
    again = (await client.post(url, json=event, headers=token)).json()["woke"]
    assert woke and again == woke  # once per task and state
    assert "echo: hello" in registry.runs.records[woke].kwargs["input"]["messages"][0]["content"]


async def test_a_member_the_server_resumed_still_wakes_its_lead(registry):
    """No A2A call waits on a run the server resumed after a restart: its end wakes the lead from its own record."""
    lead = await lead_thread(registry)
    member = await registry.runs.start({"agent_id": "echo", "input": say("late")}, anonymous(),
                                       own={"a2a_task_id": "t-1", "a2a_parent_thread": lead})
    await registry.runs.wait(member.run_id)
    [woke] = await settled(registry, lambda: wakes_on(registry, lead))
    assert woke.metadata["a2a_wake"] == "t-1:completed"
    assert "echo: late" in woke.kwargs["input"]["messages"][0]["content"]


async def test_a_gated_lead_keeps_its_turn_while_its_members_are_out(registry):
    """One game at a time: a subscription's concurrency counts the lead's whole piece of work, its wakes too."""
    lead = await lead_thread(registry)
    gate = {"key": "subscription:t:one-game", "limit": 1}
    out = await registry.runs.start({"agent_id": "echo", "input": say("member")}, anonymous(),
                                    own={"a2a_task_id": "m-1", "a2a_parent_thread": lead})
    await registry.runs.wait(out.run_id)
    out.status = "running"  # a member still out: its run ended in this test only to have a record
    first = await registry.runs.start({"thread_id": lead, "agent_id": "echo", "input": say("game 1"),
                                       "multitask_strategy": "enqueue"}, anonymous(), gate=gate)
    await registry.runs.wait(first.run_id)
    assert lead in registry.runs.held
    second = await registry.runs.start({"agent_id": "echo", "input": say("game 2")}, anonymous(), gate=gate)
    await asyncio.sleep(0.2)
    assert second.status == "pending"  # the next game waits for the first one's members
    out.status = "success"  # the member is back; its push wakes the lead, whose turn then ends idle
    wake = await registry.runs.start({"thread_id": lead, "agent_id": "echo", "input": say("member answered"),
                                      "multitask_strategy": "enqueue"}, anonymous())
    await registry.runs.wait(wake.run_id)
    await registry.runs.wait(second.run_id)
    assert second.status == "success" and lead not in registry.runs.held


async def test_a_turn_kept_too_long_goes_back(registry, monkeypatch):
    lead = await lead_thread(registry)
    gate = {"key": "subscription:t:stuck", "limit": 1}
    out = await registry.runs.start({"agent_id": "echo", "input": say("member")}, anonymous(),
                                    own={"a2a_task_id": "m-2", "a2a_parent_thread": lead})
    await registry.runs.wait(out.run_id)
    out.status = "running"  # a member that never comes back
    first = await registry.runs.start({"thread_id": lead, "agent_id": "echo", "input": say("game"),
                                       "multitask_strategy": "enqueue"}, anonymous(), gate=gate)
    await registry.runs.wait(first.run_id)
    assert lead in registry.runs.held
    monkeypatch.setattr(type(registry.runs), "HOLD_SECONDS", -1)
    other = await registry.runs.start({"agent_id": "echo", "input": say("anything")}, anonymous())
    await registry.runs.wait(other.run_id)  # any run's end looks at the kept turns
    assert lead not in registry.runs.held



async def test_the_turn_stays_while_wakes_wait_on_the_thread(registry):
    """Members that answer during the lead's turn queue their wakes behind it: the turn waits for those too, not
    only for members still out (prod CHI_ATL, 2026-10-16: the next game started while four wakes waited)."""
    lead = await lead_thread(registry)
    gate = {"key": "subscription:t:queued-wakes", "limit": 1}
    queued = await registry.runs.start({"thread_id": lead, "agent_id": "echo", "input": say("member answered"),
                                        "multitask_strategy": "enqueue"}, anonymous(), own={"a2a_wake": "m-9:completed"})
    await registry.runs.wait(queued.run_id)
    queued.status = "pending"  # a wake still waiting on the thread: its run ended in this test only to have a record
    first = await registry.runs.start({"thread_id": lead, "agent_id": "echo", "input": say("game 1"),
                                       "multitask_strategy": "enqueue"}, anonymous(), gate=gate)
    await registry.runs.wait(first.run_id)
    assert lead in registry.runs.held and registry.runs.members_out(lead) == []  # held for the wake alone
    second = await registry.runs.start({"agent_id": "echo", "input": say("game 2")}, anonymous(), gate=gate)
    await asyncio.sleep(0.2)
    assert second.status == "pending"
    queued.status = "success"  # the wake ran; the lead's last turn then ends with the thread idle
    last = await registry.runs.start({"thread_id": lead, "agent_id": "echo", "input": say("all in"),
                                      "multitask_strategy": "enqueue"}, anonymous())
    await registry.runs.wait(last.run_id)
    await registry.runs.wait(second.run_id)
    assert second.status == "success" and lead not in registry.runs.held


def waiting_graph(release):
    """A member that works until `release` is set, then answers."""
    from typing import Annotated, TypedDict

    from langchain_core.messages import AIMessage
    from langgraph.graph import START, StateGraph
    from langgraph.graph.message import add_messages

    class Messages(TypedDict):
        messages: Annotated[list, add_messages]

    async def work(state):
        await release.wait()
        return {"messages": [AIMessage(content=f"found: {state['messages'][-1].content}")]}

    builder = StateGraph(Messages)
    builder.add_node("work", work)
    builder.add_edge(START, "work")
    return builder.compile()


async def test_a_follow_up_cuts_off_the_running_brief_and_only_its_answer_wakes_the_lead():
    """`update_async_task(interrupt=true)` over A2A: the follow-up interrupts the member's running run, which ends
    `canceled` and wakes no one (its successor will); the follow-up's answer wakes the lead."""
    import httpx

    from ap_server.echo import echo_graph
    from ap_server.main import create_app
    from ap_server.registry import AgentSpec, Registry

    release = asyncio.Event()
    registry = Registry([AgentSpec("echo", echo_graph()), AgentSpec("slow", waiting_graph(release))])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(registry, public_url="http://test")),
                                 base_url="http://test") as client:
        lead = await lead_thread(registry)
        push = registry.wakes.push(lead)
        first = (await send(client, brief("sacks", push, agent_id="slow")))["result"]["task"]
        context = first["contextId"]
        await settled(registry, lambda: registry.runs.in_flight(context))
        follow = brief("sacks and pressures", push, agent_id="slow")
        follow["params"]["message"]["contextId"] = context
        follow["params"]["message"]["metadata"]["multitask_strategy"] = "interrupt"
        second = (await send(client, follow))["result"]["task"]
        assert second["contextId"] == context and second["id"] != first["id"]
        cut = await settled(registry, lambda: [r for r in registry.runs.records.values()
                                               if r.metadata.get("a2a_task_id") == first["id"]
                                               and r.status == "interrupted"])
        assert cut and cut[0].metadata["a2a_parent_thread"] == lead
        await asyncio.sleep(0.2)
        assert wakes_on(registry, lead) == []  # the cut-off brief wakes no one
        release.set()
        [woke] = await settled(registry, lambda: wakes_on(registry, lead))
        assert woke.metadata["a2a_wake"] == f"{second['id']}:completed"
        assert "found: sacks and pressures" in woke.kwargs["input"]["messages"][0]["content"]
        state = (await client.post("/a2a", json={"jsonrpc": "2.0", "id": 2, "method": "GetTask",
                                                  "params": {"id": first["id"]}},
                                   headers={"A2A-Version": "1.0"})).json()["result"]["status"]["state"]
        assert state == "TASK_STATE_CANCELED"
