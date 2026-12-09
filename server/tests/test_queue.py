"""The run queue: runs wait their turn and start as their model's server has free rooms, in parallel; live runs
before loop runs; a run let in holds its room until its first model call; a waiting run shows its place."""

import asyncio
from typing import Annotated, TypedDict

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, AnyMessage
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages

from ap_server.identity import Caller
from ap_server.queue import LIVE, LOOP, Dispatcher, MemoryQueue, lane_of, token
from ap_server.registry import IN_FLIGHT, AgentSpec, Registry

pytestmark = pytest.mark.anyio
OMNI = "nemotron-3-nano-omni"


class Chat(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


def model_graph(gate, calls):
    """Waits at `gate` before its model call, then calls a model (its callbacks are the run's), and answers."""

    async def act(state, config):
        await gate.wait()
        calls.append(1)
        reply = await GenericFakeChatModel(messages=iter([AIMessage("done")])).ainvoke("go", config)
        return {"messages": [reply]}

    builder = StateGraph(Chat)
    builder.add_node("act", act)
    builder.add_edge(START, "act")
    return builder.compile()


def person(tenant="estate-internal"):
    return Caller("person", "leo@example.test", tenant, "leo@example.test")


def looper(tenant="estate-internal"):
    return Caller("platform", "platform:loop", tenant, "platform:loop", "Platform")


class Rooms:
    """A model server's free rooms, as a test sets them."""

    def __init__(self, free):
        self.free, self.asked = free, []

    async def __call__(self, arm):
        self.asked.append(arm)
        return self.free


def registry(rooms, gate, calls, *, metadata=None):
    dispatcher = Dispatcher(MemoryQueue(), rooms, poll=0.01)
    spec = AgentSpec("worker", model_graph(gate, calls), metadata={"model": OMNI} if metadata is None else metadata)
    return Registry([spec], queue=dispatcher), dispatcher


async def until(check, seconds=5):
    for _ in range(int(seconds / 0.01)):
        if check():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("never happened")


def start(r, caller, n):
    return [r.runs.start({"agent_id": "worker", "input": {"messages": [{"role": "user", "content": f"go {i}"}]}},
                         caller) for i in range(n)]


def test_lanes_and_tokens():
    assert lane_of(type("R", (), {"subject": looper()})()) == LOOP
    assert lane_of(type("R", (), {"subject": person()})()) == LIVE
    assert token("qwen3.8-27b") == "qwen3_8-27b" and token(OMNI) == OMNI


async def test_runs_fill_the_free_rooms_at_once_and_the_rest_wait_their_turn():
    gate, calls = asyncio.Event(), []
    rooms = Rooms(3)
    r, dispatcher = registry(rooms, gate, calls)
    runs = [await s for s in start(r, person(), 5)]
    # three rooms: three let in together, in parallel; two wait, in order, and say where they are
    await until(lambda: len([run for run in runs if run.queued_in is not None and dispatcher.view(run.run_id)]) == 2)
    let_in = [run for run in runs if dispatcher.view(run.run_id) is None]
    assert len(let_in) == 3
    waiting = [run.view()["queue"] for run in runs if dispatcher.view(run.run_id)]
    assert [(w["lane"], w["model"], w["position"]) for w in waiting] == [(LIVE, OMNI, 1), (LIVE, OMNI, 2)]
    assert runs[-1].langgraph_view()["queue"]["position"] == 2 and runs[-1].status == "pending"
    rooms.free = 0                      # the server is full: nobody else goes in
    gate.set()
    await until(lambda: len(calls) == 3)
    await asyncio.sleep(0.05)
    assert len(calls) == 3
    rooms.free = 2                      # rooms free: the last two go in, and every run ends
    await until(lambda: all(run.status not in IN_FLIGHT for run in runs))
    assert [run.status for run in runs] == ["success"] * 5 and "queue" not in runs[0].view()


async def test_live_runs_take_the_rooms_before_loop_runs():
    gate, calls = asyncio.Event(), []
    gate.set()
    rooms = Rooms(0)
    r, dispatcher = registry(rooms, gate, calls)
    loop_runs = [await s for s in start(r, looper(), 2)]
    live_runs = [await s for s in start(r, person(), 2)]
    await until(lambda: all(dispatcher.view(run.run_id) for run in loop_runs + live_runs))
    assert [dispatcher.view(run.run_id)["position"] for run in live_runs] == [1, 2]     # live, ahead of loop
    assert [dispatcher.view(run.run_id)["position"] for run in loop_runs] == [3, 4]
    rooms.free = 2                      # two rooms: both live runs; the loop runs wait for rooms no live run wants
    await until(lambda: all(run.status == "success" for run in live_runs))
    assert all(run.status == "pending" for run in loop_runs)
    rooms.free = 2
    await until(lambda: all(run.status == "success" for run in loop_runs))


async def test_a_run_let_in_holds_its_room_until_its_first_model_call():
    gate, calls = asyncio.Event(), []
    rooms = Rooms(1)                    # the server says one room, and keeps saying it
    r, dispatcher = registry(rooms, gate, calls)
    first, second = [await s for s in start(r, person(), 2)]
    await until(lambda: dispatcher.view(first.run_id) is None)
    await asyncio.sleep(0.1)            # the first hasn't called its model yet: it still holds the one room
    assert dispatcher.view(second.run_id)["position"] == 1 and dispatcher.warming[OMNI] == 1
    gate.set()                          # its first model call: the server counts it now, and the next goes in
    await until(lambda: all(run.status == "success" for run in (first, second)))
    await until(lambda: dispatcher.warming[OMNI] == 0)


async def test_an_agent_that_calls_no_model_starts_at_once():
    gate, calls = asyncio.Event(), []
    gate.set()
    rooms = Rooms(0)                    # no room anywhere: it doesn't matter to an agent with no model
    r, _ = registry(rooms, gate, calls, metadata={})
    [run] = [await s for s in start(r, person(), 1)]
    await until(lambda: run.status == "success")
    assert rooms.asked == []


async def test_a_server_that_cant_say_holds_its_runs_until_it_can():
    gate, calls = asyncio.Event(), []
    gate.set()

    class Flaky(Rooms):
        async def __call__(self, arm):
            if self.free is None:
                raise ConnectionError("vLLM's /metrics didn't answer")
            return self.free

    rooms = Flaky(None)
    r, dispatcher = registry(rooms, gate, calls)
    [run] = [await s for s in start(r, person(), 1)]
    await asyncio.sleep(0.1)
    assert run.status == "pending" and dispatcher.view(run.run_id)["position"] == 1
    rooms.free = 4
    await until(lambda: run.status == "success")


def capped_registry(rooms, gate, calls, caps):
    dispatcher = Dispatcher(MemoryQueue(), rooms, poll=0.01, event_runs=caps)
    spec = AgentSpec("worker", model_graph(gate, calls), metadata={"model": OMNI})
    return Registry([spec], queue=dispatcher), dispatcher


def start_from_events(r, caller, n):
    return [r.runs.start({"agent_id": "worker", "input": {"messages": [{"role": "user", "content": f"event {i}"}]}},
                         caller, event={"id": f"e{i}", "source": "github", "kind": "pull_request.opened"})
            for i in range(n)]


async def test_runs_events_start_take_turns_on_their_models_cap_and_a_persons_run_does_not():
    gate, calls = asyncio.Event(), []
    r, dispatcher = capped_registry(Rooms(10), gate, calls, {OMNI: 2})
    burst = [await s for s in start_from_events(r, person(), 5)]   # a burst of events: five runs at once
    # rooms for all, but two hold the cap; three wait for it, in order, and say so
    await until(lambda: len(dispatcher.holding) == 2 and len(dispatcher.held) == 3)
    held = [dispatcher.view(run.run_id) for run in burst if run.run_id in dispatcher.held]
    assert [(v["position"], v["cap"], v["model"]) for v in held] == [(1, 2, OMNI), (2, 2, OMNI), (3, 2, OMNI)]
    assert all(run.status == "pending" for run in burst if run.run_id in dispatcher.held)
    [mine] = [await s for s in start(r, person(), 1)]                # a person's run: not held by the cap
    await until(lambda: dispatcher.view(mine.run_id) is None and mine.run_id not in dispatcher.held)
    gate.set()                                                       # runs end: each frees the cap for the next
    await until(lambda: all(run.status == "success" for run in [*burst, mine]))
    assert dispatcher.holding == {} and dispatcher.held == {}
    assert len(calls) == 6


async def test_an_events_run_on_a_model_without_a_cap_is_not_held():
    gate, calls = asyncio.Event(), []
    gate.set()
    r, dispatcher = capped_registry(Rooms(10), gate, calls, {"nemotron-3.5-lightning": 1})
    runs = [await s for s in start_from_events(r, person(), 3)]
    await until(lambda: all(run.status == "success" for run in runs))
    assert dispatcher.caps == {} and dispatcher.holding == {}


def test_the_cap_setting_names_models_and_their_runs():
    from ap_server.queue import event_runs

    assert event_runs(None) == {} and event_runs('{"nemotron-3.5-lightning": 4}') == {"nemotron-3.5-lightning": 4}
    for wrong in ('[4]', '{"m": 0}', '{"m": "4"}', '{"m": true}'):
        with pytest.raises(ValueError):
            event_runs(wrong)
