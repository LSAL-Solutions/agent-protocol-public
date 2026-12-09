"""Restarts: a run in flight when the server stops goes on in the next process as the same run, from the last
checkpoint it wrote or from its start; a run that can't is `error`, saying why; and a schedule waits for its run
rather than start another beside it. Each test is two processes over one store and checkpointer: the first stops
(`Runs.stop`, as on SIGTERM) while a step waits, the second loads what it left (`Registry.load`). A run's traces
carry its id."""

import asyncio
import uuid
from typing import Annotated, TypedDict

import pytest
from langchain_core.messages import AIMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.store.memory import InMemoryStore

from ap_server import schedules
from ap_server.identity import Caller
from ap_server.registry import AgentSpec, Problem, Registry, RunRecord, now

pytestmark = pytest.mark.anyio

CALLER = Caller("platform", "platform:test", "acme", "platform:test", "Platform")


class Messages(TypedDict):
    messages: Annotated[list, add_messages]


def stepping_graph(steps, gate=None):
    """`read`, then `write`, each noted in `steps` as it starts; `write` waits for `gate` when there is one, as a
    long model call would."""

    async def read(state):
        steps.append("read")
        return {"messages": [AIMessage(content="read")]}

    async def write(state):
        steps.append("write")
        if gate is not None:
            await gate.wait()
        return {"messages": [AIMessage(content="written")]}

    builder = StateGraph(Messages)
    builder.add_node("read", read)
    builder.add_node("write", write)
    builder.add_edge(START, "read")
    builder.add_edge("read", "write")
    return builder.compile()


def process(store, saver, graph, agent_id="stepper"):
    return Registry([AgentSpec(agent_id, graph)], store=store, checkpointer=saver)


def say(text):
    return {"messages": [{"role": "user", "content": text}]}


async def until(condition, seconds=5):
    async with asyncio.timeout(seconds):
        while not await condition():
            await asyncio.sleep(0.01)


async def waiting_to_write(registry, thread_id):
    """True once the thread's run has checkpointed `read` and is in `write`."""
    spec = await registry.agents.get("stepper")
    return (await spec.graph.aget_state({"configurable": {"thread_id": thread_id}})).next == ("write",)


async def said(registry, thread_id):
    return [m["content"] for m in (await registry.threads.values(registry.threads.records[thread_id]))["messages"]]


async def stopped_while_writing(steps, **body):
    """A first process whose run (on a thread of its own) is stopped while `write` waits: (store, saver, run)."""
    store, saver = InMemoryStore(), InMemorySaver()
    first = process(store, saver, stepping_graph(steps, asyncio.Event()))
    thread = await first.threads.create(caller=CALLER)
    run = await first.runs.start({"thread_id": thread.thread_id, "agent_id": "stepper", "input": say("go"), **body},
                                 CALLER)
    await until(lambda: waiting_to_write(first, thread.thread_id))
    await first.runs.stop()
    return store, saver, run, first


async def test_a_run_stopped_mid_step_goes_on_from_its_last_checkpoint_as_the_same_run():
    steps = []
    store, saver, run, first = await stopped_while_writing(steps)
    assert first.runs.get(run.run_id).status == "running"  # kept in flight, not interrupted
    spec = await first.agents.get("stepper")
    snapshot = await spec.graph.aget_state({"configurable": {"thread_id": run.thread_id}})
    assert snapshot.metadata["aps_run_id"] == run.run_id  # where the next process finds the run got to
    assert first.threads.records[run.thread_id].status == "busy"
    with pytest.raises(Problem) as refused:  # a stopping server starts nothing
        await first.runs.start({"agent_id": "stepper", "input": say("more")}, CALLER)
    assert refused.value.status == 503

    second = process(store, saver, stepping_graph(steps))
    await second.load()
    await second.runs.wait(run.run_id)
    assert second.runs.get(run.run_id).status == "success"
    assert steps == ["read", "write", "write"]  # only the step it was on ran again
    assert await said(second, run.thread_id) == ["go", "read", "written"]  # its input once
    assert second.threads.records[run.thread_id].status == "idle"


async def test_a_run_that_never_checkpointed_starts_again_from_its_input_after_the_run_before_it():
    steps = []
    store, saver = InMemoryStore(), InMemorySaver()
    first = process(store, saver, stepping_graph(steps, asyncio.Event()))
    thread = await first.threads.create(caller=CALLER)
    ahead = await first.runs.start({"thread_id": thread.thread_id, "agent_id": "stepper", "input": say("a")}, CALLER)
    queued = await first.runs.start({"thread_id": thread.thread_id, "agent_id": "stepper", "input": say("b"),
                                     "multitask_strategy": "enqueue"}, CALLER)
    await until(lambda: waiting_to_write(first, thread.thread_id))
    await first.runs.stop()
    assert first.runs.get(queued.run_id).status == "pending"

    second = process(store, saver, stepping_graph(steps))
    await second.load()
    await second.runs.wait(queued.run_id)
    assert [second.runs.get(r.run_id).status for r in (ahead, queued)] == ["success", "success"]
    assert steps == ["read", "write", "write", "read", "write"]
    assert await said(second, thread.thread_id) == ["a", "read", "written", "b", "read", "written"]


async def test_a_run_that_cant_run_again_is_an_error_that_says_why():
    store, saver, run, _ = await stopped_while_writing([])
    second = process(store, saver, stepping_graph([]), agent_id="another")  # its agent is gone
    await second.load()
    stopped = second.runs.get(run.run_id)
    assert stopped.status == "error"
    assert "restarted before the run ended, and it can't run again" in stopped.error
    assert "no agent 'stepper'" in stopped.error
    assert second.threads.records[run.thread_id].status == "error"


async def test_a_run_its_caller_cancelled_stays_cancelled():
    steps = []
    store, saver = InMemoryStore(), InMemorySaver()
    first = process(store, saver, stepping_graph(steps, asyncio.Event()))
    thread = await first.threads.create(caller=CALLER)
    run = await first.runs.start({"thread_id": thread.thread_id, "agent_id": "stepper", "input": say("go")}, CALLER)
    await until(lambda: waiting_to_write(first, thread.thread_id))
    await first.runs.cancel(run.run_id, wait=True)
    assert first.runs.get(run.run_id).status == "interrupted"
    await first.runs.stop()

    second = process(store, saver, stepping_graph(steps))
    await second.load()
    assert second.runs.get(run.run_id).status == "interrupted"
    assert steps == ["read", "write"]


async def test_a_run_an_older_server_left_goes_on_from_its_last_checkpoint():
    """An older server's checkpoints don't name their run, and it saved a running run as it started it."""
    steps = []
    store, saver = InMemoryStore(), InMemorySaver()
    first = process(store, saver, stepping_graph(steps, asyncio.Event()))
    thread = await first.threads.create(caller=CALLER)
    thread.agent_id, thread.status = "stepper", "busy"
    await first.threads.save(thread)
    run = RunRecord(str(uuid.uuid4()), thread.thread_id, "stepper", now(), now(), {}, ["values"], status="running",
                    subject=CALLER, kwargs={"input": say("go")})
    await first.runs.save(run)
    spec = await first.agents.get("stepper")

    async def drain():
        async for _ in spec.graph.astream(say("go"), {"configurable": {"thread_id": thread.thread_id}}):
            pass

    running = asyncio.create_task(drain())
    await until(lambda: waiting_to_write(first, thread.thread_id))
    running.cancel()  # the process dies with it

    second = process(store, saver, stepping_graph(steps))
    await second.load()
    await second.runs.wait(run.run_id)
    assert second.runs.get(run.run_id).status == "success"
    assert steps == ["read", "write", "write"]
    assert await said(second, thread.thread_id) == ["go", "read", "written"]


async def test_a_schedule_waits_for_the_run_a_restart_resumed():
    steps = []
    store, saver = InMemoryStore(), InMemorySaver()
    [schedule] = schedules.Schedule.many(
        '[{"agent_id": "stepper", "every_minutes": 1, "tenant_id": "acme", '
        '"input": {"messages": [{"role": "user", "content": "Continue."}]}}]', "default")
    first = process(store, saver, stepping_graph(steps, asyncio.Event()))
    run = await schedules.turn(first, schedule)
    await until(lambda: waiting_to_write(first, run.thread_id))
    await first.runs.stop()

    gate = asyncio.Event()
    second = process(store, saver, stepping_graph(steps, gate))
    await second.load()
    resumed = schedules.last_run(second, schedule)
    assert resumed.run_id == run.run_id and resumed.status in ("pending", "running")
    turns = []

    async def sleep(seconds):  # one turn, then the server stops
        turns.append(seconds)
        if len(turns) > 1:
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await schedules.keep(second, schedule, sleep=sleep)
    assert schedules.last_run(second, schedule) is resumed  # its turn skipped: no second run beside it
    gate.set()
    await second.runs.wait(run.run_id)
    started = await schedules.turn(second, schedule, resumed)  # ended: the next turn starts a new run
    assert started is not resumed
    await second.runs.wait(started.run_id)


async def test_a_runs_trace_is_its_id_and_a_resumed_part_is_marked():
    store, saver = InMemoryStore(), InMemorySaver()
    launched = []

    async def launch(registry):
        async def execute(run, spec, graph_input, config, after=(), options=None):
            launched.append(config)
            run.status = "success"
        registry.runs._execute = execute

    first = process(store, saver, stepping_graph([]))
    await launch(first)
    thread = await first.threads.create(caller=CALLER)
    run = await first.runs.start({"thread_id": thread.thread_id, "agent_id": "stepper", "input": say("go"),
                                  "config": {"metadata": {"topic": "q3"}, "run_id": str(uuid.uuid4())}}, CALLER)
    await first.runs.wait(run.run_id)
    [config] = launched
    assert config["run_id"] == uuid.UUID(run.run_id)  # the body's own run_id doesn't stand
    stamped = {"aps_tenant": CALLER.tenant_id, "aps_caller": CALLER.kind, "aps_platform": "test",
               "aps_agent": "stepper", "aps_agent_version": "stepper", "aps_revision": "unknown",
               "aps_server": config["metadata"]["aps_server"], "aps_run_id": run.run_id}
    assert config["metadata"] == {"topic": "q3", **stamped}
    assert "aps_run_id" not in config["configurable"]

    run.status = "running"  # stopped by a restart, as the store keeps it
    await first.runs.save(run)
    second = process(store, saver, stepping_graph([]))
    await launch(second)
    await second.load()
    await second.runs.wait(run.run_id)
    resumed = launched[-1]
    assert resumed["run_id"] != uuid.UUID(run.run_id)
    assert resumed["metadata"] == {"topic": "q3", **stamped, "aps_resumed": True}



async def test_a_lead_whose_members_are_out_keeps_its_turn_across_a_restart():
    """One game at a time survives a restart: the next process gives the turn back to the thread whose members are
    still out (`Runs.hold_again`) before the next game's waiting run can take it; the member's end then wakes the
    lead (`Wakes.finished`, no A2A call waits on a resumed run), whose turn ends idle, and the next game runs."""
    steps, store, saver = [], InMemoryStore(), InMemorySaver()

    def processes(member_waits):
        return Registry([AgentSpec("stepper", stepping_graph(steps, member_waits)),
                         AgentSpec("quick", stepping_graph(steps))], store=store, checkpointer=saver)

    first = processes(asyncio.Event())
    lead = await first.threads.create(caller=CALLER)
    member = await first.runs.start({"agent_id": "stepper", "input": say("research")}, CALLER,
                                    own={"a2a_task_id": "m-1", "a2a_parent_thread": lead.thread_id})
    await until(lambda: waiting_to_write(first, member.thread_id))
    gate = {"key": "subscription:acme:one-game", "limit": 1}
    turn = await first.runs.start({"thread_id": lead.thread_id, "agent_id": "quick", "input": say("game 1")},
                                  CALLER, gate=gate)
    await first.runs.wait(turn.run_id)
    assert lead.thread_id in first.runs.held
    game2 = await first.runs.start({"agent_id": "quick", "input": say("game 2")}, CALLER, gate=gate)
    await asyncio.sleep(0.1)
    assert game2.status == "pending"
    await first.runs.stop()

    member_back = asyncio.Event()
    second = processes(member_back)
    await second.load()
    assert lead.thread_id in second.runs.held  # taken back before game 2's run could take it
    await asyncio.sleep(0.2)
    assert second.runs.records[game2.run_id].status == "pending"
    member_back.set()  # the member ends: its lead wakes, its turn ends idle, the turn goes to game 2
    await second.runs.wait(game2.run_id)
    assert second.runs.records[game2.run_id].status == "success" and lead.thread_id not in second.runs.held
    woke = [r for r in second.runs.records.values()
            if r.thread_id == lead.thread_id and r.metadata.get("a2a_wake") == "m-1:completed"]
    assert len(woke) == 1 and woke[0].status == "success"
