"""Traces and schedules: each run leaves its trace in the server's store for the tuning loop, out of clients'
reach, and a schedule starts runs on its own."""

import asyncio
import json
from typing import Annotated, TypedDict

import httpx
import pytest
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AnyMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from test_approvals import LEO, mailer_agent, resume, say, started

from ap_server import events, schedules, traces
from ap_server.echo import echo_graph
from ap_server.main import create_app
from ap_server.registry import RUNS, AgentSpec, Registry, ToolSpec

pytestmark = pytest.mark.anyio


class Count(TypedDict):
    n: int


def failing_graph():
    def fail(state):
        raise RuntimeError("the source is down")

    builder = StateGraph(Count)
    builder.add_node("fail", fail)
    builder.add_edge(START, "fail")
    return builder.compile()


class Chat(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


class Metered(BaseChatModel):
    """A model that answers "ok" with its usage as vLLM reports it, through agent-harness's `FleetChat`."""

    model_name: str
    tokens: tuple  # input, output, prefix-cache hits, reasoning

    @property
    def _llm_type(self):
        return "metered"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        sent, said, cached, reasoned = self.tokens
        usage = {"input_tokens": sent, "output_tokens": said, "total_tokens": sent + said,
                 "input_token_details": {"cache_read": cached}, "output_token_details": {"reasoning": reasoned}}
        reply = AIMessage("ok", usage_metadata=usage, response_metadata={"model_name": self.model_name})
        return ChatResult(generations=[ChatGeneration(message=reply)])


def metered_graph():
    """A judge's call to route the turn, then two turns on the routed model: what a routed agent's run makes."""
    judge = Metered(model_name="nemotron-3.5-lightning", tokens=(40, 5, 0, 3))
    planner = Metered(model_name="nemotron-3-super", tokens=(100, 20, 64, 12))

    async def answer(state):
        await judge.ainvoke(state["messages"])
        first = await planner.ainvoke(state["messages"])
        return {"messages": [await planner.ainvoke([*state["messages"], first])]}

    builder = StateGraph(Chat)
    builder.add_node("answer", answer)
    builder.add_edge(START, "answer")
    return builder.compile()


def registry(traced=True):
    return Registry(
        [AgentSpec("mailer", mailer_agent(), metadata={"model": "nemotron-3-nano-omni"}),
         AgentSpec("broken", failing_graph(), messages=False),
         AgentSpec("echo", echo_graph())],
        tools=[ToolSpec("send_email", effect="outward")],
        traced=traced,
    )


def client_for(r):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(r, public_url="http://test")),
                             base_url="http://test")


async def kept(r):
    """The traces the store holds, by path."""
    items = await r.store.asearch(traces.TRACES, limit=100)
    return {item.key: json.loads(item.value["content"]) for item in items}


async def test_a_run_that_stops_for_a_person_and_its_answer_each_leave_a_trace():
    r = registry()
    async with client_for(r) as client:
        tid = await started(client, "mailer", say("restart the cache"), LEO)
        done = await resume(client, tid, {"decisions": [{"type": "reject", "message": "not today"}]}, LEO)
        assert done.json()["run"]["status"] == "success"
    found = await kept(r)
    first, second = sorted(found.values(), key=lambda t: t["started_at"])
    assert first["status"] == "interrupted" and first["agent"] == "mailer"
    assert first["agent_metadata"] == {"model": "nemotron-3-nano-omni"}
    assert first["tenant"] and first["caller"] == "person" and first["platform"] is None
    assert [m["type"] for m in first["messages"]] == ["human", "ai"]
    assert first["messages"][1]["tool_calls"][0]["name"] == "send_email"
    [asked] = first["asked"]
    assert asked["action_requests"][0]["name"] == "send_email"
    [answer] = second["answers"]
    assert {k: answer[k] for k in ("tool", "args", "decision")} == {
        "tool": "send_email", "args": {"to": "ops@example.com", "body": "restart the cache"},
        "decision": {"type": "reject", "message": "not today"}}
    assert answer["asked_run_id"] == first["run_id"]                     # the run that stopped for the person
    assert answer["asked_at"] is not None and answer["asked_at"] <= answer["answered_at"]
    assert answer["wait_s"] >= 0.0
    assert [m["type"] for m in second["messages"]] == ["tool", "ai"]   # only what the resume added
    assert second["status"] == "success" and second["asked"] == []
    items = await r.store.asearch(traces.TRACES, limit=100)
    assert all(isinstance(i.value["ts"], float) for i in items)          # the number the tuning loop filters on
    for path, value in found.items():
        assert path == f"/{value['started_at'][:10]}/mailer/{value['run_id']}.json"
        assert "leo@example.com" not in json.dumps(value)              # never which person


async def test_a_failed_run_keeps_its_error():
    r = registry()
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "broken", "input": {"n": 1}}, headers=LEO)
        assert done.json()["run"]["status"] == "error"
    [trace] = (await kept(r)).values()
    assert trace["status"] == "error" and trace["error"] == "RuntimeError: the source is down"
    assert trace["errors"] == [{"error": "RuntimeError", "message": "the source is down"}]
    assert trace["messages"] == []


async def test_traces_can_be_turned_off_and_no_client_reaches_them():
    off = registry(traced=False)
    async with client_for(off) as client:
        await client.post("/runs/wait", json={"agent_id": "echo", "input": say("hi")}, headers=LEO)
    assert await kept(off) == {}
    on = registry()
    async with client_for(on) as client:
        await client.post("/runs/wait", json={"agent_id": "echo", "input": say("hi")}, headers=LEO)
        assert await kept(on)
        found = await client.post("/store/items/search", json={"namespace_prefix": ["aps", "traces"]},
                                  headers=LEO)
        assert found.json() == {"items": []}


async def test_a_run_counts_its_tokens_by_model_in_its_record_trace_and_end():
    r = Registry([AgentSpec("planner", metered_graph())], bus=events.MemoryBus())
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "planner", "input": say("plan the week")},
                                 headers=LEO)
        assert done.json()["run"]["status"] == "success"
    usage = {"nemotron-3-super": {"input_tokens": 200, "output_tokens": 40, "total_tokens": 240,
                                  "input_token_details": {"cache_read": 128},
                                  "output_token_details": {"reasoning": 24}},
             "nemotron-3.5-lightning": {"input_tokens": 40, "output_tokens": 5, "total_tokens": 45,
                                        "input_token_details": {"cache_read": 0},
                                        "output_token_details": {"reasoning": 3}}}
    [run] = r.runs.records.values()
    assert run.usage == usage
    assert (await r.store.aget((*RUNS, run.subject.tenant_id), run.run_id)).value["usage"] == usage
    [trace] = (await kept(r)).values()
    assert trace["usage"] == usage
    [ended] = [e for e in r.events.bus.events if e["source"] == "runs"]
    assert ended["kind"] == "success" and ended["data"]["usage"] == usage


def test_a_message_keeps_what_the_loop_reads_and_cuts_long_text():
    view = traces.message_view({
        "type": "ai", "content": "x" * (traces.CUT + 5), "id": "m1",
        "tool_calls": [{"name": "read", "args": {"u": 1}, "id": "c1", "type": "tool_call"}],
        "additional_kwargs": {"reasoning_content": "because"},
        "response_metadata": {"model_name": "nemotron-3-super", "switchyard": {"group": "plan"}, "logprobs": [1]},
        "usage_metadata": {"input_tokens": 3, "output_tokens": 4}})
    assert view["content"].endswith("[5 more characters cut]")
    assert view["tool_calls"] == [{"name": "read", "args": {"u": 1}, "id": "c1"}]
    assert view["reasoning"] == "because" and view["usage"] == {"input_tokens": 3, "output_tokens": 4}
    assert view["response_metadata"] == {"model_name": "nemotron-3-super", "switchyard": {"group": "plan"}}
    parts = traces.message_view({"type": "human", "content": [{"type": "text", "text": "see"},
                                                              {"type": "image", "url": "data:..."}]})
    assert parts["content"] == [{"type": "text", "text": "see"}, {"type": "image"}]


def test_schedules_are_checked():
    [s] = schedules.Schedule.many('[{"agent_id": "echo", "every_minutes": 5}]', "estate-internal")
    assert (s.agent_id, s.every_minutes, s.tenant_id, s.input) == ("echo", 5.0, "estate-internal", {})
    assert s.caller.identity == "platform:schedule" and s.caller.tenant_id == "estate-internal"
    for bad in ('{"agent_id": "echo"}', '[{"agent_id": "echo", "every_minutes": 0}]',
                '[{"agent_id": "", "every_minutes": 5}]', '[{"agent_id": "echo", "every_minutes": 5, "at": 1}]',
                '[{"agent_id": "echo", "every_minutes": 5, "tenant_id": "aps"}]'):
        with pytest.raises((ValueError, TypeError)):
            schedules.Schedule.many(bad, "default")


async def test_a_schedule_runs_its_agent_and_skips_a_turn_while_its_run_goes_on():
    r = registry()
    [s] = schedules.Schedule.many('[{"agent_id": "echo", "every_minutes": 1, "tenant_id": "estate-internal", '
                                  '"input": {"messages": [{"role": "user", "content": "scan"}]}}]', "default")
    run = await schedules.turn(r, s)
    assert run.subject.identity == "platform:schedule" and run.subject.tenant_id == "estate-internal"
    run.status = "running"                                       # still going: the next turn skips
    assert await schedules.turn(r, s, run) is run
    await asyncio.wait({run.task})
    assert (await schedules.turn(r, s, run)) is not run           # ended: the next turn starts a new run
    missing = schedules.Schedule("nobody", 1.0, "default")
    assert await schedules.turn(r, missing) is None              # can't start: logged, tried again next turn


async def test_a_schedule_keeps_its_cadence_until_cancelled():
    r = registry()
    turns = []

    async def sleep(seconds):                                     # each turn comes after the last run ended
        turns.append(seconds)
        if len(turns) > 3:
            raise asyncio.CancelledError
        going = [run.task for run in r.runs.records.values() if run.task is not None and not run.task.done()]
        if going:
            await asyncio.wait(going)

    [s] = schedules.Schedule.many('[{"agent_id": "echo", "every_minutes": 2}]', "default")
    with pytest.raises(asyncio.CancelledError):
        await schedules.keep(r, s, sleep=sleep)
    assert turns == [120.0] * 4
    assert len([run for run in r.runs.records.values() if run.agent_id == "echo"]) == 3
