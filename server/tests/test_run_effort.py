"""A run has no reasoning effort: each model runs as its model card says (agent-harness). A body that still asks for
one is a 400 that says what to drop; a leftover `X-Run-Effort` header or A2A `effort` changes nothing, and no effort
reaches the graph, the run's record, its trace or its end event."""

from typing import Annotated, TypedDict

import httpx
import pytest
from langchain_core.messages import AIMessage, AnyMessage
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from test_a2a import message
from test_approvals import LEO, say

from ap_server import events, traces
from ap_server.main import create_app
from ap_server.registry import AgentSpec, Registry

pytestmark = pytest.mark.anyio


class Chat(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


def effort_graph():
    """Answers with whether its config carries an effort."""

    def act(state, config):
        return {"messages": [AIMessage(f"has_effort={'effort' in config['configurable']}")]}

    builder = StateGraph(Chat)
    builder.add_node("act", act)
    builder.add_edge(START, "act")
    return builder.compile()


def served():
    r = Registry([AgentSpec("thinker", effort_graph())], bus=events.MemoryBus())
    app = create_app(r, public_url="http://test")
    return r, app, httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def answer(done):
    return done.json()["values"]["messages"][-1]["content"]


async def test_a_run_that_asks_for_an_effort_is_told_to_drop_it():
    r, _app, client = served()
    async with client:
        in_config = await client.post("/runs/wait", json={"agent_id": "thinker", "input": say("plan"),
                                                          "config": {"configurable": {"effort": "high"}}},
                                      headers=LEO)
        thread = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        in_context = await client.post(f"/threads/{thread}/runs/wait",   # LangGraph's route: it carries a context
                                       json={"assistant_id": "thinker", "input": say("plan"),
                                             "context": {"effort": "low"}}, headers=LEO)
    for refused in (in_config, in_context):
        assert refused.status_code == 400 and refused.json()["code"] == "bad_effort"
        assert "drop `effort`" in refused.json()["message"]
    assert not r.runs.records  # neither ran


async def test_no_effort_reaches_the_graph_or_what_the_run_keeps():
    r, _app, client = served()
    async with client:
        plain = await client.post("/runs/wait", json={"agent_id": "thinker", "input": say("plan")}, headers=LEO)
        header = await client.post("/runs/wait", json={"agent_id": "thinker", "input": say("plan")},
                                   headers={**LEO, "X-Run-Effort": "xhigh"})   # an older leader's member client
        sent = await client.post("/a2a", json=message("plan", agent_id="thinker", effort="high"),
                                 headers={"A2A-Version": "1.0"})
    assert answer(plain) == answer(header) == "has_effort=False"
    assert sent.status_code == 200, sent.text
    assert all(not hasattr(run, "effort") for run in r.runs.records.values())
    kept = [item.value["content"] for item in await r.store.asearch(traces.TRACES, limit=10)]
    assert kept and not any('"effort"' in content for content in kept)
    ended = [e["data"] for e in r.events.bus.events if e["source"] == "runs"]
    assert ended and not any("effort" in e for e in ended)
