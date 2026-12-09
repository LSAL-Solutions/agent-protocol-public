"""What LangSmith Studio reads, with the LangGraph SDK itself: the server's facts, the agents as assistants (their
graphs, schemas and subgraphs; read-only), and a thread's state, history, updates and a run's joined stream."""

import asyncio
from typing import Annotated, TypedDict

import httpx
import pytest
from langchain_core.messages import AIMessage
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.runtime import Runtime
from langgraph.types import interrupt
from langgraph_sdk.client import LangGraphClient
from langgraph_sdk.errors import ConflictError, NotFoundError

from ap_server.main import create_app
from ap_server.registry import AgentSpec, Registry

pytestmark = pytest.mark.anyio

LEO = {"Cf-Access-Authenticated-User-Email": "leo@example.com"}
BOB = {"Cf-Access-Authenticated-User-Email": "bob@example.com"}


class Messages(TypedDict):
    messages: Annotated[list, add_messages]


class Who(TypedDict):
    name: str


def greeter():
    def greet(state, runtime: Runtime[Who]):
        return {"messages": [AIMessage(content=f"hello {runtime.context['name']}")]}

    builder = StateGraph(Messages, context_schema=Who)
    builder.add_node("greet", greet)
    builder.add_edge(START, "greet")
    return builder.compile()


def asker():
    def ask(state):
        return {"messages": [AIMessage(content=interrupt("which week?"))]}

    builder = StateGraph(Messages)
    builder.add_node("ask", ask)
    builder.add_edge(START, "ask")
    return builder.compile()


def team():
    """A graph with the greeter as a subgraph node."""
    builder = StateGraph(Messages, context_schema=Who)
    builder.add_node("member", greeter())
    builder.add_edge(START, "member")
    return builder.compile()


@pytest.fixture
def app():
    return create_app(Registry([
        AgentSpec("greeter", greeter(), name="Greeter", description="says hello", metadata={"tier": "demo"}),
        AgentSpec("asker", asker()),
        AgentSpec("team", team()),
    ]), public_url="http://test")


@pytest.fixture
async def sdk(app):
    async with LangGraphClient(httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                                 headers=LEO)) as c:
        yield c


async def test_info_says_assistants_are_on(app):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        body = (await c.get("/info")).json()
    assert body["flags"]["assistants"] is True and body["flags"]["crons"] is False
    assert body["version"] and body["langgraph_py_version"]


async def test_the_agents_are_assistants_with_graphs_and_schemas(sdk):
    found = await sdk.assistants.search()
    assert [a["assistant_id"] for a in found] == ["greeter", "asker", "team"]
    greeter_ = await sdk.assistants.get("greeter")
    assert greeter_["graph_id"] == "greeter" and greeter_["name"] == "Greeter"
    assert greeter_["description"] == "says hello" and greeter_["metadata"] == {"tier": "demo"}
    assert [a["assistant_id"] for a in await sdk.assistants.search(metadata={"tier": "demo"})] == ["greeter"]
    assert [a["assistant_id"] for a in await sdk.assistants.search(graph_id="asker")] == ["asker"]
    assert await sdk.assistants.count() == 3

    graph = await sdk.assistants.get_graph("greeter")
    assert {n["id"] for n in graph["nodes"]} >= {"__start__", "greet"}
    assert {(e["source"], e["target"]) for e in graph["edges"]} >= {("__start__", "greet")}
    deep = await sdk.assistants.get_graph("team", xray=True)
    assert any("greet" in n["id"] for n in deep["nodes"])

    schemas = await sdk.assistants.get_schemas("greeter")
    assert schemas["graph_id"] == "greeter"
    assert "messages" in schemas["input_schema"]["properties"]
    assert "name" in schemas["context_schema"]["properties"]

    subgraphs = await sdk.assistants.get_subgraphs("team")
    assert list(subgraphs) == ["member"] and "messages" in subgraphs["member"]["input_schema"]["properties"]
    assert [v["assistant_id"] for v in await sdk.assistants.get_versions("greeter")] == ["greeter"]

    with pytest.raises(NotFoundError):
        await sdk.assistants.get("nobody")
    with pytest.raises(httpx.HTTPStatusError) as refused:
        await sdk.assistants.create(graph_id="greeter")
    assert refused.value.response.status_code == 405


async def test_a_threads_state_history_and_an_update_make_a_new_checkpoint(sdk):
    thread = await sdk.threads.create()
    empty = await sdk.threads.get_state(thread["thread_id"])
    assert empty["values"] == {} and empty["checkpoint"] is None

    await sdk.runs.wait(thread["thread_id"], "greeter", input={"messages": [{"role": "user", "content": "hi"}]},
                        context={"name": "leo"})
    state = await sdk.threads.get_state(thread["thread_id"])
    assert [m["content"] for m in state["values"]["messages"]] == ["hi", "hello leo"]
    assert state["next"] == [] and state["checkpoint"]["checkpoint_id"] and state["parent_checkpoint"]

    history = await sdk.threads.get_history(thread["thread_id"], limit=10)
    assert history[0]["checkpoint"]["checkpoint_id"] == state["checkpoint"]["checkpoint_id"]
    assert len(history) >= 3
    earlier = await sdk.threads.get_state(thread["thread_id"], checkpoint_id=history[1]["checkpoint"]["checkpoint_id"])
    assert earlier["checkpoint"]["checkpoint_id"] == history[1]["checkpoint"]["checkpoint_id"]

    updated = await sdk.threads.update_state(thread["thread_id"], {"messages": [{"role": "user", "content": "again"}]},
                                             as_node="greet")
    assert updated["checkpoint"]["checkpoint_id"] != state["checkpoint"]["checkpoint_id"]
    latest = await sdk.threads.get_state(thread["thread_id"])
    assert latest["values"]["messages"][-1]["content"] == "again"
    assert await sdk.threads.count() == 1


async def test_a_paused_thread_shows_its_interrupt_and_the_node_next(sdk):
    thread = await sdk.threads.create()
    await sdk.runs.wait(thread["thread_id"], "asker", input={"messages": [{"role": "user", "content": "plan"}]})
    state = await sdk.threads.get_state(thread["thread_id"])
    assert state["next"] == ["ask"]
    assert [i["value"] for i in state["interrupts"]] == ["which week?"]
    assert state["tasks"][0]["name"] == "ask" and state["tasks"][0]["interrupts"][0]["value"] == "which week?"


async def test_another_persons_thread_state_is_not_theirs(app, sdk):
    thread = await sdk.threads.create()
    await sdk.runs.wait(thread["thread_id"], "greeter", input={"messages": [{"role": "user", "content": "hi"}]},
                        context={"name": "leo"})
    async with LangGraphClient(httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                                 headers=BOB)) as bob:
        with pytest.raises(NotFoundError):
            await bob.threads.get_state(thread["thread_id"])
        with pytest.raises(NotFoundError):
            await bob.threads.update_state(thread["thread_id"], {"messages": []})
        assert await bob.threads.count() == 0


async def test_a_run_s_stream_can_be_joined_and_waited_on(sdk):
    thread = await sdk.threads.create()
    run = await sdk.runs.create(thread["thread_id"], "greeter",
                                input={"messages": [{"role": "user", "content": "hi"}]}, context={"name": "leo"})
    events = [part.event async for part in sdk.runs.join_stream(thread["thread_id"], run["run_id"])]
    assert events and events[-1] == "end"
    outcome = await sdk.runs.join(thread["thread_id"], run["run_id"])
    assert outcome["messages"][-1]["content"] == "hello leo"


async def test_a_state_update_waits_for_the_run_in_flight(app, sdk):
    gate = asyncio.Event()

    async def hold(state):
        await gate.wait()
        return {"messages": [AIMessage(content="done")]}

    builder = StateGraph(Messages)
    builder.add_node("hold", hold)
    builder.add_edge(START, "hold")
    app.state.registry.agents.specs["held"] = app.state.registry.agents._bind(AgentSpec("held", builder.compile()))
    thread = await sdk.threads.create()
    run = await sdk.runs.create(thread["thread_id"], "held", input={"messages": [{"role": "user", "content": "go"}]})
    for _ in range(500):
        if (await sdk.runs.get(thread["thread_id"], run["run_id"]))["status"] == "running":
            break
        await asyncio.sleep(0.01)
    with pytest.raises(ConflictError):
        await sdk.threads.update_state(thread["thread_id"], {"messages": []})
    gate.set()
    await sdk.runs.join(thread["thread_id"], run["run_id"])


async def test_a_browser_s_plain_fetch_is_read_as_json(app):
    """Studio's connection check: a JSON string sent as text/plain, or no body at all, is still a search."""
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test", headers=LEO) as c:
        as_text = await c.post("/assistants/search", content=b'{"limit": 1}', headers={"content-type": "text/plain;charset=UTF-8"})
        assert as_text.status_code == 200 and len(as_text.json()) == 1
        empty = await c.post("/assistants/search")
        assert empty.status_code == 200 and len(empty.json()) == 3
        threads = await c.post("/threads/search", content=b'{"limit": 5}')
        assert threads.status_code == 200
        not_json = await c.post("/assistants/search", content=b"limit=1", headers={"content-type": "text/plain"})
        assert not_json.status_code == 422
