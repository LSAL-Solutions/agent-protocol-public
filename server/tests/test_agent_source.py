"""Agents from an agent source (`APS_AGENT_SOURCE`): listed by id, built once per version a run names, threads kept
on their version, A2A skills from the source as it changes, and versions served to the LangGraph SDK."""

import httpx
import pytest
from conftest import conforms
from langchain_core.messages import AIMessage
from langgraph.graph import START, MessagesState, StateGraph
from langgraph.store.memory import InMemoryStore
from langgraph_sdk.client import LangGraphClient

from ap_server.__main__ import agents_from, index_from, source_from
from ap_server.echo import echo_graph
from ap_server.registry import AgentSpec, Registry

pytestmark = pytest.mark.anyio


def say(text):
    return {"messages": [{"role": "user", "content": text}]}


def answering(version):
    def answer(state):
        return {
            "messages": [
                AIMessage(content=f"v{version}: {state['messages'][-1].content}")
            ]
        }

    builder = StateGraph(MessagesState)
    builder.add_node("answer", answer)
    builder.add_edge(START, "answer")
    return builder.compile()


class Versions:
    """An agent source in miniature: each agent's versions, the latest current, as agent-harness's registry keeps
    them."""

    def __init__(self, store=None):
        self.store, self.agents, self.built = store, {}, []
        skill = {
            "id": "research",
            "name": "Research",
            "description": "Finds things.",
            "tags": ["search"],
            "examples": ["Who leads in sacks?"],
        }
        self.save("researcher", "Reads and reports.", [skill])
        self.save("researcher", "Reads and reports.", [skill])

    def save(self, agent_id, description, skills=()):
        versions = self.agents.setdefault(agent_id, [])
        versions.append({"description": description, "skills": list(skills)})

    def entry(self, agent_id, version):
        saved = self.agents[agent_id][version - 1]
        return {
            "agent_id": agent_id,
            "name": agent_id,
            "description": saved["description"],
            "metadata": {"version": version},
            "skills": saved["skills"],
        }

    def listed(self):
        return [self.entry(a, len(v)) for a, v in self.agents.items()]

    def pin(self, ref):
        name, _, version = ref.partition("@")
        versions = self.agents.get(name)
        if versions is None:
            return None
        if version in ("", "latest"):
            return f"{name}@{len(versions)}"
        return ref if version.isdigit() and 1 <= int(version) <= len(versions) else None

    def spec(self, pinned):
        self.built.append(pinned)
        name, _, version = pinned.partition("@")
        return {
            **self.entry(name, int(version)),
            "agent_id": pinned,
            "graph": answering(int(version)),
        }


@pytest.fixture
def source():
    return Versions()


@pytest.fixture
def registry(source):
    return Registry([AgentSpec("echo", echo_graph())], source=source)


async def wait(client, **body):
    response = await client.post("/runs/wait", json=body)
    if response.status_code != 200:
        return response
    return conforms(response, "POST", "/runs/wait").json()


async def test_a_sources_agents_are_listed_and_run_by_version(client, source):
    found = conforms(
        await client.post("/agents/search", json={}), "POST", "/agents/search"
    ).json()
    assert [a["agent_id"] for a in found] == ["echo", "researcher"]
    assert found[1]["metadata"] == {"version": 2}
    assert (await client.get("/")).json()["agents"] == ["echo", "researcher"]

    latest = await wait(client, agent_id="researcher", input=say("hi"))
    assert latest["run"]["agent_id"] == "researcher@2"
    assert latest["messages"][-1]["content"] == "v2: hi"
    first = await wait(client, agent_id="researcher@1", input=say("hi"))
    assert first["messages"][-1]["content"] == "v1: hi"
    await wait(client, agent_id="researcher@1", input=say("again"))
    agent = conforms(
        await client.get("/agents/researcher@latest"), "GET", "/agents/{agent_id}"
    ).json()
    assert agent["agent_id"] == "researcher@2"
    assert source.built == [
        "researcher@2",
        "researcher@1",
    ]  # each version is built once

    for missing in ("researcher@9", "ghost"):
        response = await wait(client, agent_id=missing, input=say("hi"))
        assert response.status_code == 404
        assert response.json()["code"] == "agent_not_found"


async def test_a_thread_stays_on_the_version_it_started_on(client, source):
    tid = (await client.post("/threads", json={})).json()["thread_id"]
    await wait(client, thread_id=tid, agent_id="researcher", input=say("one"))
    source.save("researcher", "Reads more.")  # version 3 is now current
    for ref in ("researcher", "researcher@latest"):
        done = await wait(client, thread_id=tid, agent_id=ref, input=say("two"))
        assert done["run"]["agent_id"] == "researcher@2"
        assert done["messages"][-1]["content"] == "v2: two"
    refused = await wait(client, thread_id=tid, agent_id="researcher@3", input=say("x"))
    assert refused.status_code == 409
    assert refused.json()["code"] == "thread_belongs_to_another_agent"
    fresh = await wait(client, agent_id="researcher", input=say("three"))
    assert fresh["messages"][-1]["content"] == "v3: three"


async def test_the_sdk_runs_a_pinned_version(app):
    transport = httpx.ASGITransport(app=app)
    async with LangGraphClient(
        httpx.AsyncClient(transport=transport, base_url="http://test")
    ) as sdk:
        tid = (await sdk.threads.create())["thread_id"]
        out = await sdk.runs.wait(tid, "researcher@1", input=say("hi"))
        assert out["messages"][-1]["content"] == "v1: hi"
        (run,) = await sdk.runs.list(tid)
        assert run["assistant_id"] == "researcher@1" and run["status"] == "success"


async def test_the_a2a_card_has_the_sources_skills_as_they_change(client, source):
    card = (await client.get("/.well-known/agent-card.json")).json()
    assert [s["id"] for s in card["skills"]] == ["echo", "researcher.research"]
    research = card["skills"][1]
    assert research["tags"] == ["agent", "researcher", "search"]
    assert research["examples"] == ["Who leads in sacks?"]
    source.save("reviewer", "Checks claims.")
    card = (await client.get("/.well-known/agent-card.json")).json()
    assert [s["id"] for s in card["skills"]] == [
        "echo",
        "researcher.research",
        "reviewer",
    ]


async def make(store):
    return Versions(store)


def index(env):
    """A vector index when the environment names an embedding model, as agent-harness's `server_index` does."""
    if not env.get("EMBED"):
        return None
    return {"dims": 2, "embed": lambda texts: [[1.0, 0.0] for _ in texts], "fields": ["text"]}


async def test_aps_agent_source_is_made_over_the_servers_store():
    env = {"APS_AGENT_SOURCE": "test_agent_source:make"}
    store = InMemoryStore()
    source = await source_from(env, store)
    assert isinstance(source, Versions) and source.store is store
    assert agents_from(env) == []  # no echo agent beside a source
    assert await source_from({}, store) is None
    registry = Registry([], source=source)
    assert [a.agent_id for a in await registry.agents.listed()] == ["researcher"]
    with pytest.raises(ValueError):
        Registry([])


def test_aps_store_index_is_made_from_the_environment():
    assert index_from({}) is None
    assert index_from({"APS_STORE_INDEX": "test_agent_source:index"}) is None
    made = index_from({"APS_STORE_INDEX": "test_agent_source:index", "EMBED": "1"})
    assert made["dims"] == 2 and made["fields"] == ["text"]
    assert InMemoryStore(index=made).index_config is not None
