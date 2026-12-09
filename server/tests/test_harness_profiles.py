"""Optional harness integration: real profile graphs over Agent Protocol's identity and run surface."""

import hashlib

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage
from langgraph.store.memory import InMemoryStore
from pydantic import Field

pytest.importorskip("agent_harness.agents.profiles")

from agent_harness.agents import AgentBuilder, AgentRegistry, RegistrySource, standard
from agent_harness.agents.profiles import install_profiles
from agent_harness.backend.namespaces import label
from agent_harness.context import FLEET

from ap_server.identity import Identities
from ap_server.main import create_app
from ap_server.registry import Registry

pytestmark = pytest.mark.anyio


class Recording(GenericFakeChatModel):
    prompts: list = Field(default_factory=list)

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.prompts.append(messages[0].text)
        return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


def model(*calls):
    turns = [AIMessage(content="", tool_calls=[{"id": f"c{i}", "name": name, "args": args}])
             for i, (name, args) in enumerate(calls)]
    return Recording(messages=iter([*turns, AIMessage(content="Profile answered.")]))


def world(models):
    store = InMemoryStore()
    install_profiles(store, [
        {"tenant": "resume-test", "profiles": ["resume"]},
        {"tenant": "quantlay-test", "profiles": ["quantlay"]},
        {"tenant": "household-test", "profiles": ["family"]},
    ], cards=FLEET)
    # Match serving.source: standard capabilities, no explicit graph/backend store.
    # The protocol binds its actual store and checkpointer to each source graph.
    builder = AgentBuilder(AgentRegistry(store), FLEET, standard(),
                           model_for=lambda card, *_: models.pop(0))
    keys = {
        hashlib.sha256(b"resume-test-key").hexdigest(): {"platform_id": "resume", "tenant_id": "resume-test"},
        hashlib.sha256(b"quantlay-test-key").hexdigest(): {"platform_id": "quantlay", "tenant_id": "quantlay-test"},
    }
    registry = Registry([], source=RegistrySource(builder), store=store,
                        identities=Identities(secret="profile-test-secret", platforms=keys))
    return store, create_app(registry, public_url="http://test")


def headers(platform, visitor="v1"):
    return {"Authorization": f"Bearer {platform}-test-key", "X-Visitor-Id": visitor}


async def invoke(client, platform, agent, visitor="v1", **fields):
    return await client.post("/runs/wait", headers=headers(platform, visitor), json={
        "agent_id": agent, "input": {"messages": [{"role": "user", "content": "Help me inspect this."}]},
        **fields,
    })


async def test_public_resume_profile_is_pinned_and_reads_its_actual_seeded_context():
    recording = model(("read_file", {"file_path": "/memories/project/context.md"}))
    store, app = world([recording])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        listed = await client.post("/agents/search", json={}, headers=headers("resume"))
        assert "resume-ask" in {a["agent_id"] for a in listed.json()}
        response = await invoke(client, "resume", "resume-ask")
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["run"]["agent_id"] == "resume-ask@1" and data["run"]["status"] == "success"
    assert "Leo Coleman is an applied AI engineer" in str(data["messages"])
    assert "at most 90 words" in recording.prompts[0]
    assert store.search(("resume-test", "project-user")) == []


async def test_reader_preferences_use_the_servers_visitor_identity_and_thread_ownership():
    recording = model(("write_file", {"file_path": "/memories/user/AGENTS.md", "content": "Compact display."}))
    store, app = world([recording])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        created = await client.post("/threads", json={}, headers=headers("quantlay", "reader-a"))
        thread = created.json()["thread_id"]
        response = await invoke(client, "quantlay", "quantlay-desk", visitor="reader-a", thread_id=thread)
        assert response.status_code == 200, response.text
        own = await client.get(f"/threads/{thread}", headers=headers("quantlay", "reader-a"))
        assert own.status_code == 200
        other = await client.get(f"/threads/{thread}", headers=headers("quantlay", "reader-b"))
        assert other.status_code == 404
    namespace = ("quantlay-test", "project-user", "quantlay", label("quantlay/reader-a"))
    assert "Compact display." in str(store.get(namespace, "/AGENTS.md").value)
    assert store.get(("quantlay-test", "project-user", "quantlay", label("quantlay/reader-b")), "/AGENTS.md") is None


async def test_visitor_cannot_invoke_household_memory_by_supplying_household_context():
    recording = model()
    _, app = world([recording])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await invoke(client, "resume", "family-assistant", context={
            "tenant_id": "household-test", "team_id": "family", "acting_for": "adult@example.test",
        })
    assert response.status_code == 200, response.text
    assert response.json()["run"]["status"] == "error"
    assert recording.prompts == []
