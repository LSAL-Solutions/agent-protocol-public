"""Optional harness integration: a harness agent served here subscribes with its event tool, a signed GitHub merge
wakes its thread, and it publishes its structured report, from the webhook to the report."""

import json

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage
from langgraph.store.memory import InMemoryStore
from test_approvals import LEO, say
from test_events import github_sources, hook, merged_pr, settled

pytest.importorskip("agent_harness.events")

from agent_harness.agents import (
    AgentBuilder,
    AgentRegistry,
    AgentVersion,
    RegistrySource,
    standard,
)
from agent_harness.context import FLEET

from ap_server import events
from ap_server.main import create_app
from ap_server.registry import Registry

pytestmark = pytest.mark.anyio


class Scripted(GenericFakeChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


def call(name, **args):
    return AIMessage(content="", tool_calls=[{"id": f"c-{name}", "name": name, "args": args}])


async def test_a_harness_agent_is_woken_by_a_merge_and_reports_on_it():
    store = InMemoryStore()
    registry = AgentRegistry(store)
    registry.save(AgentVersion(agent_id="watcher", kind="deep-agent", description="Watches merges.",
                               model="nemotron-3-nano-omni", tools=("harness.events",)))
    model = Scripted(messages=iter([
        call("subscribe_events", pattern="github.pull_request.merged", match={"repo": "o/r"}, note="merges of o/r"),
        AIMessage(content="Watching."),
        call("report_pull_request", in_reply_to="d-7", summary="Merged; nothing left to do.", repo="o/r", number=7,
             state="merged"),
        AIMessage(content="Reported.")]))
    builder = AgentBuilder(registry, FLEET, standard(), model_for=lambda card, *_: model)
    server = Registry([], source=RegistrySource(builder), store=store, bus=events.MemoryBus())
    app = create_app(server, public_url="http://test", webhook_sources=github_sources())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        thread = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        watching = await client.post("/runs/wait", json={"thread_id": thread, "agent_id": "watcher",
                                                         "input": say("Watch o/r for merges.")}, headers=LEO)
        assert watching.json()["run"]["status"] == "success", watching.text
        [sub] = await server.events.subscriptions("default", "watcher")
        assert sub["thread_id"] == thread and sub["match"] == {"repo": "o/r"}

        await hook(client, merged_pr(), delivery="d-7")
        [merge] = [e for e in server.events.bus.events if e["source"] == "github"]
        [woken] = await server.events.deliver(server, merge)
        await settled(server)
    assert woken.thread_id == thread and woken.status == "success"
    [report] = [e for e in server.events.bus.events if e["source"] == "agent"]
    assert report["kind"] == "watcher.pull_request_report" and report["tenant"] == "default"
    assert report["data"]["state"] == "merged" and report["data"]["number"] == 7
    assert report["origin"] == {"agent_id": "watcher", "thread_id": thread, "run_id": woken.run_id, "hops": 1,
                                "in_reply_to": "d-7"}
    traced = await store.asearch(("aps", "traces"), limit=10)
    assert len(traced) == 2 and json.loads(traced[0].value["content"])["input"]["messages"][0]["role"] == "user"
    assert json.dumps(report)  # what JetStream carries is plain JSON
