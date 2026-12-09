"""A2A 1.0 over the registry (a2a-sdk): another agent can talk to the harness's agents.

The server publishes one agent card at `/.well-known/agent-card.json` and serves JSON-RPC at `/a2a`. The card's
skills are the registry's agents, made each time the card is asked for, so an agent a source adds is on it: an
agent's own skills (`AgentSpec.skills`) as `<agent_id>.<skill id>`, or the agent itself as one skill. Each is
tagged `tenant:<id>` for each tenant its agent serves (`metadata.tenants`), so a caller knows the tenant to name
(`X-Tenant`, `identity.py`) to reach an agent outside its own. A message runs on the agent named by its metadata
`agent_id`, or on the default agent, after the same `agent.run` check as Agent Protocol, in the tenant the request
names. An A2A context is a thread: its `contextId` is the thread id, so a conversation's later messages continue
the same thread. The agent's last message becomes the task's artifact. A run that stops for input leaves the task
waiting for input; a failed or refused run fails it.

A run waiting for input says what it asks in a data part, `{"interrupts": [{"id", "value"}]}` (LangChain's
human-in-the-loop interrupt: `action_requests`, `review_configs`). The caller answers with a message whose data
part holds `decisions` (`{"decisions": [{"type": "approve"}]}`) or any other answer as `resume`. That resumes
the thread where it stopped, after the same `ask.answer` check as Agent Protocol; a refused answer fails the
task.
"""

from a2a.helpers import (
    get_data_parts,
    get_message_text,
    new_data_part,
    new_task_from_user_message,
    new_text_part,
)
from a2a.server.agent_execution import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import (
    InMemoryPushNotificationConfigStore,
    InMemoryTaskStore,
    TaskUpdater,
)
from a2a.types import AgentCapabilities, AgentCard, AgentInterface, AgentSkill
from google.protobuf.json_format import MessageToDict

from .registry import Problem, interrupt_view
from .wakes import LocalPushSender

RPC_PATH = "/a2a"


def last_reply(values):
    """The text of the agent's last message in a state, or the state as text."""
    for message in reversed((values or {}).get("messages", [])):
        role = message.get("role") or message.get("type")
        if role in ("ai", "assistant"):
            content = message.get("content")
            if isinstance(content, list):
                return "".join(
                    block.get("text", "")
                    for block in content
                    if isinstance(block, dict)
                )
            return str(content)
    return str(values)


def resume_in(message):
    """The answer a message carries for an interrupted thread: a data part with `decisions` (LangChain's
    human-in-the-loop resume) or `resume`. None when it has neither, and the message is new input."""
    for data in get_data_parts(message.parts):
        if isinstance(data, dict) and "decisions" in data:
            return {"decisions": data["decisions"]}
        if isinstance(data, dict) and "resume" in data:
            return data["resume"]
    return None


def run_metadata(metadata):
    """The run's metadata a message asks for (its metadata's `run_metadata`: names to text, numbers or true/false),
    so the run, and the event its end publishes (`runs.<status>`), say what started it; anything else is dropped."""
    given = metadata.get("run_metadata")
    if not isinstance(given, dict):
        return {}
    return {str(k)[:64]: v for k, v in list(given.items())[:16]
            if isinstance(v, (int, float, bool)) or (isinstance(v, str) and len(v) <= 256)}


def headers_of(context):
    """The A2A request's HTTP headers, from which the registry tells who is calling."""
    return (context.call_context.state if context.call_context else {}).get(
        "headers", {}
    )


class RegistryExecutor(AgentExecutor):
    def __init__(self, registry, default_agent):
        self.registry, self.default_agent = registry, default_agent

    async def execute(self, context, event_queue):
        task = context.current_task or new_task_from_user_message(context.message)
        if not context.current_task:
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task.id, task.context_id)
        await updater.start_work()
        metadata = (
            MessageToDict(context.message.metadata)
            if context.message.HasField("metadata")
            else {}
        )
        thread_id = task.context_id
        try:
            subject = self.registry.identities.resolve(headers_of(context))
            thread = await self.registry.threads.create(
                thread_id, {"a2a": True}, "do_nothing", caller=subject
            )
        except Problem as p:
            await updater.failed(updater.new_agent_message([new_text_part(p.message)]))
            return
        agent_id = (
            metadata.get("agent_id")
            or thread.agent_id
            or self.default_agent
            or await self.registry.agents.default()
        )
        resume = resume_in(context.message)
        # A lead that wants the answer pushed names its thread in the push config (`wakes.py`): the member's runs say
        # so (`a2a_parent_thread`), which keeps the lead's turn while they are out and wakes it after a restart.
        push = (context.configuration.task_push_notification_config if context.configuration is not None
                and context.configuration.HasField("task_push_notification_config") else None)
        parent = self.registry.wakes.thread_of(push.url) if push is not None else None
        if parent and not self.registry.wakes.signed(parent, push.token):
            parent = None  # a push for a thread whose token it doesn't have wakes nothing, and keeps no turn
        body = {"thread_id": thread_id, "agent_id": agent_id, "metadata": run_metadata(metadata)}
        # A follow-up to a context whose run still works (a lead's `update_async_task(interrupt=true)`) says how it
        # meets that run: `interrupt` it, or `enqueue` behind it; anything else is refused as the thread is busy.
        if metadata.get("multitask_strategy") in ("interrupt", "enqueue"):
            body["multitask_strategy"] = metadata["multitask_strategy"]
        own = {"a2a_task_id": task.id, **({"a2a_parent_thread": parent} if parent else {})}
        if resume is not None:
            body["command"] = {"resume": resume}
        else:
            text = get_message_text(context.message)
            body["input"] = {"messages": [{"role": "user", "content": text}]}
        try:
            run = await self.registry.runs.start(body, subject, own=own)
        except Problem as p:
            await updater.failed(updater.new_agent_message([new_text_part(p.message)]))
            return
        self.registry.wakes.live.add(run.run_id)  # this call finishes the task; its pushes are the SDK's
        try:
            done = await self.registry.runs.wait(run.run_id)
        finally:
            self.registry.wakes.live.discard(run.run_id)
        status = done["run"]["status"]
        if status in ("error", "timeout"):  # timeout: its event expired before its turn (registry.expired)
            failure = self.registry.runs.get(run.run_id).error or "the run failed"
            await updater.failed(updater.new_agent_message([new_text_part(failure)]))
        elif status == "interrupted" and not await self.registry.threads.interrupts(thread):
            await updater.cancel()  # cut off by a newer message on the context, not stopped for a person
        elif status == "interrupted":
            pending = await self.registry.threads.interrupts(thread)
            asked = {"interrupts": [interrupt_view(i) for i in pending]}
            reply = last_reply(done["values"])
            parts = [new_text_part(reply)] if reply else []
            await updater.requires_input(
                updater.new_agent_message([*parts, new_data_part(asked)])
            )
        else:
            await updater.add_artifact(
                [new_text_part(last_reply(done["values"]))], name="answer"
            )
            await updater.complete()

    async def cancel(self, context, event_queue):
        subject = self.registry.identities.resolve(headers_of(context))
        for run in self.registry.runs.search(
            {"thread_id": context.context_id, "status": "pending", "limit": 100},
            subject,
        ):
            await self.registry.runs.cancel(run.run_id, wait=True)
        updater = TaskUpdater(event_queue, context.task_id, context.context_id)
        await updater.cancel()


def agent_card(
    agents,
    public_url,
    *,
    name="agent-harness",
    description="The agent harness's agents",
    version="0.1.0",
):
    return AgentCard(
        name=name,
        description=description,
        version=version,
        supported_interfaces=[
            AgentInterface(
                url=public_url.rstrip("/") + RPC_PATH,
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            )
        ],
        capabilities=AgentCapabilities(streaming=True, push_notifications=True),
        default_input_modes=["text/plain", "application/json"],
        default_output_modes=["text/plain", "application/json"],
        skills=[skill for spec in agents for skill in skills_of(spec)],
    )


def tenants_of(spec):
    """The tenants the agent serves, as its metadata names them (`tenants`); none when it doesn't say."""
    tenants = spec.metadata.get("tenants")
    if not isinstance(tenants, (list, tuple)):
        return []
    return [t for t in dict.fromkeys(tenants) if isinstance(t, str) and t]


def skills_of(spec):
    """The agent's skills on the card: its own, each under `<agent_id>.<skill id>`, or the agent as one skill;
    each tagged with the tenants the agent serves (`tenant:<id>`)."""
    served = [f"tenant:{t}" for t in tenants_of(spec)]
    if not spec.skills:
        return [
            AgentSkill(
                id=spec.agent_id,
                name=spec.name or spec.agent_id,
                description=spec.description or spec.agent_id,
                tags=["agent", *served],
            )
        ]
    return [
        AgentSkill(
            id=f"{spec.agent_id}.{skill['id']}",
            name=skill["name"],
            description=skill["description"],
            tags=["agent", spec.agent_id, *skill.get("tags", ()), *served],
            examples=list(skill.get("examples", ())),
        )
        for skill in spec.skills
    ]


def routes(registry, public_url, *, default_agent=None):
    card = agent_card(registry.agents.specs.values(), public_url)

    async def current(_card):
        return agent_card(await registry.agents.listed(), public_url)

    executor = RegistryExecutor(registry, default_agent)
    pushes = InMemoryPushNotificationConfigStore()  # a task's push configs: the leads its answer wakes (`wakes.py`)
    handler = DefaultRequestHandler(
        agent_executor=executor, task_store=InMemoryTaskStore(), agent_card=card,
        push_config_store=pushes, push_sender=LocalPushSender(registry.wakes, pushes),
        push_url_validator=registry.wakes.allowed,
    )
    return [
        *create_agent_card_routes(card, card_modifier=current),
        *create_jsonrpc_routes(handler, RPC_PATH),
    ]
