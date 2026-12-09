"""The registry: everything the server serves, behind one object.

`Registry` holds the agents, the tools they may be given, the policy, and the threads, runs and store the agents
work in. The routers (`routers/`, the generated stubs filled in) and `a2a_server.py` only call it. They never
touch LangGraph or Cedar themselves, so each route reads as what it does:

    registry.agents.get(agent_id)                 registry.threads.create(thread_id, metadata)
    registry.runs.start(body, subject)            registry.runs.wait(run_id)
    registry.policy.check(subject, action, resource)

An agent is a compiled LangGraph graph with an id. Every agent gets the registry's one checkpointer and store, so
a thread is a checkpointer thread and outlives the process when the checkpointer does (Postgres in production,
memory in tests). A thread belongs to the agent of its first run.

Agents can also come from an agent source (`AgentSource`, `APS_AGENT_SOURCE`) that keeps them in versions, like
agent-harness's registry: the server lists each by its id and builds a version when a run names it (`researcher`,
`researcher@latest`, `researcher@3`). A thread stays on the version it started on.

Every run streams (`graph.astream`) and keeps its events. Waiting for a run, following it live and replaying it
afterwards all read the same record.

**Who owns what.** Every call names its caller (`identity.Caller`): a tenant, and whom it acts for. A thread
belongs to the tenant and the person (`user_id`) it was made for, which the server stamps into its metadata
(`tenant_id`, `user_id`, and `agent_id` once an agent runs on it); a client can't set or change them. Every
thread and run lookup takes the caller, and another owner's thread or run is a 404, as if it didn't exist.

**What a run is told.** A run's config carries LangGraph's server keys: `assistant_id` (the agent without its
version, so a new version keeps what the agent learned), `graph_id` (the version), and `langgraph_auth_user` (the
caller), from which LangGraph builds `runtime.server_info`. `aps_run_token` is the run's token
(`identity.RunToken`): the run's agent calls the server back with it, and acts for the same person.

**What survives a restart.** Thread and run records are written through to the store, under
`("aps", "threads", tenant)` and `("aps", "runs", tenant)`; `load()` reads them back. A thread's state is the
checkpointer's. A run's events are kept in this process only. A run in flight when the server stops (`stop()`,
or the process killed) stays in flight in the store, and the next process runs it again as the same run
(`Runs.resume`): from the last checkpoint it wrote (each names it: `aps_run_id` in its metadata), or from its start when it wrote
none. So a restart (a new image rolling out) costs a run the step it was on, not the run; the step runs again.
A run that can't run any more (its agent is gone, the policy no longer lets its caller run it) is `error`.
Resuming assumes one server process per database, as the server's records do (each process keeps threads and runs
in memory): a second process would resume the runs the first is running. Several servers would need each run owned
by the process running it.

**Its traces.** A run's id is its trace's id in LangSmith (the root run's), so a run leads straight to its trace.
Every trace of the run carries `aps_run_id` in its metadata; a run a restart stopped goes on in a trace of its own,
marked `aps_resumed`, so `aps_run_id` finds every part of it. In Langfuse a run's trace id is its id hashed
(`langfuse_traces.trace_id_of`), so a run that ran again goes on in the same trace.

**What each run leaves.** Every model call a run makes is counted, by LangChain's usage callback, into its
`usage`: tokens by model, its summaries and routing calls among them. A second callback (`calls.py`) times each call.
When a run ends, its trace goes to the store too, under `("aps", "traces")`, for the harness's tuning loop
(`traces.py`): its metadata and tags (`traces.labels`, which its LangSmith trace carries too), its calls and their
cost at the owner's prices, the answers it resumed with and how long the person took, and what its policy checks
decided (`policy.Recorder`, which the run's `RunPolicy` carries); `traced=False` keeps none. Each decision the
policy's default didn't make is also kept in the decision log (`decisions.py`), and a person's decisions are posted
to LangSmith as feedback (`feedback.py`). Each run is traced to Langfuse too, with the same labels, by a callback
beside these (`langfuse_traces.py`). With a bus (`events.py`), its end is also an event, `runs.<status>`, and
each run's config carries `aps_events`, its handle on events.

A run that stops for a person (LangGraph's `interrupt`, as LangChain's human-in-the-loop middleware raises it)
leaves its thread interrupted. The thread shows what it asks (`interrupts`), the run's events end with an
`input.requested` for each interrupt, and a run with `command: {"resume": ...}` answers it, once the policy
allows `ask.answer` and the answer fits what it asks (`answered`, `decision_problems`): the thread continues where
it stopped.

A run is `pending` until its graph starts, `running` while it runs, then `success`, `error` or `interrupted`
(stopped for a person, or cancelled). A run with a gate (`RunRecord.gate`: a subscription's `concurrency`) stays
`pending` until fewer than its limit of runs with its key are running; they take turns in the order they came. A run
whose event expired (`expires`, events.py) before its turn came ends `timeout` without starting its graph. A thread runs one run at a time; a run started while another is in flight
follows its `multitask_strategy` (LangGraph Platform's): `reject` (409, the default here), `interrupt` (cancel
the runs in flight, then start once they have stopped), `rollback` (the same here: the checkpointer keeps what the
cancelled run wrote), or `enqueue` (start once they have ended).
"""

import asyncio
import copy
import dataclasses
import logging
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, Protocol

from . import calls as model_calls
from . import decisions, feedback, langfuse_traces, traces
from . import policy as P
from .policy import Policy, RunPolicy

log = logging.getLogger(__name__)

STREAM_MODES = ("values", "messages", "updates", "custom")
IN_FLIGHT = ("pending", "running")
STRATEGIES = ("reject", "interrupt", "rollback", "enqueue")
# What a run body may give the graph's `astream` as it is: its runtime context, where to pause, and how durably to
# checkpoint. A `checkpoint` (or `checkpoint_id`) goes in the config, so the run starts from that checkpoint.
RUN_OPTIONS = ("context", "interrupt_before", "interrupt_after", "durability")
# LangGraph's interrupt ids (an xxh3-128 hex digest): a resume keyed by them answers each interrupt it names.
INTERRUPT_ID = re.compile(r"[0-9a-f]{32}")
DECISIONS = ("approve", "edit", "reject", "respond")
ROLES = {
    "human": "user",
    "ai": "assistant",
    "system": "system",
    "tool": "tool",
    "function": "tool",
}


class Problem(Exception):
    """A request the registry refuses: an HTTP status, a short code and the words."""

    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def now():
    return datetime.now(UTC).isoformat()


def expired(run, at=None):
    """Why `run` doesn't start: the event that started it expired (its `expires`, events.py) before its turn came;
    None while it hasn't, or when its event carries no expiry."""
    when = (run.event or {}).get("expires")
    if not when or (at or datetime.now(UTC)) < datetime.fromisoformat(when):
        return None
    return f"its event expired at {when} before its turn came; it ran nothing"


def plain(value):
    """`value` as JSON can carry it: LangChain messages and other models by their dumps, the rest as text."""
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [plain(v) for v in value]
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if hasattr(value, "model_dump"):
        return plain(value.model_dump())
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return plain(dataclasses.asdict(value))
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def as_messages(values):
    """The protocol's Message list from a state's `messages`: role, content, id."""
    out = []
    for m in (values or {}).get("messages", []) if isinstance(values, dict) else []:
        m = plain(m)
        if isinstance(m, dict) and "content" in m:
            role = m.get("role") or ROLES.get(
                m.get("type"), m.get("type") or "assistant"
            )
            out.append(
                {
                    "role": role,
                    "content": m["content"],
                    **({"id": m["id"]} if m.get("id") else {}),
                }
            )
    return out


def interrupt_view(interrupt):
    """An interrupt as LangGraph Platform shows it: its id (what a resume names) and its value (what it asks)."""
    return {"id": interrupt.id, "value": plain(interrupt.value)}


def answered(thread_id, pending, resume):
    """The interrupts a resume answers, with each one's answer, as LangGraph reads a resume: a mapping keyed by
    interrupt ids answers the ones it names, and any other value the one interrupt waiting."""
    if isinstance(resume, dict) and all(
        isinstance(k, str) and INTERRUPT_ID.fullmatch(k) for k in resume
    ):
        unknown = sorted(set(resume) - {i.id for i in pending})
        if unknown:
            raise Problem(
                409,
                "no_such_interrupt",
                f"thread {thread_id} is not waiting on {', '.join(unknown)}",
            )
        return [(i, resume[i.id]) for i in pending if i.id in resume]
    waiting = sorted({i.id for i in pending})
    if len(waiting) > 1:
        raise Problem(
            422,
            "interrupt_id_required",
            f"thread {thread_id} waits on {len(waiting)} interrupts: answer each by its id "
            f"({', '.join(waiting)})",
        )
    return [(i, resume) for i in pending]


def asks_decisions(value):
    """Whether an interrupt asks for LangChain's human-in-the-loop decisions (`action_requests`, `review_configs`)."""
    return (
        isinstance(value, dict)
        and isinstance(value.get("action_requests"), list)
        and isinstance(value.get("review_configs"), list)
    )


def decision_problems(request, answer):
    """What keeps `answer` from answering LangChain's human-in-the-loop `request`, as its middleware would find
    once the run resumed: one decision per action request, each a type that action allows, with what the type
    takes (`edit`: `edited_action` with the tool's `name` and `args`; `respond`: a `message`; `reject`: an
    optional `message`). Empty when it answers it."""
    actions = request["action_requests"]
    if not isinstance(answer, dict) or not isinstance(answer.get("decisions"), list):
        return ['the answer is {"decisions": [...]}, one decision per action request']
    decisions = answer["decisions"]
    if len(decisions) != len(actions):
        return [
            f"one decision per action request: {len(actions)} asked, {len(decisions)} answered"
        ]
    problems = []
    for i, (action, decision) in enumerate(zip(actions, decisions, strict=True)):
        name = action.get("name") if isinstance(action, dict) else None
        where = f"decision {i + 1} ({name})"
        allowed = allowed_decisions(request["review_configs"], i, name)
        kind = decision.get("type") if isinstance(decision, dict) else None
        if kind not in allowed:
            problems.append(
                f"{where}: the type is one of {', '.join(map(str, allowed))}"
            )
        elif kind == "edit":
            edited = decision.get("edited_action")
            if not (
                isinstance(edited, dict)
                and isinstance(edited.get("name"), str)
                and edited["name"]
                and isinstance(edited.get("args"), dict)
            ):
                problems.append(
                    f"{where}: an edit has edited_action, with the tool's name and its args"
                )
        elif kind == "respond" and not isinstance(decision.get("message"), str):
            problems.append(
                f"{where}: a response has a message, which becomes the tool's result"
            )
        elif kind == "reject" and not isinstance(decision.get("message"), str | None):
            problems.append(f"{where}: a rejection's message is text")
    return problems


def allowed_decisions(configs, i, name):
    """The decisions action request `i` takes: its review config's (the one at its index, or else the first for
    its tool), or LangChain's four when none names it."""
    config = configs[i] if i < len(configs) else None
    if not (isinstance(config, dict) and config.get("action_name") == name):
        config = next(
            (
                c
                for c in configs
                if isinstance(c, dict) and c.get("action_name") == name
            ),
            None,
        )
    allowed = config.get("allowed_decisions") if config is not None else None
    return list(allowed) if isinstance(allowed, list) else list(DECISIONS)


def input_requested(interrupt):
    """An interrupt as the streaming protocol's `input.requested` event (`streaming/protocol.cddl`): the root's
    namespace, since a resume always goes to the root graph."""
    return {
        "namespace": [],
        "timestamp": int(time.time() * 1000),
        "data": {"interruptId": interrupt.id, "payload": plain(interrupt.value)},
    }


def as_command(command):
    """LangGraph's Command from a run's `command`: `resume`, `update`, and `goto` with Sends as `{node, input}`."""
    from langgraph.types import Command, Send

    def target(goto):
        return Send(goto["node"], goto.get("input")) if isinstance(goto, dict) else goto

    goto = command.get("goto", ())
    return Command(
        resume=command.get("resume"),
        update=command.get("update"),
        goto=[target(g) for g in goto] if isinstance(goto, list) else target(goto),
    )


@dataclass(frozen=True)
class AgentSpec:
    agent_id: str
    graph: Any  # a compiled LangGraph graph (Pregel); None for an agent a source lists and builds when it runs
    name: str | None = None
    description: str = ""
    metadata: dict = field(default_factory=dict)
    messages: bool = True  # its state has a `messages` key
    skills: tuple = ()  # its A2A skills: mappings with id, name, description, and optionally tags and examples

    @classmethod
    def of(cls, entry, graph=None):
        """A spec from an agent source's entry (`AgentSource`)."""
        return cls(
            entry["agent_id"],
            graph if graph is not None else entry.get("graph"),
            name=entry.get("name"),
            description=entry.get("description", ""),
            metadata=dict(entry.get("metadata") or {}),
            messages=entry.get("messages", True),
            skills=tuple(entry.get("skills") or ()),
        )


class AgentSource(Protocol):
    """Agents kept somewhere else, in versions, that the server lists and builds when a run names one
    (`APS_AGENT_SOURCE`). An entry is a mapping with `agent_id`, `name`, `description`, `metadata` and `skills`;
    `spec` adds the `graph`."""

    def listed(self) -> list[dict]:
        """The agents to list: the current version of each, without its graph."""

    def pin(self, ref: str) -> str | None:
        """The exact version `ref` names now (`researcher` -> `researcher@3`), or None when there is none. A
        pinned version never changes, so the server builds it once."""

    def spec(self, pinned: str) -> dict:
        """The pinned version's entry, with its compiled `graph`, under its pinned `agent_id`."""


@dataclass(frozen=True)
class ToolSpec:
    """A tool agents may be given, as the policy sees it: its effect (read, edit, test, mutate, outward) and the
    hosts it reaches."""

    name: str
    description: str = ""
    effect: str = "read"
    egress: tuple = ()


OWNER_KEYS = ("tenant_id", "user_id", "agent_id")  # thread metadata only the server writes
THREADS, RUNS = ("aps", "threads"), ("aps", "runs")  # where records are kept in the store, by tenant


@dataclass
class ThreadRecord:
    thread_id: str
    created_at: str
    updated_at: str
    metadata: dict
    status: str = "idle"
    agent_id: str | None = None
    tenant_id: str = "public"
    user_id: str = "anonymous"  # whom the thread's caller acted for

    def owned_by(self, caller):
        """Whether `caller` may see the thread: in its tenant, acting for its person, or anyone in its tenant once
        the thread is shared (`metadata.visibility` is `tenant`). No caller is the server."""
        return caller is None or (
            self.tenant_id == caller.tenant_id
            and (
                self.user_id == caller.acting_for
                or self.metadata.get("visibility") == "tenant"
            )
        )

    def stamp(self):
        """The owner keys in the thread's metadata, as the server has them."""
        self.metadata.update({"tenant_id": self.tenant_id, "user_id": self.user_id})
        if self.agent_id:
            self.metadata["agent_id"] = self.agent_id.partition("@")[0]

    def stored(self):
        return dataclasses.asdict(self)


def no_effort(body):
    """A run has no reasoning effort: each model runs as its model card says (agent-harness). A body that still asks
    for one, in `config.configurable.effort` or `context.effort`, is a 400 that says what to drop."""
    configurable = (body.get("config") or {}).get("configurable") or {}
    context = body.get("context")
    if "effort" in configurable or (isinstance(context, dict) and "effort" in context):
        raise Problem(400, "bad_effort", "runs no longer take an effort: each model runs as its model card says; "
                                         "drop `effort` from the run's config and context")


@dataclass
class RunRecord:
    run_id: str
    thread_id: str
    agent_id: str
    created_at: str
    updated_at: str
    metadata: dict
    stream_mode: list
    status: str = "pending"
    error: str | None = None
    temporary: bool = False  # a run without a thread: its thread goes when it ends
    subject: Any = None  # who started it (`identity.Caller`)
    multitask_strategy: str = "reject"
    kwargs: dict = field(default_factory=dict)  # its input or command, config, and the checkpoint it started from
    usage: dict = field(default_factory=dict)  # its tokens by model, as LangChain's usage callback adds them up
    options: dict = field(default_factory=dict)  # `astream`'s own (`RUN_OPTIONS`, `context`), for a resume
    event: dict | None = None  # the event that started it (`events.Events.deliver`): its config's `aps_event`
    gate: dict | None = None  # `{"key", "limit"}`: it runs once fewer than `limit` runs with its key are running
    queued_in: Any = None  # the queue it waits in to start (`queue.Dispatcher`), while it waits
    asked_at: str | None = None  # when it stopped for a person (its interrupts were raised)
    recorder: Any = field(default_factory=P.Recorder)  # what its policy checks decided (`policy.Recorder`), in this process
    events: list = field(default_factory=list)
    task: asyncio.Task | None = None
    changed: asyncio.Condition = field(default_factory=asyncio.Condition)

    KEPT = (
        "run_id",
        "thread_id",
        "agent_id",
        "created_at",
        "updated_at",
        "metadata",
        "stream_mode",
        "status",
        "error",
        "temporary",
        "multitask_strategy",
        "kwargs",
        "usage",
        "options",
        "event",
        "gate",
        "asked_at",
    )

    def owned_by(self, caller):
        return caller is None or (
            self.subject is not None
            and self.subject.tenant_id == caller.tenant_id
            and self.subject.acting_for == caller.acting_for
        )

    def stored(self):
        """The record as the store keeps it: without its events and task, which live in this process."""
        return {
            **{k: plain(getattr(self, k)) for k in self.KEPT},
            "subject": self.subject.as_dict() if self.subject is not None else None,
        }

    @classmethod
    def restored(cls, value):
        from .identity import Caller

        subject = value.get("subject")
        return cls(
            **{k: value[k] for k in cls.KEPT if k in value},
            subject=Caller.from_dict(subject) if subject else None,
        )

    @property
    def spec_status(self):
        """The status as Agent Protocol's `RunStatus` has it: no `running`, so a started run is still `pending`."""
        return "pending" if self.status == "running" else self.status

    def view(self):
        return {
            "run_id": self.run_id,
            "thread_id": self.thread_id,
            "agent_id": self.agent_id,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "status": self.spec_status,
            "metadata": self.metadata,
            "stream_mode": self.stream_mode[0]
            if len(self.stream_mode) == 1
            else self.stream_mode,
            **self.queue_view(),
        }

    def queue_view(self):
        """`{"queue": {lane, model, position, since}}` while the run waits its turn to start, else nothing."""
        waiting = self.queued_in.view(self.run_id) if self.queued_in is not None else None
        return {"queue": waiting} if waiting else {}

    def langgraph_view(self):
        """The run as LangGraph Platform shows it (the SDK's `Run`): its own statuses, `running` among them, and
        the assistant it was asked for. `error` says why a run failed, which Deep Agents reports when it is set."""
        return {
            "run_id": self.run_id,
            "thread_id": self.thread_id,
            "assistant_id": self.metadata.get("assistant_id", self.agent_id),
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "status": self.status,
            "metadata": self.metadata,
            "kwargs": {**self.kwargs, "stream_mode": self.stream_mode},
            "multitask_strategy": self.multitask_strategy,
            **({"error": self.error} if self.error else {}),
            **self.queue_view(),
        }


def first_model_call(event):
    """A LangChain callback handler that sets `event` when the run's first model call starts: until then the run
    holds a room in its model's queue (`queue.Dispatcher`), since the model's server doesn't count it yet. A sync
    model call may start in a worker thread, so it sets the event through the run's loop."""
    from langchain_core.callbacks import BaseCallbackHandler

    loop = asyncio.get_running_loop()

    class FirstModelCall(BaseCallbackHandler):
        run_inline = True

        def _reached(self):
            if not event.is_set():
                loop.call_soon_threadsafe(event.set)

        def on_chat_model_start(self, serialized, messages, **kwargs):
            self._reached()

        def on_llm_start(self, serialized, prompts, **kwargs):
            self._reached()

    return FirstModelCall()


def _stopped_at(run, snapshot):
    """Whether the thread's latest checkpoint (`snapshot`) is where `run` stopped, so it runs on from there: a
    checkpoint it wrote, which names it (`aps_run_id`); or, from a server before checkpoints named their run, one
    written since it started running (a thread runs one run at a time; such a server last saved a running run
    as it started, so `updated_at` is when). Otherwise it never got to write one."""
    stamped = (snapshot.metadata or {}).get("aps_run_id")
    if stamped is not None:
        return stamped == run.run_id
    return (run.status == "running" and bool(snapshot.created_at)
            and datetime.fromisoformat(snapshot.created_at) >= datetime.fromisoformat(run.updated_at))


def page(items, body):
    offset, limit = int(body.get("offset", 0)), int(body.get("limit", 10))
    return items[offset : offset + limit]


class Agents:
    """The agents served: the registry's own (`specs`), and the ones an agent source keeps (`AgentSource`).

    A source's agent is listed by its id (its current version) and built when a run names it: `researcher` and
    `researcher@latest` name the current version, `researcher@3` that version. Each pinned version is built once
    and kept. A thread stays on the version it started on (`Runs._agent_for`). The source is asked in a worker
    thread: its store may be an async one (`AsyncPostgresStore`), whose sync calls work from other threads, and
    building a graph keeps the event loop free."""

    def __init__(self, specs, checkpointer, store, source=None):
        self.checkpointer, self.store, self.source = checkpointer, store, source
        self.specs = {spec.agent_id: self._bind(spec) for spec in specs}
        self.built = {}  # a source's pinned versions, built
        if not self.specs and source is None:
            raise ValueError("a registry serves at least one agent")

    def _bind(self, spec):
        graph = spec.graph.copy(
            update={"checkpointer": self.checkpointer, "store": self.store}
        )
        return dataclasses.replace(spec, graph=graph)

    async def listed(self):
        """Every agent, as it is listed: the registry's own, then the source's current versions."""
        listed = list(self.specs.values())
        if self.source is not None:
            entries = await asyncio.to_thread(self.source.listed)
            listed += [
                AgentSpec.of(e) for e in entries if e["agent_id"] not in self.specs
            ]
        return listed

    async def default(self):
        """The first agent listed (A2A's, for a message that names none)."""
        listed = await self.listed()
        return listed[0].agent_id if listed else None

    async def get(self, agent_id):
        """The agent `agent_id` names, with its graph: one of the registry's own, a source's version (built
        once), or, for `agent@version`, the registry's own agent before the `@` (it has the one version)."""
        if agent_id in self.specs:
            return self.specs[agent_id]
        if agent_id in self.built:
            return self.built[agent_id]
        if self.source is not None:
            pinned = await asyncio.to_thread(self.source.pin, agent_id)
            if pinned is not None:
                if pinned not in self.built:
                    entry = await asyncio.to_thread(self.source.spec, pinned)
                    self.built[pinned] = self._bind(AgentSpec.of(entry))
                return self.built[pinned]
        own = agent_id.partition("@")[0]
        if own in self.specs:
            return self.specs[own]
        raise Problem(404, "agent_not_found", f"no agent {agent_id!r}")

    @staticmethod
    def follows(ref, pinned):
        """Whether `ref` names no version of its own (`researcher`, `researcher@latest`) and so follows the
        version a thread is pinned to (`researcher@2`)."""
        name, _, version = ref.partition("@")
        return version in ("", "latest") and name == pinned.partition("@")[0]

    async def search(self, body):
        found = [
            a
            for a in await self.listed()
            if (
                not body.get("name")
                or body["name"].lower() in (a.name or a.agent_id).lower()
            )
            and all(
                a.metadata.get(k) == v for k, v in (body.get("metadata") or {}).items()
            )
        ]
        return page(found, body)

    @staticmethod
    def view(spec):
        return {
            "agent_id": spec.agent_id,
            "name": spec.name or spec.agent_id,
            "description": spec.description,
            "metadata": spec.metadata,
            "capabilities": {"ap.io.messages": spec.messages, "ap.io.streaming": True},
        }

    async def schemas(self, agent_id):
        graph = (await self.get(agent_id)).graph

        def schema(get):
            try:
                return plain(get()) or {}
            except Exception:  # noqa: BLE001 - a graph without that schema
                return {}

        return {
            "agent_id": agent_id,
            "input_schema": schema(graph.get_input_jsonschema),
            "output_schema": schema(graph.get_output_jsonschema),
            "state_schema": schema(graph.get_output_jsonschema),
            "config_schema": schema(graph.get_context_jsonschema),
        }

    @staticmethod
    def entity(spec):
        """The agent as the policy sees it."""
        return P.agent(
            spec.agent_id,
            name=spec.name or spec.agent_id,
            **{
                k: v
                for k, v in spec.metadata.items()
                if isinstance(v, str | int | bool)
            },
        )


class Threads:
    """The threads, each owned by a tenant and a person (`ThreadRecord.owned_by`). Records are kept here and
    written through to the store (`save`), so `load` finds them after a restart."""

    def __init__(self, agents, checkpointer, store):
        self.agents, self.checkpointer, self.store = agents, checkpointer, store
        self.records = {}

    def get(self, thread_id, caller=None):
        """The thread, if `caller` owns it (no caller: the server's own lookup). Another owner's is a 404."""
        record = self.records.get(thread_id)
        if record is None or not record.owned_by(caller):
            raise Problem(404, "thread_not_found", f"no thread {thread_id}")
        return record

    async def save(self, record):
        await self.store.aput((*THREADS, record.tenant_id), record.thread_id, record.stored())

    async def create(self, thread_id=None, metadata=None, if_exists="raise", caller=None):
        """A thread for `caller`: its tenant and the person it acts for own it. Metadata can't set the owner keys."""
        thread_id = str(thread_id or uuid.uuid4())
        if thread_id in self.records:
            if if_exists == "do_nothing" and self.records[thread_id].owned_by(caller):
                return self.records[thread_id]
            raise Problem(409, "thread_exists", f"thread {thread_id} exists")
        at = now()
        sent = {k: v for k, v in (metadata or {}).items() if k not in OWNER_KEYS}
        record = ThreadRecord(thread_id, at, at, sent)
        if caller is not None:
            record.tenant_id, record.user_id = caller.tenant_id, caller.acting_for
        record.stamp()
        self.records[thread_id] = record
        await self.save(record)
        return record

    async def _graph(self, record):
        return (await self.agents.get(record.agent_id)).graph

    async def state(self, record):
        if record.agent_id is None:
            return None
        return await (await self._graph(record)).aget_state(
            {"configurable": {"thread_id": record.thread_id}}
        )

    async def values(self, record):
        snapshot = await self.state(record)
        return plain(snapshot.values) if snapshot is not None else {}

    async def interrupts(self, record):
        """What the thread waits on: its latest checkpoint's interrupts, until a resume answers them."""
        snapshot = await self.state(record)
        return list(snapshot.interrupts) if snapshot is not None else []

    async def view(self, record):
        snapshot = await self.state(record)
        values = plain(snapshot.values) if snapshot is not None else {}
        return {
            "thread_id": record.thread_id,
            "created_at": record.created_at,
            "updated_at": record.updated_at,
            "metadata": record.metadata,
            "status": record.status,
            "values": values,
            "messages": as_messages(values),
            "interrupts": {
                task.id: [interrupt_view(i) for i in task.interrupts]
                for task in (snapshot.tasks if snapshot is not None else ())
                if task.interrupts
            },
        }

    @staticmethod
    def state_view(snapshot):
        values = plain(snapshot.values)
        return {
            "checkpoint": {
                "checkpoint_id": snapshot.config.get("configurable", {}).get(
                    "checkpoint_id", ""
                )
            },
            "values": values,
            "messages": as_messages(values),
            "metadata": plain(snapshot.metadata or {}),
            "tasks": [
                {
                    "id": task.id,
                    "name": task.name,
                    "interrupts": [interrupt_view(i) for i in task.interrupts],
                }
                for task in snapshot.tasks
            ],
            "interrupts": [interrupt_view(i) for i in snapshot.interrupts],
        }

    async def patch(self, thread_id, body, caller=None):
        record = self.get(thread_id, caller)
        record.metadata.update(
            {k: v for k, v in (body.get("metadata") or {}).items() if k not in OWNER_KEYS}
        )
        update = {
            **(body.get("values") or {}),
            **({"messages": body["messages"]} if body.get("messages") else {}),
        }
        if update:
            if record.agent_id is None:
                raise Problem(
                    409,
                    "thread_has_no_agent",
                    "a thread's values change once an agent has run on it",
                )
            await (await self._graph(record)).aupdate_state(
                {"configurable": {"thread_id": thread_id}}, update
            )
        record.updated_at = now()
        await self.save(record)
        return record

    async def delete(self, thread_id, caller=None):
        record = self.get(thread_id, caller)
        await self.checkpointer.adelete_thread(thread_id)
        await self.store.adelete((*THREADS, record.tenant_id), thread_id)
        del self.records[thread_id]

    async def copy(self, thread_id, caller=None):
        """A new thread with the thread's state, the caller's (someone else's shared thread copies to its own);
        without a caller, its owner's."""
        record = self.get(thread_id, caller)
        owner = caller or SimpleNamespace(
            tenant_id=record.tenant_id, acting_for=record.user_id
        )
        copy = await self.create(metadata=dict(record.metadata), caller=owner)
        copy.agent_id = record.agent_id
        copy.stamp()
        snapshot = await self.state(record)
        if snapshot is not None and snapshot.values:
            await (await self._graph(record)).aupdate_state(
                {"configurable": {"thread_id": copy.thread_id}}, snapshot.values
            )
        await self.save(copy)
        return copy

    async def history(self, thread_id, limit=10, before=None, caller=None):
        record = self.get(thread_id, caller)
        if record.agent_id is None:
            return []
        config = {"configurable": {"thread_id": thread_id}}
        before = (
            {"configurable": {"thread_id": thread_id, "checkpoint_id": before}}
            if before
            else None
        )
        return [
            self.state_view(s)
            async for s in (await self._graph(record)).aget_state_history(
                config, limit=limit, before=before
            )
        ]

    def search(self, body, caller=None):
        """The caller's threads whose metadata has every key `body["metadata"]` names, newest first."""
        found = [
            t
            for t in sorted(
                self.records.values(), key=lambda t: t.updated_at, reverse=True
            )
            if t.owned_by(caller)
            and all(
                t.metadata.get(k) == v for k, v in (body.get("metadata") or {}).items()
            )
            and (not body.get("status") or t.status == body["status"])
        ]
        return page(found, body)


class Runs:
    # How long an ended run keeps its events for a stream that joins late; then they go, but for its error (`outcome`).
    # The values a run ends with are its thread's (the checkpointer's), never these: kept for every run the process
    # ever ran, they were the server's memory growing until the pod's limit killed it (2026-10-15, ~2,200 runs a day).
    EVENTS_KEPT_SECONDS = 300.0

    def __init__(self, agents, threads, policy, tools, identities, store, traced=True, event_bus=None, dispatcher=None,
                 prices=None, decision_log=None):
        self.agents, self.threads, self.policy, self.tools = agents, threads, policy, tools
        self.dispatcher = dispatcher  # the run queue (`queue.Dispatcher`): a run waits its turn there to start
        self.identities, self.store, self.records = identities, store, {}
        self.traced = traced  # keep each run's trace (`traces.py`)
        self.prices = prices or {}  # the owner's model prices (`calls.prices`), for its trace's cost
        self.decision_log = decision_log  # keeps the decisions the policy's default didn't make (`decisions.Log`)
        self.feedback = feedback.post  # posts a person's decisions to LangSmith (`feedback.py`); replaced in tests
        self.langfuse = langfuse_traces.RunTraces()  # traces each run to Langfuse too (`langfuse_traces.py`)
        self.background = set()  # tasks that outlive the run that started them: its feedback
        self.feedback_pool = None  # the threads that post it: their own, so LangSmith never holds up the server's others
        self.event_bus = event_bus  # publish each run's end, and give runs their handle (`events.Events`)
        self.stopping = False  # the server is stopping (`stop`): runs it cancels stay in flight, for the next process
        self.gates = {}  # a gate's key -> the semaphore its runs take turns on (`RunRecord.gate`)
        self.held = {}  # a thread whose members are out -> (its gated run's semaphore, since): its turn, kept
        self.wakes = None  # a member's A2A push wakes its lead (`wakes.Wakes`), set by the registry
        self.events_kept = self.EVENTS_KEPT_SECONDS

    def get(self, run_id, thread_id=None, caller=None):
        """The run, if `caller` owns it; with `thread_id`, only if it is that thread's (LangGraph's paths name
        both). Another owner's run is a 404."""
        run = self.records.get(run_id)
        if (
            run is None
            or thread_id not in (None, run.thread_id)
            or not self.visible(run, caller)
        ):
            where = f" on thread {thread_id}" if thread_id else ""
            raise Problem(404, "run_not_found", f"no run {run_id}{where}")
        return run

    def visible(self, run, caller):
        """Whether `caller` may see the run: whoever may see its thread, or, once its thread is gone, whoever
        acts for the person it acted for."""
        thread = self.threads.records.get(run.thread_id)
        return thread.owned_by(caller) if thread is not None else run.owned_by(caller)

    async def save(self, run):
        tenant = run.subject.tenant_id if run.subject is not None else "public"
        await self.store.aput((*RUNS, tenant), run.run_id, run.stored())

    def in_flight(self, thread_id):
        return [
            r
            for r in self.records.values()
            if r.thread_id == thread_id and r.status in IN_FLIGHT
        ]

    # ---- a gated run's turn, kept for its thread while its members are out (`wakes.py`) ----

    HOLD_SECONDS = 4 * 3600  # a turn kept longer than this goes back (a member that never ends, a push lost)

    def members_out(self, thread_id):
        """The member runs a lead on `thread_id` started over A2A that haven't ended (`a2a_parent_thread`)."""
        return [r for r in self.records.values()
                if r.metadata.get("a2a_parent_thread") == thread_id and r.status in IN_FLIGHT]

    def _pass_turn(self, run, gate):
        """A gated run ends: its turn goes to the next run, or stays with its thread while its members are out or
        runs wait on it (the wakes their answers queued during the turn), so a subscription's `concurrency` counts
        the lead's whole piece of work, not its first turn. Prod, 2026-10-16 02:14Z: CHI_ATL's members all answered
        during its lead's turn, their four wakes waited behind it, and the turn went to DAL_GB as it ended; every
        game after overlapped the one before and Super's first bytes timed out."""
        if self.members_out(run.thread_id) or [r for r in self.in_flight(run.thread_id) if r is not run]:
            self.held[run.thread_id] = (gate, time.monotonic())
        else:
            gate.release()

    def _settle(self, run):
        """A run ends: a turn its thread keeps goes back once the thread is idle and its members are all back, and
        any turn kept past `HOLD_SECONDS` goes back too."""
        for thread_id, (gate, since) in list(self.held.items()):
            idle = thread_id == run.thread_id and not [r for r in self.in_flight(thread_id) if r is not run]
            back = idle and not self.members_out(thread_id)
            if back or time.monotonic() - since > self.HOLD_SECONDS:
                if not back:
                    log.warning("thread %s: kept its turn %ss with members out; it goes back", thread_id,
                                self.HOLD_SECONDS)
                del self.held[thread_id]
                gate.release()

    async def hold_again(self):
        """After a restart: each thread whose members are still out takes its gated run's turn back before any
        waiting run can (`Registry.load`, ahead of `resume`)."""
        for thread_id in {r.metadata["a2a_parent_thread"] for r in self.records.values()
                          if r.metadata.get("a2a_parent_thread") and r.status in IN_FLIGHT}:
            gated = [r for r in self.records.values() if r.thread_id == thread_id and r.gate]
            if not gated or thread_id in self.held or any(r.status in IN_FLIGHT for r in gated):
                continue  # none, kept already, or its gated run resumes and takes the turn itself
            gate = self._gate(gated[-1])
            await gate.acquire()
            self.held[thread_id] = (gate, time.monotonic())

    def of_thread(self, thread_id, status=None, limit=10, offset=0, caller=None):
        """A thread's runs, newest first, by their own status (LangGraph's list of a thread's runs)."""
        self.threads.get(thread_id, caller)
        found = [
            r
            for r in reversed(self.records.values())
            if r.thread_id == thread_id and (not status or r.status == status)
        ]
        return page(found, {"limit": limit, "offset": offset})

    def _existing_thread(self, body, caller):
        """The run's thread if it exists (and `caller` owns it); None when the run makes one."""
        thread_id = body.get("thread_id")
        if not thread_id:
            return None
        if thread_id in self.threads.records:
            return self.threads.get(thread_id, caller)
        if body.get("if_not_exists", "reject") == "create":
            return None
        raise Problem(404, "thread_not_found", f"no thread {thread_id}")

    async def _agent_for(self, body, thread):
        agent_id = body.get("agent_id") or (thread.agent_id if thread else None)
        if agent_id is None:
            listed = await self.agents.listed()
            if len(listed) != 1:
                raise Problem(422, "agent_required", "name the agent: agent_id")
            agent_id = listed[0].agent_id
        if (
            thread is not None
            and thread.agent_id
            and Agents.follows(agent_id, thread.agent_id)
        ):
            agent_id = thread.agent_id  # the thread stays on the version it started on
        spec = await self.agents.get(agent_id)
        if thread is not None and thread.agent_id not in (None, spec.agent_id):
            raise Problem(
                409,
                "thread_belongs_to_another_agent",
                f"thread {thread.thread_id} is {thread.agent_id}'s, not {spec.agent_id}'s",
            )
        return spec

    def _require(self, subject, spec, recorder):
        decision = recorder.checked(self.policy, subject.entity, "agent.run", Agents.entity(spec))
        if decision.effect == "ask":
            raise Problem(
                403,
                "policy_ask",
                f"running {spec.agent_id} needs a person's approval "
                f"({', '.join(decision.rules)}), which starting a run can't ask for yet",
            )
        if decision.effect == "deny":
            raise Problem(
                403,
                "policy_deny",
                f"{subject.id} may not run {spec.agent_id} "
                f"({', '.join(decision.rules) or 'no rule allows it'})",
            )

    def _ask(self, thread, spec, pending):
        """The policy's view of what the thread's run asks: the tools its action requests name (LangChain's
        human-in-the-loop interrupt), their effects as the registry's tools say (`unknown` for a tool it doesn't
        list), and the person the run acts for (the caller of its latest interrupted run)."""
        tools = [
            str(request["name"])
            for i in pending
            if isinstance(i.value, dict)
            for request in i.value.get("action_requests") or ()
            if isinstance(request, dict) and request.get("name")
        ]
        asked = next(
            (
                r
                for r in reversed(self.records.values())
                if r.thread_id == thread.thread_id and r.status == "interrupted"
            ),
            None,
        )
        return P.ask(
            spec.agent_id,
            tools=tools,
            effects=[
                self.tools[t].effect if t in self.tools else "unknown" for t in tools
            ],
            thread_id=thread.thread_id,
            acting_for=asked.subject.on_behalf
            if asked is not None and asked.subject is not None
            else None,
        )

    async def _require_answer(self, subject, spec, thread_id, resume, recorder):
        """A resume answers the thread's interrupts: the thread must have some, `subject` must be allowed to
        answer them (`ask.answer`, with the decisions as the context), and the resume must answer them as the
        graph will take it (`answered`, `decision_problems`). A bad answer is refused here, before the run,
        rather than failing the run it resumes."""
        thread = self.threads.records.get(thread_id)
        pending = await self.threads.interrupts(thread) if thread is not None else []
        if not pending:
            raise Problem(
                409,
                "thread_not_interrupted",
                f"thread {thread_id} is not waiting on an interrupt: there is nothing to resume",
            )
        decision = recorder.checked(
            self.policy,
            subject.entity,
            "ask.answer",
            self._ask(thread, spec, pending),
            P.answer(resume),
        )
        if not decision.allowed:
            raise Problem(
                403,
                "policy_deny" if decision.effect == "deny" else "policy_ask",
                f"{subject.id} may not answer what {spec.agent_id} asks on thread {thread.thread_id} "
                f"({', '.join(decision.rules) or 'no rule allows it'})",
            )
        for interrupt, answer in answered(thread_id, pending, resume):
            problems = (
                decision_problems(interrupt.value, answer)
                if asks_decisions(interrupt.value)
                else []
            )
            if problems:
                raise Problem(
                    422,
                    "invalid_decision",
                    f"the answer to {interrupt.id} on thread {thread_id} doesn't fit what it asks: "
                    + "; ".join(problems),
                )

    # Metadata only the server sets (`a2a_server`, `wakes.py`): a body's are dropped, so no caller can make a run
    # wake another thread or keep a turn for it.
    SERVER_METADATA = ("a2a_task_id", "a2a_parent_thread", "a2a_wake")

    async def start(self, body, subject, *, event=None, gate=None, own=None):
        """Check that `subject` may run the agent (and answer the thread's interrupts, for a resume), then start
        the run in the background; returns its record.

        A run on a thread with a run in flight follows `multitask_strategy` (module docstring). It is applied
        only once the checks have passed, so a caller who may not run the agent cannot cancel the thread's run
        either. The server's own callers give more, which no body can: `event`, the event that starts the run
        (its config's `aps_event`), and `gate`, `{"key", "limit"}`, which holds it `pending` while `limit` runs
        with its key are running (a subscription's `concurrency`), and `own`, the run's metadata only the server
        sets (`SERVER_METADATA`)."""
        if self.stopping:
            raise Problem(503, "server_stopping", "the server is restarting: start the run again in a moment")
        command = body.get("command")
        if command is not None and (
            body.get("input") is not None or body.get("messages")
        ):
            raise Problem(
                422, "input_and_command", "a run takes input or a command, not both"
            )
        if command is not None and "resume" in command and not body.get("thread_id"):
            raise Problem(
                422,
                "thread_required",
                "a resume answers a thread's interrupts: name the thread (thread_id)",
            )
        strategy = body.get("multitask_strategy") or "reject"
        if strategy not in STRATEGIES:
            raise Problem(
                422,
                "bad_multitask_strategy",
                f"multitask_strategy is among {', '.join(STRATEGIES)}",
            )
        modes = body.get("stream_mode") or ["values"]
        modes = [modes] if isinstance(modes, str) else list(modes)
        if any(m not in STREAM_MODES for m in modes):
            raise Problem(
                422,
                "bad_stream_mode",
                f"stream_mode is among {', '.join(STREAM_MODES)}",
            )
        no_effort(body)
        context = body.get("context")
        thread = self._existing_thread(body, subject)
        spec = await self._agent_for(body, thread)
        recorder = P.Recorder()  # the run's, from the checks that let it start
        try:
            self._require(subject, spec, recorder)
            if command is not None and "resume" in command:
                await self._require_answer(
                    subject, spec, body["thread_id"], command["resume"], recorder
                )
        except Problem:  # a start the policy refused has no run: its decisions are kept as they are
            await self.log_decisions(recorder, subject, thread_id=body.get("thread_id"))
            raise
        temporary = not body.get("thread_id")
        if thread is None:
            thread = await self.threads.create(
                body.get("thread_id"),
                {"temporary": True} if temporary else None,
                caller=subject,
            )
        before = self.in_flight(thread.thread_id)
        if before and strategy == "reject":
            raise Problem(
                409, "thread_busy", f"thread {thread.thread_id} has a run in progress"
            )
        thread.agent_id, thread.status, thread.updated_at = spec.agent_id, "busy", now()
        thread.stamp()
        await self.threads.save(thread)
        graph_input = body.get("input")
        if body.get("messages"):
            graph_input = {**(graph_input or {}), "messages": body["messages"]}
        checkpoint = body.get("checkpoint") or (
            {"checkpoint_id": body["checkpoint_id"]}
            if body.get("checkpoint_id")
            else {}
        )
        options = {k: body[k] for k in RUN_OPTIONS if k != "context" and body.get(k) is not None}
        if context is not None:
            options["context"] = context
        at = now()
        run = RunRecord(
            str(uuid.uuid4()),
            thread.thread_id,
            spec.agent_id,
            at,
            at,
            {**{k: v for k, v in (body.get("metadata") or {}).items() if k not in self.SERVER_METADATA},
             **(own or {})},
            modes,
            temporary=temporary and body.get("on_completion", "delete") == "delete",
            subject=subject,
            multitask_strategy=strategy,
            # the run's own copy: LangGraph turns the messages it is given into message objects, in place
            kwargs={
                k: copy.deepcopy(v)
                for k, v in (
                    ("input", graph_input),
                    ("command", command),
                    ("config", body.get("config")),
                    ("checkpoint", checkpoint or None),
                )
                if v is not None
            },
            options=copy.deepcopy(options),
            event=copy.deepcopy(event),
            gate=dict(gate) if gate else None,
            recorder=recorder,
        )
        self.records[run.run_id] = run
        await self.save(run)
        if command is not None:
            graph_input = as_command(command)
        self._launch(run, spec, thread, graph_input, body.get("config"), checkpoint, options,
                     [r.task for r in before])
        if strategy in ("interrupt", "rollback"):
            for r in before:
                await self.cancel(r.run_id)
        return run

    def _launch(self, run, spec, thread, graph_input, config, checkpoint, options, after=(), resumed=False):
        """Run `run` in the background (`_execute`), once the runs whose tasks are `after` have ended: with the
        body's `config`, from `checkpoint` (none: the thread's latest), and the server's own keys, which a body
        can't set. `resumed`: the run had started in an earlier process (`resume`)."""
        config = {**(config or {})}
        # Its trace: the run's id is its trace's (LangSmith's root run), so a run leads straight to its trace. A
        # run a restart stopped goes on in a trace of its own, which says so; every trace of the run carries its id,
        # which LangGraph also copies into each checkpoint the run writes (where `resume` finds it got to).
        config["run_id"] = uuid.uuid4() if resumed else uuid.UUID(run.run_id)
        # Its labels, which find it in LangSmith and group it for evals: the caller's own metadata (the run's and the
        # config's) and tags stay, less what names a person; the server's replace any the body sent (`traces.labels`).
        labels, tags = traces.labels(run, spec, resumed)
        config["metadata"] = {**traces.without_people(run.metadata), **traces.without_people(config.get("metadata")),
                              **labels}
        given = config.get("tags")
        kept = [t for t in given if isinstance(t, str)] if isinstance(given, list) else []
        config["tags"] = list(dict.fromkeys([*kept, *tags]))
        config["configurable"] = {
            **config.get("configurable", {}),
            **{
                k: checkpoint[k]
                for k in ("checkpoint_id", "checkpoint_ns")
                if checkpoint.get(k)
            },
            "thread_id": thread.thread_id,
            "policy": RunPolicy(self.policy, Agents.entity(spec), run.subject.on_behalf, run.recorder),
            # LangGraph's server keys (`runtime.server_info`), and the run's token: the server's, never the body's.
            "assistant_id": spec.agent_id.partition("@")[0],
            "graph_id": spec.agent_id,
            "langgraph_auth_user": run.subject,
            "aps_run_token": self.identities.mint(run.subject, spec.agent_id),
        }
        if self.event_bus is not None:
            config["configurable"]["aps_events"] = self.event_bus.handle(
                run.subject, spec.agent_id, thread.thread_id, run.run_id, run.metadata
            )
        else:
            config["configurable"].pop("aps_events", None)  # the server's, never the body's
        if run.event is not None:
            config["configurable"]["aps_event"] = copy.deepcopy(run.event)
        else:
            config["configurable"].pop("aps_event", None)  # the server's, never the body's
        if self.wakes is not None:  # where the members it starts over A2A push their answers (`wakes.py`)
            config["configurable"]["aps_push"] = self.wakes.push(thread.thread_id)
        else:
            config["configurable"].pop("aps_push", None)  # the server's, never the body's
        run.task = asyncio.create_task(
            self._execute(run, spec, graph_input, config, list(after), options)
        )

    async def resume(self, run):
        """Run again, as the same run, a run the last process stopped in flight (`Registry.load`): from the last
        checkpoint it wrote, or from its start when it wrote none. Runs of one thread are resumed in the order
        they were made, so each waits for the ones before it, as when they started. A run that can't run any
        more (its thread or agent is gone, the policy no longer lets its caller run it) is `error`, saying why."""
        thread = self.threads.records.get(run.thread_id)
        try:
            if thread is None or run.subject is None:
                raise Problem(404, "thread_not_found", f"no thread {run.thread_id}, or no one it ran for")
            spec = await self.agents.get(run.agent_id)
            self._require(run.subject, spec, run.recorder)
            snapshot = await spec.graph.aget_state({"configurable": {"thread_id": run.thread_id}})
        except Exception as exc:  # noqa: BLE001 - one run that can't go on never stops the server starting
            reason = exc.message if isinstance(exc, Problem) else f"{type(exc).__name__}: {exc}"
            log.warning("run %s: stopped by a restart, and can't run again: %s", run.run_id, reason)
            run.status, run.updated_at = "error", now()
            run.error = f"the server restarted before the run ended, and it can't run again: {reason}"
            await self.save(run)
            return run
        if _stopped_at(run, snapshot):
            # no input: LangGraph runs the thread on from its latest checkpoint, the step it was on again
            graph_input, checkpoint, where = None, {}, "from its last checkpoint"
        else:
            command = run.kwargs.get("command")
            graph_input = (as_command(command) if command is not None
                           else copy.deepcopy(run.kwargs.get("input")))
            checkpoint, where = run.kwargs.get("checkpoint") or {}, "from its start"
        log.warning("run %s: stopped by a restart; running it again %s", run.run_id, where)
        started = run.status == "running"  # its first trace exists (a queued run never got to make one)
        run.status, run.error, run.updated_at = "pending", None, now()
        await self.save(run)
        thread.status, thread.updated_at = "busy", run.updated_at
        await self.threads.save(thread)
        after = [r.task for r in self.in_flight(run.thread_id) if r is not run and r.task is not None]
        self._launch(run, spec, thread, graph_input, run.kwargs.get("config"), checkpoint,
                     copy.deepcopy(run.options), after, resumed=started)
        return run

    async def stop(self):
        """Stop every run in flight as the server stops, keeping each in flight in the store, for the next process
        to resume (`Registry.load`). Starting a run is refused from now on. Safe to call twice."""
        self.stopping = True
        tasks = [r.task for r in self.records.values() if r.task is not None and not r.task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)
        if self.feedback_pool is not None:  # what is posting goes on without us; nothing more is queued
            self.feedback_pool.shutdown(wait=False, cancel_futures=True)
        if self.langfuse.client is not None:  # what the runs just stopped traced, sent now, for a few seconds at most
            await asyncio.get_running_loop().run_in_executor(None, self.langfuse.flush)

    async def respond(self, thread_id, params, subject):
        """The streaming protocol's `input.respond`: a resume of the thread's interrupts by id, one
        (`interruptId`, `response`) or several (`responses`), with `update`, `goto`, `config` and `metadata` as a
        run takes them."""
        thread = self.threads.get(thread_id, subject)
        entries = params.get("responses") or [params]
        if not all(isinstance(e, dict) and "interruptId" in e for e in entries):
            raise Problem(
                422,
                "invalid_argument",
                "input.respond names each interrupt it answers (interruptId) with its response",
            )
        answers = {str(e["interruptId"]): e.get("response") for e in entries}
        pending = {i.id for i in await self.threads.interrupts(thread)}
        unknown = sorted(set(answers) - pending)
        if unknown:
            raise Problem(
                409,
                "no_such_interrupt",
                f"thread {thread_id} is not waiting on {', '.join(unknown)}",
            )
        command = {"resume": answers}
        command.update({k: params[k] for k in ("update", "goto") if k in params})
        return await self.start(
            {
                "thread_id": thread_id,
                "command": command,
                **{k: params[k] for k in ("config", "metadata") if k in params},
            },
            subject,
        )

    async def _emit(self, run, event, data):
        async with run.changed:
            run.events.append((event, plain(data)))
            run.changed.notify_all()

    def _arm(self, spec):
        """The model `spec`'s agent calls, as the agent source names it (`arm(metadata)`), else its `model`; None
        for an agent that calls none."""
        source = self.agents.source
        if source is not None and hasattr(source, "arm"):
            return source.arm(spec.metadata or {})
        return (spec.metadata or {}).get("model")

    def _gate(self, run):
        """The semaphore `run` takes its turn on (its `gate`), or None for a run that waits for no other."""
        if not run.gate:
            return None
        key, limit = run.gate["key"], max(1, int(run.gate.get("limit") or 1))
        if key not in self.gates:
            self.gates[key] = asyncio.Semaphore(limit)
        return self.gates[key]

    async def _execute(self, run, spec, graph_input, config, after=(), options=None):
        """Run the graph once the runs in `after` (the thread's runs in flight when this one started) have
        ended, and its gate (`_gate`) lets it, keeping its events and settling its status and its thread's.
        `options` are `astream`'s own (`RUN_OPTIONS`). LangChain's usage callback counts every model call the run
        makes into `run.usage`."""
        from langchain_core.callbacks import UsageMetadataCallbackHandler

        thread = self.threads.records.get(run.thread_id)
        before, started_at, gate, turn = None, None, self._gate(run), False
        counted, timed = UsageMetadataCallbackHandler(), model_calls.Calls()
        reached = asyncio.Event()  # its first model call reached the model's server: the queue's room is its
        # the server's callbacks, never the body's: the usage, the queue's room, each call's time and tokens, and
        # the run's trace in Langfuse (`langfuse_traces.py`: none for a held-out eval run, or when it isn't set up)
        config = {**config, "callbacks": [counted, first_model_call(reached), timed.handler(),
                                          *self.langfuse.handlers(run, config)]}
        try:
            if after:
                await asyncio.wait(after)
            if gate is not None:  # pending, in the order the runs came, until fewer than its limit run
                await gate.acquire()
                turn = True
            lapsed = expired(run)
            if lapsed is None and self.dispatcher is not None:  # pending, queued, until its model's server has a room
                run.queued_in = self.dispatcher
                await self.dispatcher.admit(run, self._arm(spec), reached)
                run.queued_in = None
                lapsed = expired(run)
            if lapsed is not None:  # its event's moment passed while it waited: it ends, no model called, turn passed
                run.status, run.error = "timeout", lapsed
                return
            run.status, run.updated_at = "running", now()
            started_at = run.updated_at
            await self.save(run)
            if self.traced:
                before = await self._before(run, spec)
            async for item in spec.graph.astream(
                graph_input, config, stream_mode=run.stream_mode, **(options or {})
            ):
                mode, data = (
                    item if len(run.stream_mode) > 1 else (run.stream_mode[0], item)
                )
                await self._emit(run, mode, data)
            snapshot = await spec.graph.aget_state(
                {"configurable": {"thread_id": run.thread_id}}
            )
            for interrupt in snapshot.interrupts:
                await self._emit(run, "input.requested", input_requested(interrupt))
            if snapshot.interrupts:
                run.asked_at = now()  # when a person was asked: their answer's wait starts here (`_asked_by`)
            run.status = "interrupted" if snapshot.next else "success"
        except asyncio.CancelledError:
            if not self.stopping:  # cancelled; a run the stopping server cancels stays in flight, to resume
                run.status = "interrupted"
            raise
        except Exception as exc:  # noqa: BLE001 - the graph failed: the run says so
            run.status, run.error = "error", f"{type(exc).__name__}: {exc}"
            await self._emit(
                run, "error", {"error": type(exc).__name__, "message": str(exc)}
            )
        finally:
            reached.set()  # its room, if it never called a model
            if self.dispatcher is not None:
                self.dispatcher.done(run)  # its model's cap, if an event started it (`queue.event_runs`)
            if turn:
                self._pass_turn(run, gate)
            run.updated_at = now()
            run.usage = plain(counted.usage_metadata)
            ended = run.status not in IN_FLIGHT  # else the server stopped it: its thread stays busy with it
            # A run started after this one (interrupt, enqueue) is the thread's now: its status is that run's.
            if ended and thread is not None and not [
                r for r in self.in_flight(run.thread_id) if r is not run
            ]:
                thread.status = {
                    "success": "idle",
                    "interrupted": "interrupted",
                    "error": "error",
                }.get(run.status, "idle")
                thread.updated_at = run.updated_at
                await self.threads.save(thread)
            await self.save(run)
            if ended and before is not None:
                await self._trace(run, spec, before, started_at, timed, config.get("metadata"))
            await self.log_decisions(run.recorder, run.subject, run)
            if ended and self.event_bus is not None:
                await self.event_bus.ended(run)
            if ended and self.wakes is not None:
                try:
                    await self.wakes.finished(run)  # a member no A2A call waits on (resumed) still wakes its lead
                except Exception:
                    log.exception("run %s: could not wake its lead", run.run_id)
            if ended:
                self._settle(run)
            async with run.changed:
                run.changed.notify_all()
            if ended:
                asyncio.get_running_loop().call_later(self.events_kept, self._release, run)

    @staticmethod
    def _release(run):
        """An ended run's events go, but for its error: a stream that joins now has nothing to replay (the run's values
        are its thread's), and a failed run still says why (`outcome`). A run started again (a resume) keeps its own."""
        if run.status not in IN_FLIGHT:
            run.events = [e for e in run.events if e[0] == "error"]

    async def _before(self, run, spec):
        """What the thread held before the run (its messages' ids and count), and, for a resume, each tool call a
        person was asked about with the decision they gave: what the run's trace is measured against."""
        try:
            snapshot = await spec.graph.aget_state(
                {"configurable": {"thread_id": run.thread_id}}
            )
            values = snapshot.values if isinstance(snapshot.values, dict) else {}
            messages = values.get("messages") or []
            seen = {m.id for m in messages if getattr(m, "id", None)}
            decided = []
            command = run.kwargs.get("command") or {}
            if "resume" in command and snapshot.interrupts:
                pairs = answered(run.thread_id, list(snapshot.interrupts), command["resume"])
                decided = traces.answers([(plain(i.value), plain(a)) for i, a in pairs], answered_at=run.created_at,
                                         **self._asked_by(run))
            return seen, len(messages), decided
        except Exception:  # a trace never fails its run
            log.exception("run %s: could not read its thread before it ran", run.run_id)
            return set(), 0, []

    def _asked_by(self, run):
        """The run on `run`'s thread that stopped for the person `run` answers: the latest before it that raised an
        interrupt, with when it did (`asked_at`, `asked_run_id`). Nothing for a thread that stopped before the server
        kept `asked_at`: the registry can't tell."""
        asking = next(
            (r for r in reversed(self.records.values())
             if r.thread_id == run.thread_id and r is not run and r.asked_at and r.created_at <= run.created_at),
            None,
        )
        return {"asked_at": asking.asked_at, "asked_run_id": asking.run_id} if asking is not None else {}

    async def log_decisions(self, recorder, subject, run=None, thread_id=None):
        """Keep the decisions the run's policy checks made that the policy's default didn't (`decisions.py`), with
        who, for which run and in which tenant. Never fails the run."""
        if self.decision_log is None:
            return
        await self.decision_log.add(
            recorder.unlogged(),
            run_id=run.run_id if run is not None else None,
            thread_id=run.thread_id if run is not None else thread_id,
            tenant=subject.tenant_id if subject is not None else None,
        )

    def _feedback(self, run, answers):
        """Post the person's decisions to LangSmith (`feedback.py`) in a task of their own, so a run that has
        ended is no later for it, and LangSmith being off or down (403, no plan) is nothing it ever meets."""
        if not feedback.enabled():
            return

        if self.feedback_pool is None:
            self.feedback_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="aps-feedback")

        async def post():
            try:
                await asyncio.get_running_loop().run_in_executor(self.feedback_pool, self.feedback, answers, run.run_id)
            except Exception:
                log.exception("run %s: could not post its decisions to LangSmith", run.run_id)

        task = asyncio.create_task(post())
        self.background.add(task)
        task.add_done_callback(self.background.discard)

    async def _trace(self, run, spec, before, started_at, timed, metadata):
        """Keep the run's trace (`traces.py`): the messages it added, what it stopped for, how it ended, its model
        calls and what they cost, and what its policy checks decided; `metadata` is its LangSmith trace's."""
        seen, count, decided = before
        try:
            snapshot = await spec.graph.aget_state(
                {"configurable": {"thread_id": run.thread_id}}
            )
            values = snapshot.values if isinstance(snapshot.values, dict) else {}
            messages = values.get("messages") or []
            added = [
                m
                for i, m in enumerate(messages)
                if (m.id not in seen if getattr(m, "id", None) else i >= count)
            ]
            await traces.keep(
                self.store,
                traces.trace(
                    run,
                    spec,
                    added=[plain(m) for m in added],
                    asked=[plain(i.value) for i in snapshot.interrupts],
                    answered=decided,
                    started_at=started_at,
                    metadata=metadata,
                    calls=timed.view(),
                    prices=self.prices,
                    policy=run.recorder,
                ),
            )
            if decided:
                self._feedback(run, decided)
        except Exception:  # a trace never fails its run
            log.exception("run %s: could not keep its trace", run.run_id)

    async def wait(self, run_id, caller=None):
        run = self.get(run_id, caller=caller)
        if run.task is not None:
            await asyncio.wait({run.task})
        thread = self.threads.records.get(run.thread_id)
        values = await self.threads.values(thread) if thread is not None else {}
        if run.temporary and thread is not None:
            await self.threads.delete(run.thread_id)
        return {"run": run.view(), "values": values, "messages": as_messages(values)}

    async def outcome(self, run_id, caller=None):
        """What LangGraph Platform answers once a run ends: the thread's values, with `__interrupt__` for what a
        paused run asks, or `__error__` (`{error, message}`) instead when it failed."""
        done = await self.wait(run_id, caller)
        run = self.get(run_id)
        if run.status == "error":
            reported = [data for event, data in run.events if event == "error"]
            return {
                "__error__": reported[-1]
                if reported
                else {"error": "Error", "message": run.error}
            }
        thread = self.threads.records.get(run.thread_id)
        asked = (
            await self.threads.interrupts(thread)
            if run.status == "interrupted" and thread is not None
            else []
        )
        if asked:
            return {
                **done["values"],
                "__interrupt__": [interrupt_view(i) for i in asked],
            }
        return done["values"]

    async def events(self, run_id, caller=None):
        """The run's events from the first, then each as it comes, until it ends."""
        run = self.get(run_id, caller=caller)
        sent = 0
        while True:
            async with run.changed:
                while (
                    sent >= len(run.events)
                    and run.task is not None
                    and not run.task.done()
                ):
                    await run.changed.wait()
                batch, done = run.events[sent:], run.task is None or run.task.done()
            for event in batch:
                yield event
            sent += len(batch)
            if done and sent >= len(run.events):  # >=: an ended run's events may have gone (`_release`)
                return

    async def cancel(self, run_id, wait=False, caller=None):
        run = self.get(run_id, caller=caller)
        if run.task is not None and not run.task.done():
            # A task cancelled before its first step never enters `_execute`, which settles the run's status:
            # let it start first.
            await asyncio.sleep(0)
            run.task.cancel()
            if wait:
                await asyncio.wait({run.task})

    async def delete(self, run_id, caller=None):
        run = self.get(run_id, caller=caller)
        await self.cancel(run_id, wait=True)
        tenant = run.subject.tenant_id if run.subject is not None else "public"
        await self.store.adelete((*RUNS, tenant), run_id)
        del self.records[run_id]

    def search(self, body, caller=None):
        found = [
            r
            for r in self.records.values()
            if self.visible(r, caller)
            and (not body.get("thread_id") or r.thread_id == body["thread_id"])
            and (not body.get("agent_id") or r.agent_id == body["agent_id"])
            and (not body.get("status") or r.spec_status == body["status"])
            and all(
                r.metadata.get(k) == v for k, v in (body.get("metadata") or {}).items()
            )
        ]
        return page(found, body)


class Registry:
    """The agents, the tools they may be given, the policy, and the threads, runs and store they work in."""

    def __init__(
        self,
        agents,
        *,
        tools=(),
        policy=None,
        checkpointer=None,
        store=None,
        source=None,
        identities=None,
        traced=True,
        bus=None,
        subscriptions=(),
        queue=None,
        self_url="http://127.0.0.1:2026",
        prices=None,
        decisions_kept=True,
        decision_days=decisions.DEFAULT_DAYS,
    ):
        from langgraph.checkpoint.memory import InMemorySaver
        from langgraph.store.memory import InMemoryStore

        from .events import Events
        from .identity import Identities

        self.checkpointer = checkpointer or InMemorySaver()
        self.store = store if store is not None else InMemoryStore()
        self.policy = policy or Policy()
        self.identities = identities or Identities()
        self.tools = {t.name: t for t in tools}
        self.agents = Agents(agents, self.checkpointer, self.store, source)
        self.threads = Threads(self.agents, self.checkpointer, self.store)
        self.events = Events(bus, self.store, subscriptions) if bus is not None else None
        self.runs = Runs(
            self.agents,
            self.threads,
            self.policy,
            self.tools,
            self.identities,
            self.store,
            traced,
            self.events,
            queue,
            prices=prices,
            decision_log=decisions.Log(self.store, decision_days) if decisions_kept else None,
        )
        from .wakes import Wakes

        self.wakes = self.runs.wakes = Wakes(self, self_url)

    def tool(self, name):
        if name not in self.tools:
            raise Problem(404, "tool_not_found", f"no tool {name!r}")
        return self.tools[name]

    async def delete_thread(self, thread_id, caller=None):
        """A thread and its runs."""
        self.threads.get(thread_id, caller)
        for run in [r for r in self.runs.records.values() if r.thread_id == thread_id]:
            await self.runs.delete(run.run_id)
        await self.threads.delete(thread_id)

    async def _kept(self, kind):
        """Every record the store keeps under `kind` (`THREADS` or `RUNS`), across tenants."""
        for namespace in await self.store.alist_namespaces(prefix=kind, limit=100_000):
            offset = 0
            while batch := await self.store.asearch(namespace, limit=500, offset=offset):
                for item in batch:
                    yield item.value
                offset += len(batch)

    async def load(self):
        """The thread and run records a previous process kept. A run that was in flight when it stopped runs
        again, as the same run (`Runs.resume`), the oldest first; one that can't is `error`, and so is a thread
        left busy with no run to go on with."""
        async for value in self._kept(THREADS):
            record = ThreadRecord(**value)
            self.threads.records[record.thread_id] = record
        async for value in self._kept(RUNS):
            run = RunRecord.restored(value)
            self.runs.records[run.run_id] = run
        ordered = sorted(self.runs.records.values(), key=lambda r: r.created_at)
        self.runs.records = {r.run_id: r for r in ordered}
        await self.runs.hold_again()  # a lead's turn, kept while its members are out, before waiting runs take it
        if self.runs.decision_log is not None:
            await self.runs.decision_log.prune()  # the decision log's retention, once a day (`decisions.py`)
        for run in [r for r in ordered if r.status in IN_FLIGHT]:
            await self.runs.resume(run)
        for record in self.threads.records.values():
            if record.status == "busy" and not self.runs.in_flight(record.thread_id):
                record.status, record.updated_at = "error", now()
                await self.threads.save(record)

    @staticmethod
    def item_view(item):
        return {
            "namespace": list(item.namespace),
            "key": item.key,
            "value": plain(item.value),
            "created_at": plain(item.created_at),
            "updated_at": plain(item.updated_at),
        }
