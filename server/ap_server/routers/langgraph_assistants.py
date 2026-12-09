"""LangGraph SDK compatibility, the rest of what LangSmith Studio and `langgraph_sdk` read: the server's facts, its
agents as assistants, and a thread's state. Beside `langgraph_runs.py`; LangGraph Platform's paths, not Agent
Protocol's, so they are not in `openapi.json`.

    GET  /info                                         the server, and what it offers (`flags`)
    POST /assistants/search, /assistants/count         the agents, as assistants (`graph_id`, `metadata`, `name`)
    GET  /assistants/{assistant_id}                    one; `assistant_id` is the agent id, `agent@version` as runs
    GET  /assistants/{assistant_id}/graph              its graph, drawable (`xray`: subgraphs, to a depth)
    GET  /assistants/{assistant_id}/schemas            its input, output, state, config and context JSON schemas
    GET  /assistants/{assistant_id}/subgraphs[/{ns}]   its subgraphs' schemas, by namespace (`recurse`)
    POST /assistants/{assistant_id}/versions           its versions: the one it has here
    POST /threads/count                                how many of the caller's threads a search finds
    GET  /threads/{thread_id}/state[/{checkpoint_id}]  the thread's state, now or at a checkpoint (`subgraphs`)
    POST /threads/{thread_id}/state/checkpoint         the same, for a checkpoint given in the body
    POST /threads/{thread_id}/state                    update it (`values`, `as_node`, `checkpoint`): a new checkpoint
    POST /threads/{thread_id}/history                  its checkpoints, newest first (`limit`, `before`, `checkpoint`)
    GET  /threads/{thread_id}/runs/{run_id}/stream     join a run's stream: its events, as `runs/stream` sends them
    GET  /threads/{thread_id}/runs/{run_id}/join       wait for a run: its outcome

Assistants are read here, never written: an agent is defined by its source (`APS_AGENT_SOURCE`) or the registry, so
creating, changing or deleting one answers 405. Reading an agent is open, as `/agents/search` is; a thread's state is
its owner's (`Threads.get`), and updating it waits for the thread's run to end (409 while one is in flight).
"""

from __future__ import annotations

from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
import os
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

from ..deps import CallerDep, RegistryDep, fields, sse
from ..registry import Problem, page, plain

router = APIRouter(tags=["LangGraph SDK"])

# An agent has no creation time of its own here: an assistant's is when this server started.
STARTED = datetime.now(UTC).isoformat()


def _version(package):
    try:
        return version(package)
    except PackageNotFoundError:
        return None


@router.get("/info")
async def info(request: Request) -> dict:
    """What LangSmith Studio reads before anything else. `assistants` is on; there are no crons."""
    tracing = os.environ.get("LANGSMITH_TRACING", os.environ.get("LANGCHAIN_TRACING_V2", ""))
    return {
        "version": request.app.version,
        "langgraph_py_version": _version("langgraph"),
        "flags": {"assistants": True, "crons": False, "langsmith": tracing.lower() in ("1", "true")},
        "host": {"kind": "self-hosted", "revision_id": os.environ.get("LANGSMITH_REVISION_ID")},
    }


def assistant(spec) -> dict:
    """An agent as LangGraph's Assistant: its id is the graph's id, and it has the one version it is served at."""
    metadata = dict(spec.metadata)
    try:
        number = int(metadata.get("version", 1))
    except (TypeError, ValueError):
        number = 1
    return {
        "assistant_id": spec.agent_id,
        "graph_id": spec.agent_id,
        "name": spec.name or spec.agent_id,
        "description": spec.description or None,
        "config": {},
        "context": {},
        "metadata": plain(metadata),
        "version": number,
        "created_at": STARTED,
        "updated_at": STARTED,
    }


class AssistantSearch(BaseModel):
    model_config = ConfigDict(extra="allow")

    graph_id: str | None = None
    name: str | None = None
    metadata: dict | None = None
    limit: int = 10
    offset: int = 0


async def _found(r, body: AssistantSearch):
    sent = fields(body)
    listed = await r.agents.search({k: v for k, v in sent.items() if k in ("name", "metadata")} | {"limit": 10**6})
    return [a for a in listed if not sent.get("graph_id") or a.agent_id == sent["graph_id"]]


@router.post("/assistants/search")
async def search_assistants(body: AssistantSearch, *, r: RegistryDep) -> list[dict]:
    sent = fields(body)
    return [assistant(a) for a in page(await _found(r, body), sent)]


@router.post("/assistants/count")
async def count_assistants(body: AssistantSearch, *, r: RegistryDep) -> int:
    return len(await _found(r, body))


def _read_only():
    raise Problem(405, "assistants_read_only",
                  "an agent is defined by its agent source or the registry; create or change it there")


@router.post("/assistants")
async def create_assistant() -> None:
    _read_only()


@router.patch("/assistants/{assistant_id}")
async def update_assistant(assistant_id: str) -> None:
    _read_only()


@router.delete("/assistants/{assistant_id}")
async def delete_assistant(assistant_id: str) -> None:
    _read_only()


@router.get("/assistants/{assistant_id}")
async def get_assistant(assistant_id: str, *, r: RegistryDep) -> dict:
    return assistant(await r.agents.get(assistant_id))


def _xray(value: str | None):
    if value is None or value.lower() in ("", "false", "0"):
        return False
    if value.lower() == "true":
        return True
    try:
        return int(value)
    except ValueError:
        raise Problem(422, "invalid_request", "xray is a boolean or a depth") from None


@router.get("/assistants/{assistant_id}/graph")
async def get_graph(assistant_id: str, xray: str | None = None, *, r: RegistryDep) -> dict:
    graph = (await r.agents.get(assistant_id)).graph
    return plain(graph.get_graph(xray=_xray(xray)).to_json())


def graph_schemas(graph_id: str, graph) -> dict:
    """LangGraph's GraphSchema for a compiled graph: what a schema it lacks is, is None."""

    def schema(name):
        get = getattr(graph, name, None)
        try:
            return plain(get()) or None if get else None
        except Exception:  # noqa: BLE001 - a graph without that schema
            return None

    return {
        "graph_id": graph_id,
        "input_schema": schema("get_input_jsonschema"),
        "output_schema": schema("get_output_jsonschema"),
        "state_schema": schema("get_output_jsonschema"),
        "config_schema": schema("get_context_jsonschema"),  # LangGraph v1: a graph's config is its context
        "context_schema": schema("get_context_jsonschema"),
    }


@router.get("/assistants/{assistant_id}/schemas")
async def get_schemas(assistant_id: str, *, r: RegistryDep) -> dict:
    spec = await r.agents.get(assistant_id)
    return graph_schemas(spec.agent_id, spec.graph)


async def _subgraphs(r, assistant_id, namespace=None, recurse=False):
    spec = await r.agents.get(assistant_id)
    found = {}
    async for ns, subgraph in spec.graph.aget_subgraphs(namespace=namespace, recurse=recurse):
        found[ns] = graph_schemas(spec.agent_id, subgraph)
    return found


@router.get("/assistants/{assistant_id}/subgraphs")
async def get_subgraphs(assistant_id: str, recurse: bool = False, *, r: RegistryDep) -> dict:
    return await _subgraphs(r, assistant_id, recurse=recurse)


@router.get("/assistants/{assistant_id}/subgraphs/{namespace}")
async def get_subgraph(assistant_id: str, namespace: str, recurse: bool = False, *, r: RegistryDep) -> dict:
    return await _subgraphs(r, assistant_id, namespace=namespace, recurse=recurse)


@router.post("/assistants/{assistant_id}/versions")
async def assistant_versions(assistant_id: str, *, r: RegistryDep) -> list[dict]:
    return [assistant(await r.agents.get(assistant_id))]


class ThreadSearch(BaseModel):
    model_config = ConfigDict(extra="allow")

    metadata: dict | None = None
    status: str | None = None


@router.post("/threads/count")
async def count_threads(body: ThreadSearch, *, r: RegistryDep, who: CallerDep) -> int:
    return len(r.threads.search({**fields(body), "limit": 10**9}, who))


def checkpoint_of(config, thread_id) -> dict | None:
    """LangGraph's Checkpoint, from a snapshot's config (`configurable`)."""
    if not config:
        return None
    c = config.get("configurable", {})
    return {
        "thread_id": c.get("thread_id", thread_id),
        "checkpoint_ns": c.get("checkpoint_ns", ""),
        "checkpoint_id": c.get("checkpoint_id"),
        "checkpoint_map": c.get("checkpoint_map"),
    }


def thread_state(snapshot, thread_id) -> dict:
    """LangGraph's ThreadState, from a StateSnapshot: values, the nodes next, its checkpoint and its parent, tasks
    (with a subgraph's own state when it was asked for) and interrupts."""

    def task(t):
        state = getattr(t, "state", None)
        return {
            "id": t.id,
            "name": t.name,
            "error": str(t.error) if getattr(t, "error", None) else None,
            "interrupts": [plain({"value": i.value, "id": i.id}) for i in t.interrupts],
            "checkpoint": checkpoint_of(state, thread_id) if isinstance(state, dict) else None,
            "state": thread_state(state, thread_id) if state is not None and not isinstance(state, dict) else None,
            "result": plain(getattr(t, "result", None)),
        }

    return {
        "values": plain(snapshot.values),
        "next": list(snapshot.next),
        "checkpoint": checkpoint_of(snapshot.config, thread_id),
        "metadata": plain(snapshot.metadata or {}),
        "created_at": snapshot.created_at,
        "parent_checkpoint": checkpoint_of(snapshot.parent_config, thread_id),
        "tasks": [task(t) for t in snapshot.tasks],
        "interrupts": [plain({"value": i.value, "id": i.id}) for i in snapshot.interrupts],
    }


async def _state(r, who, thread_id, checkpoint=None, subgraphs=False):
    record = r.threads.get(str(thread_id), who)
    if record.agent_id is None:  # no run yet: nothing has been checkpointed
        return {"values": {}, "next": [], "checkpoint": None, "metadata": {}, "created_at": None,
                "parent_checkpoint": None, "tasks": [], "interrupts": []}
    graph = (await r.agents.get(record.agent_id)).graph
    configurable = {"thread_id": str(thread_id), **{k: v for k, v in (checkpoint or {}).items() if v is not None}}
    configurable["thread_id"] = str(thread_id)
    snapshot = await graph.aget_state({"configurable": configurable}, subgraphs=subgraphs)
    return thread_state(snapshot, str(thread_id))


@router.get("/threads/{thread_id}/state")
async def get_state(thread_id: UUID, subgraphs: bool = False, *, r: RegistryDep, who: CallerDep) -> dict:
    return await _state(r, who, thread_id, subgraphs=subgraphs)


@router.get("/threads/{thread_id}/state/{checkpoint_id}")
async def get_state_at(
    thread_id: UUID, checkpoint_id: str, subgraphs: bool = False, *, r: RegistryDep, who: CallerDep
) -> dict:
    return await _state(r, who, thread_id, {"checkpoint_id": checkpoint_id}, subgraphs)


class CheckpointBody(BaseModel):
    model_config = ConfigDict(extra="allow")

    checkpoint: dict | None = None
    subgraphs: bool = False


@router.post("/threads/{thread_id}/state/checkpoint")
async def get_state_checkpoint(thread_id: UUID, body: CheckpointBody, *, r: RegistryDep, who: CallerDep) -> dict:
    return await _state(r, who, thread_id, body.checkpoint, body.subgraphs)


class StateUpdate(BaseModel):
    model_config = ConfigDict(extra="allow")

    values: Any = None
    as_node: str | None = None
    checkpoint: dict | None = None
    checkpoint_id: str | None = None


@router.post("/threads/{thread_id}/state")
async def update_state(thread_id: UUID, body: StateUpdate, *, r: RegistryDep, who: CallerDep) -> dict:
    record = r.threads.get(str(thread_id), who)
    if record.agent_id is None:
        raise Problem(409, "thread_has_no_agent", "the thread has had no run, so no agent's state to update")
    if r.runs.in_flight(str(thread_id)):
        raise Problem(409, "thread_busy", "a run is in flight on this thread; update its state once it ends")
    graph = (await r.agents.get(record.agent_id)).graph
    configurable = {"thread_id": str(thread_id)}
    if body.checkpoint:
        configurable.update({k: v for k, v in body.checkpoint.items() if v is not None})
    if body.checkpoint_id:
        configurable["checkpoint_id"] = body.checkpoint_id
    configurable["thread_id"] = str(thread_id)
    config = await graph.aupdate_state({"configurable": configurable}, body.values, as_node=body.as_node)
    return {"checkpoint": checkpoint_of(config, str(thread_id))}


class HistoryBody(BaseModel):
    model_config = ConfigDict(extra="allow")

    limit: int = 10
    before: str | dict | None = None
    metadata: dict | None = None
    checkpoint: dict | None = None


@router.post("/threads/{thread_id}/history")
async def history(thread_id: UUID, body: HistoryBody, *, r: RegistryDep, who: CallerDep) -> list[dict]:
    record = r.threads.get(str(thread_id), who)
    if record.agent_id is None:
        return []
    graph = (await r.agents.get(record.agent_id)).graph
    configurable = {**{k: v for k, v in (body.checkpoint or {}).items() if v is not None}, "thread_id": str(thread_id)}
    before = body.before
    if isinstance(before, dict):
        before = before.get("checkpoint_id") or before.get("configurable", {}).get("checkpoint_id")
    before = {"configurable": {"thread_id": str(thread_id), "checkpoint_id": before}} if before else None
    return [
        thread_state(s, str(thread_id))
        async for s in graph.aget_state_history(
            {"configurable": configurable}, filter=body.metadata or None, before=before, limit=body.limit
        )
    ]


@router.get("/threads/{thread_id}/runs/{run_id}/stream")
async def join_stream(thread_id: UUID, run_id: UUID, *, r: RegistryDep, who: CallerDep):
    """The run's events, from its first, as `runs/stream` sent them; it ends with the run."""
    run = r.runs.get(str(run_id), str(thread_id), who)
    return sse(r, run.run_id)


@router.get("/threads/{thread_id}/runs/{run_id}/join")
async def join_run(thread_id: UUID, run_id: UUID, *, r: RegistryDep, who: CallerDep) -> JSONResponse:
    run = r.runs.get(str(run_id), str(thread_id), who)
    return JSONResponse(await r.runs.outcome(run.run_id, who))
