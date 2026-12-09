"""LangGraph SDK compatibility: the runs-on-a-thread paths `langgraph_sdk` calls, so its clients, and Deep Agents'
async subagents (`AsyncSubAgent(graph_id=<agent id>, url=<this server>)`) with them, start, check, update and
cancel this server's agents unchanged.

These are LangGraph Platform's paths, not Agent Protocol's: they are not in `openapi.json` and have no generated
models. Each goes through `registry.runs` as the Agent Protocol routes do, so a run started here is checked the
same way (`agent.run`; `ask.answer` too when its `command` resumes), keeps the same events, and is the same record
`GET /runs/{run_id}` shows.

    POST /threads/{thread_id}/runs                  start a run in the background; answers the Run
    GET  /threads/{thread_id}/runs                  the thread's runs, newest first (`limit`, `offset`, `status`)
    GET  /threads/{thread_id}/runs/{run_id}         the Run
    POST /threads/{thread_id}/runs/{run_id}/cancel  cancel it: 202, or with `wait=1` its outcome once it stopped
    POST /threads/{thread_id}/runs/wait             start a run; answers its outcome (below)
    POST /threads/{thread_id}/runs/stream           start a run; streams its events (SSE), opening with `metadata`

The body is LangGraph's `RunCreate`:
- `assistant_id` names the agent: an agent source's agent by version (`researcher@3`), its current version
  (`researcher`, `researcher@latest`), or the registry's own agent, whatever version follows the `@`. A versioned
  `assistant_id` is kept in the run's metadata as it was asked for.
- `input` or `command` (`resume`, `update`, `goto`), `config`, `metadata`, `stream_mode` (`messages-tuple` is the
  graph's `messages`), `if_not_exists`.
- `multitask_strategy`, for a thread with a run in flight: `enqueue` (start once it ends; the default, as on
  LangGraph Platform), `reject` (409), `interrupt` (cancel it, and start once it has stopped), `rollback` (the same
  as `interrupt` on this server).
- `context`, `interrupt_before`, `interrupt_after` and `durability` go to the graph's `astream` as they are, and
  `checkpoint` (or `checkpoint_id`) starts the run from that checkpoint.
- Anything else LangGraph takes (`webhook`, `after_seconds`, `on_disconnect`, ...) is accepted and not applied.

A Run is LangGraph's: `run_id`, `thread_id`, `assistant_id`, `created_at`, `updated_at`, `status`, `metadata`,
`kwargs` (`input` or `command`, `config`, `stream_mode`), `multitask_strategy`, and `error` when it failed. Its
`status` is LangGraph's: `pending` until its graph starts, `running` while it runs, then `success`, `error` or
`interrupted` (paused for a person, or cancelled). Runs have no time limit here, so none ends in `timeout`. The
Agent Protocol routes show a running run as `pending`, since their spec's statuses have no `running`.

An outcome is LangGraph's too: the thread's values, with `__interrupt__` (`[{id, value}]`) when the run paused for
a person, or `{"__error__": {error, message}}` when it failed.

The SDK's thread calls are Agent Protocol's routes: `threads.create` is `POST /threads` (`ttl` and `supersteps` are
accepted and not applied; `graph_id` arrives in `metadata`), and `threads.get` is `GET /threads/{thread_id}`, whose
`values` carry each message as a dict with its `content`.
"""

from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict

from ..deps import CallerDep, RegistryDep, fields, sse
from ..registry import RUN_OPTIONS, Problem

router = APIRouter(tags=["LangGraph SDK"])


class RunCreate(BaseModel):
    """LangGraph's run body: the fields the registry reads. The others are accepted and not applied."""

    model_config = ConfigDict(extra="allow")

    assistant_id: str
    input: Any = None
    command: dict | None = None
    config: dict | None = None
    metadata: dict | None = None
    stream_mode: str | list[str] | None = None
    multitask_strategy: str | None = None
    if_not_exists: Literal["create", "reject"] | None = None
    context: dict | None = None
    interrupt_before: str | list[str] | None = None
    interrupt_after: str | list[str] | None = None
    durability: Literal["sync", "async", "exit"] | None = None
    checkpoint: dict | None = None
    checkpoint_id: str | None = None


def run_body(thread_id: UUID, body: RunCreate) -> dict:
    """The body as `registry.runs.start` reads it."""
    sent = fields(body)
    agent_id = sent["assistant_id"]
    if not agent_id.partition("@")[0]:
        raise Problem(422, "assistant_required", "assistant_id names the agent")
    metadata = dict(sent.get("metadata") or {})
    if "@" in agent_id:
        metadata["assistant_id"] = agent_id
    modes = sent.get("stream_mode")
    if modes is not None:
        modes = [
            "messages" if m == "messages-tuple" else m
            for m in ([modes] if isinstance(modes, str) else modes)
        ]
    return {
        "thread_id": str(thread_id),
        "agent_id": agent_id,
        "metadata": metadata,
        "stream_mode": modes,
        "multitask_strategy": sent.get("multitask_strategy") or "enqueue",
        **{
            k: sent[k]
            for k in (
                "input",
                "command",
                "config",
                "if_not_exists",
                "checkpoint",
                "checkpoint_id",
                *RUN_OPTIONS,
            )
            if sent.get(k) is not None
        },
    }


def located(run) -> dict:
    """Where the run is: the SDK reads it from `Content-Location` (`on_run_created`)."""
    return {"Content-Location": f"/threads/{run.thread_id}/runs/{run.run_id}"}


@router.post("/threads/{thread_id}/runs")
async def create_run(
    thread_id: UUID, body: RunCreate, *, r: RegistryDep, who: CallerDep
) -> Response:
    run = await r.runs.start(run_body(thread_id, body), who)
    return JSONResponse(run.langgraph_view(), headers=located(run))


@router.get("/threads/{thread_id}/runs")
async def list_runs(
    thread_id: UUID,
    limit: int = 10,
    offset: int = 0,
    status: str | None = None,
    *,
    r: RegistryDep,
    who: CallerDep,
) -> list[dict]:
    return [
        run.langgraph_view()
        for run in r.runs.of_thread(str(thread_id), status, limit, offset, who)
    ]


@router.post("/threads/{thread_id}/runs/wait")
async def wait_run(
    thread_id: UUID, body: RunCreate, *, r: RegistryDep, who: CallerDep
) -> Response:
    run = await r.runs.start(run_body(thread_id, body), who)
    return JSONResponse(await r.runs.outcome(run.run_id, who), headers=located(run))


@router.post("/threads/{thread_id}/runs/stream")
async def stream_run(
    thread_id: UUID, body: RunCreate, *, r: RegistryDep, who: CallerDep
) -> Response:
    run = await r.runs.start(run_body(thread_id, body), who)
    return sse(
        r,
        run.run_id,
        head=[("metadata", {"run_id": run.run_id, "attempt": 1})],
        headers=located(run),
    )


@router.get("/threads/{thread_id}/runs/{run_id}")
async def get_run(
    thread_id: UUID, run_id: UUID, *, r: RegistryDep, who: CallerDep
) -> dict:
    return r.runs.get(str(run_id), str(thread_id), who).langgraph_view()


@router.post("/threads/{thread_id}/runs/{run_id}/cancel")
async def cancel_run(
    thread_id: UUID,
    run_id: UUID,
    wait: bool = False,
    action: Literal["interrupt", "rollback"] = "interrupt",
    *,
    r: RegistryDep,
    who: CallerDep,
) -> Response:
    """Cancel the run (`rollback` is `interrupt` here: the checkpointer keeps what the run wrote)."""
    run = r.runs.get(str(run_id), str(thread_id), who)
    await r.runs.cancel(run.run_id, wait=wait)
    if not wait:
        return Response(status_code=202)
    return JSONResponse(await r.runs.outcome(run.run_id, who), headers=located(run))
