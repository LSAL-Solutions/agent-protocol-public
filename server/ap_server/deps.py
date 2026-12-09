"""What the filled-in routers share.

- `SpecRoute`: each generated router's route class. It answers with the fields the handler set, validated by the
  stub's response model, rather than every field of the model with `null` for the unset ones (the spec makes most
  fields non-nullable).
- `RegistryDep` and `CallerDep`: the registry `create_app` was given, and who is calling (`identity.Caller`: a
  person, a platform, an agent with its run's token, or anonymous, each in a tenant).
- `fields(body)`: a request body as the registry reads it, the JSON the client sent once the stub's model has
  validated it.
- `sse(registry, run_id, head, headers)`: a run's events as server-sent events, with a keepalive comment while it
  is quiet (`APS_SSE_HEARTBEAT_SECONDS`, 15).
- `in_tenant(namespace, caller)`: a store namespace, if it is inside the caller's tenant.
- `command_error(command_id, problem)`: a refused streaming command, as the streaming protocol's error.
- `errors(app)`: a `Problem` the registry raises, and a body the models reject, answered as the spec's
  `ErrorResponse`.
"""

import asyncio
import json
import os
from typing import Annotated

from fastapi import Depends, FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.routing import APIRoute

from .identity import Caller
from .registry import Problem, Registry


class SpecRoute(APIRoute):
    def __init__(self, *args, **kwargs):
        kwargs["response_model_exclude_unset"] = True
        super().__init__(*args, **kwargs)


def registry(request: Request) -> Registry:
    return request.app.state.registry


def subject(request: Request) -> Caller:
    """Who is calling. A plain function, so FastAPI runs it off the event loop: checking a Cloudflare Access
    assertion may fetch the team's keys."""
    return request.app.state.registry.identities.resolve(request.headers)


RegistryDep = Annotated[Registry, Depends(registry)]
CallerDep = Annotated[Caller, Depends(subject)]


def fields(body) -> dict:
    """The fields the client sent (not the models' defaults: the registry applies its own), as JSON values."""
    return (
        {}
        if body is None
        else body.model_dump(mode="json", by_alias=True, exclude_unset=True)
    )


HEARTBEAT_SECONDS = float(os.environ.get("APS_SSE_HEARTBEAT_SECONDS", "15"))
"""How long a run's stream may be quiet before it sends a keepalive comment (`APS_SSE_HEARTBEAT_SECONDS`). A run is
quiet while it waits its turn in the queue, and while its grader thinks in a run of its own (a rubric's grading run
sends nothing to its parent's stream: minutes, measured in lab 2026-10-14). A client that bounds silence is then
bounding a server that has died, not a run that is slow. An SSE comment is ignored by every reader."""


def sse(
    registry: Registry, run_id: str, head=(), headers=None, heartbeat: float | None = None
) -> StreamingResponse:
    """The run's events, after the `(event, data)` pairs in `head` (LangGraph's stream opens with `metadata`), and a
    `: keepalive` comment each `heartbeat` seconds (`HEARTBEAT_SECONDS`) the run is quiet. The route has checked that
    the caller owns the run."""
    beat = HEARTBEAT_SECONDS if heartbeat is None else heartbeat

    async def stream():
        n = 0
        for event, data in head:
            n += 1
            yield f"id: {n}\nevent: {event}\ndata: {json.dumps(data)}\n\n"
        events = registry.runs.events(run_id).__aiter__()
        pending = None
        try:
            while True:
                if pending is None:
                    pending = asyncio.ensure_future(events.__anext__())
                done, _ = await asyncio.wait({pending}, timeout=beat)
                if not done:
                    yield ": keepalive\n\n"
                    continue
                finished, pending = pending, None
                try:
                    event, data = finished.result()
                except StopAsyncIteration:
                    break
                n += 1
                yield f"id: {n}\nevent: {event}\ndata: {json.dumps(data)}\n\n"
        finally:  # the reader went away (or the run ended): stop waiting for the next event
            if pending is not None:
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)  # the cancel lands before the close
            aclose = getattr(events, "aclose", None)
            if aclose is not None:
                await aclose()
        yield f"id: {n + 1}\nevent: end\ndata: null\n\n"

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", **(headers or {})},
    )


# The streaming protocol's error codes (`streaming/protocol.cddl`) for the registry's refusals.
COMMAND_ERRORS = {
    "policy_deny": "permission_denied",
    "policy_ask": "permission_denied",
    "thread_not_interrupted": "no_such_interrupt",
    "no_such_interrupt": "no_such_interrupt",
}


def command_error(command_id: int, p: Problem) -> JSONResponse:
    """A streaming command the registry refused: the protocol's error response, with the refusal's HTTP status."""
    return JSONResponse(
        {
            "type": "error",
            "id": command_id,
            "error": COMMAND_ERRORS.get(p.code, "invalid_argument"),
            "message": p.message,
        },
        status_code=p.status,
    )


def errors(app: FastAPI) -> None:
    @app.exception_handler(Problem)
    async def problem(_request, p: Problem):
        return JSONResponse(
            {"code": p.code, "message": p.message}, status_code=p.status
        )

    @app.exception_handler(RequestValidationError)
    async def invalid(_request, e: RequestValidationError):
        found = jsonable_encoder(e.errors())
        first = found[0] if found else {}
        where = ".".join(str(part) for part in first.get("loc", ()))
        return JSONResponse(
            {
                "code": "invalid_request",
                "message": f"{where}: {first.get('msg', 'invalid')}",
                "metadata": {"errors": found},
            },
            status_code=422,
        )


def namespace_of(value, required=True) -> tuple[str, ...]:
    """A store namespace: a list of non-empty labels without dots (LangGraph's store splits on dots)."""
    if value is None and not required:
        return ()
    if not isinstance(value, list) or not all(
        isinstance(p, str) and p and "." not in p for p in value
    ):
        raise Problem(
            422,
            "bad_namespace",
            "a namespace is a list of non-empty labels without dots",
        )
    return tuple(value)


def in_tenant(namespace: tuple, caller: Caller, *, writing=False) -> tuple:
    """`namespace` if it is inside the caller's tenant (its first label), so a store call never reaches another
    tenant's items, or the server's own records (`("aps", ...)`). Outside it, a read finds nothing (404) and a
    write is refused."""
    if namespace[:1] != (caller.tenant_id,):
        if writing:
            raise Problem(
                403,
                "outside_tenant",
                f"a namespace starts with the caller's tenant: {caller.tenant_id}",
            )
        raise Problem(404, "item_not_found", "no such item")
    return namespace
