"""Events from outside the server: `POST /webhooks/{source}` checks the sender's signature and publishes what
happened, and `POST /events` publishes a platform's own event, in its tenant.

    APS_WEBHOOKS='{"github": {"tenant": "estate-internal", "secret_env": "APS_WEBHOOK_GITHUB_SECRET"},
                   "grafana": {"tenant": "estate-internal", "secret_env": "APS_WEBHOOK_GRAFANA_SECRET",
                               "signature": "X-Grafana-Signature"}}'

A source is a name (a subject token) with the tenant its events belong to and the environment variable that holds
its secret. Its sender signs the body with HMAC-SHA256 under that secret, in a header (`signature`, by default
`X-Signature-256`; `sha256=<hex>` or the bare hex). A request without a good signature is a 401, and nothing is
published. The route takes no person or platform: the signature is its authentication.

**GitHub** (a source named `github`, or one with `"kind": "github"`) signs in `X-Hub-Signature-256` and names the event
in `X-GitHub-Event`; `X-GitHub-Delivery` is the event's id, so a redelivery is the same event. Its events are
`github.<event>.<action>` with the fields an agent acts on (`github_event`): a pull request closed with its merge is
`pull_request.merged`, and `ping` is answered and dropped. **Any other source** names its event in `X-Event-Kind` or
the body's `kind` or `type` (else `received`) and its id in `X-Event-Id`; its data is the body.

**A platform** (a caller with a platform key, `APS_PLATFORM_KEYS`) posts its own events to `POST /events`,
`{"kind": "game.ready", "data": {...}, "id": "..."}`: they are `<platform_id>.<kind>` in the key's tenant, so a
platform speaks only as itself, where its key belongs. `id` (letters, digits and `_.:-`, at most 128) makes a repeat
the same event; without one, each post is a new event. The policy is asked first (`event.publish`, the event as
`Event::"<platform_id>.<kind>"`); a platform named like a webhook, `runs` or `agent` can't post, so none can speak
for them.
"""

import hashlib
import hmac
import json
import os
import re
from dataclasses import dataclass

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from . import events
from . import policy as P
from .deps import CallerDep
from .identity import tenant_id

router = APIRouter()
TEXT = 2000  # characters of a comment or review body kept in an event
EVENT_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
EVENT_BYTES = 64 * 1024  # a platform's event, as posted
SPOKEN_FOR = ("runs", "agent")  # sources the server itself publishes as


@dataclass(frozen=True)
class Source:
    name: str
    tenant: str
    secret: str
    kind: str = "generic"
    signature: str = "X-Signature-256"


def sources(env):
    """The webhook sources `APS_WEBHOOKS` names, checked, by name."""
    raw = json.loads(env.get("APS_WEBHOOKS") or "{}")
    if not isinstance(raw, dict):
        raise TypeError("APS_WEBHOOKS is a JSON object: source name -> {tenant, secret_env}")
    found = {}
    for name, spec in raw.items():
        events.tokens(name)
        if not isinstance(spec, dict) or not spec.get("secret_env") or not spec.get("tenant"):
            raise ValueError(f"webhook {name}: tenant and secret_env")
        secret = env.get(spec["secret_env"])
        if not secret:
            raise ValueError(f"webhook {name}: {spec['secret_env']} holds no secret")
        kind = spec.get("kind") or ("github" if name == "github" else "generic")
        signature = "X-Hub-Signature-256" if kind == "github" else spec.get("signature") or "X-Signature-256"
        found[name] = Source(name, tenant_id(spec["tenant"]), secret, kind, signature)
    return found


@router.post("/webhooks/a2a/{thread_id}")
async def a2a_push(thread_id: str, request: Request):
    """An A2A push for a lead on `thread_id` (`wakes.py`), posted as the SDK's push sender posts: the task's event as
    `StreamResponse` JSON, with the thread's token in `X-A2A-Notification-Token`. This server's own pushes are
    handed over in process; this route takes the same push over HTTP."""
    wakes = request.app.state.registry.wakes
    token = request.headers.get("X-A2A-Notification-Token")
    if not wakes.signed(thread_id, token):
        return JSONResponse({"error": "bad_token", "message": "the push token isn't this thread's"}, status_code=401)
    run = await wakes.delivered(thread_id, token, await request.json())
    return JSONResponse({"woke": run.run_id if run is not None else None}, status_code=202)


def signed(source, body, given):
    expected = hmac.new(source.secret.encode(), body, hashlib.sha256).hexdigest()
    given = (given or "").removeprefix("sha256=")
    return hmac.compare_digest(expected, given)


def trimmed(text):
    return text if not isinstance(text, str) or len(text) <= TEXT else text[:TEXT] + "…"


def _user(value):
    return (value or {}).get("login")


def _numbers(items):
    return [p.get("number") for p in items or [] if isinstance(p, dict) and p.get("number") is not None]


def github_event(name, payload):
    """`(kind, data)` for a GitHub webhook: what happened, with the fields an agent acts on."""
    action = payload.get("action")
    repo = (payload.get("repository") or {}).get("full_name")
    if name == "pull_request":
        pr = payload.get("pull_request") or {}
        merged = action == "closed" and bool(pr.get("merged"))
        return f"pull_request.{'merged' if merged else action}", {
            "repo": repo, "number": pr.get("number"), "title": pr.get("title"), "url": pr.get("html_url"),
            "author": _user(pr.get("user")), "state": pr.get("state"), "draft": pr.get("draft"),
            "merged": bool(pr.get("merged")), "merged_by": _user(pr.get("merged_by")), "merged_at": pr.get("merged_at"),
            "base": (pr.get("base") or {}).get("ref"), "head": (pr.get("head") or {}).get("ref"),
            "head_sha": (pr.get("head") or {}).get("sha"),
            "labels": [label.get("name") for label in pr.get("labels") or []]}
    if name == "pull_request_review":
        review, pr = payload.get("review") or {}, payload.get("pull_request") or {}
        return f"pull_request_review.{action}", {
            "repo": repo, "number": pr.get("number"), "url": review.get("html_url"),
            "reviewer": _user(review.get("user")), "state": review.get("state"), "body": trimmed(review.get("body"))}
    if name == "issue_comment":
        issue, comment = payload.get("issue") or {}, payload.get("comment") or {}
        return f"issue_comment.{action}", {
            "repo": repo, "number": issue.get("number"), "is_pull_request": "pull_request" in issue,
            "author": _user(comment.get("user")), "body": trimmed(comment.get("body")), "url": comment.get("html_url")}
    if name in ("check_suite", "check_run", "workflow_run"):
        item = payload.get(name) or {}
        return f"{name}.{action}", {
            "repo": repo, "name": item.get("name") or (item.get("app") or {}).get("name"),
            "head_sha": item.get("head_sha"), "head_branch": item.get("head_branch"), "status": item.get("status"),
            "conclusion": item.get("conclusion"), "url": item.get("html_url"),
            "pull_requests": _numbers(item.get("pull_requests"))}
    if name == "push":
        commits = payload.get("commits") or []
        return "push", {
            "repo": repo, "ref": payload.get("ref"), "before": payload.get("before"), "after": payload.get("after"),
            "pusher": (payload.get("pusher") or {}).get("name"), "commits": len(commits),
            "head_message": trimmed((payload.get("head_commit") or {}).get("message"))}
    if name in ("issues", "release"):
        item = payload.get("issue" if name == "issues" else "release") or {}
        return f"{name}.{action}", {
            "repo": repo, "number": item.get("number"), "title": item.get("title") or item.get("name"),
            "tag": item.get("tag_name"), "url": item.get("html_url"), "author": _user(item.get("user") or
                                                                                         item.get("author"))}
    return (f"{name}.{action}" if action else name), {"repo": repo, "action": action,
                                                      "sender": _user(payload.get("sender"))}


@router.post("/webhooks/{source}", status_code=202)
async def receive(source: str, request: Request):
    registry = request.app.state.registry
    known = getattr(request.app.state, "webhooks", {}) or {}
    if source not in known:
        return JSONResponse({"code": "webhook_not_found", "message": f"no webhook {source!r}"}, status_code=404)
    if registry.events is None:
        return JSONResponse({"code": "events_off", "message": "this server has no events (APS_NATS_URL)"},
                            status_code=503)
    spec, body = known[source], await request.body()
    if not signed(spec, body, request.headers.get(spec.signature)):
        return JSONResponse({"code": "bad_signature", "message": "the body's signature doesn't match"},
                            status_code=401)
    try:
        payload = json.loads(body or b"{}")
    except ValueError:
        return JSONResponse({"code": "bad_body", "message": "the body is JSON"}, status_code=400)
    if spec.kind == "github":
        name = request.headers.get("X-GitHub-Event") or ""
        if name == "ping":
            return JSONResponse({"ok": True}, status_code=200)
        kind, data = github_event(name, payload if isinstance(payload, dict) else {})
        id_ = request.headers.get("X-GitHub-Delivery")
    else:
        kind = (request.headers.get("X-Event-Kind") or (payload.get("kind") or payload.get("type")
                if isinstance(payload, dict) else None) or "received")
        data = payload if isinstance(payload, dict) else {"body": payload}
        id_ = request.headers.get("X-Event-Id")
    try:
        e = events.event(spec.tenant, source, kind, data, id=id_ or None)
    except (ValueError, TypeError) as exc:
        return JSONResponse({"code": "bad_event", "message": str(exc)}, status_code=400)
    published = await registry.events.publish(e)
    return {"id": published["id"], "subject": published["subject"], "duplicate": published["duplicate"]}


def refused(status, code, message):
    return JSONResponse({"code": code, "message": message}, status_code=status)


@router.post("/events", status_code=202)
async def post_event(request: Request, caller: CallerDep):
    """A platform's own event, in its tenant (module docstring)."""
    registry = request.app.state.registry
    if registry.events is None:
        return refused(503, "events_off", "this server has no events (APS_NATS_URL)")
    if caller.kind != "platform":
        return refused(403, "platforms_only", "a platform posts its events, with its key")
    source = caller.identity.removeprefix("platform:")
    if source in SPOKEN_FOR or source in (getattr(request.app.state, "webhooks", {}) or {}):
        return refused(403, "source_spoken_for", f"{source!r} is a source the server or a webhook speaks for")
    body = await request.body()
    if len(body) > EVENT_BYTES:
        return refused(413, "event_too_large", f"an event is at most {EVENT_BYTES} bytes")
    try:
        posted = json.loads(body or b"{}")
    except ValueError:
        return refused(400, "bad_body", "the body is JSON")
    if not isinstance(posted, dict) or set(posted) - {"kind", "data", "id", "expires"}:
        return refused(400, "bad_event", 'an event is {"kind", "data"}, with an "id" to make a repeat the same event '
                                         'and an "expires" after which a run it starts that is still waiting does not')
    id_ = posted.get("id")
    if id_ is not None and not (isinstance(id_, str) and EVENT_ID.fullmatch(id_)):
        return refused(400, "bad_event", "an event's id is letters, digits and _.:-, at most 128")
    try:
        e = events.event(caller.tenant_id, source, posted.get("kind"), posted.get("data"), id=id_,
                         expires=posted.get("expires"))
    except (ValueError, TypeError) as exc:
        return refused(400, "bad_event", str(exc))
    recorder = P.Recorder()
    decision = recorder.checked(registry.policy, caller.entity, "event.publish", P.event(source, e["kind"], caller.tenant_id))
    await registry.runs.log_decisions(recorder, caller)  # the decision log keeps it when a rule made it
    if decision.effect != "allow":
        return refused(403, f"policy_{decision.effect}",
                       f"{caller.id} may not publish {source}.{e['kind']} ({', '.join(decision.rules) or 'no rule'})")
    published = await registry.events.publish(e)
    return {"id": published["id"], "subject": published["subject"], "duplicate": published["duplicate"]}


def from_env(env=None):
    return sources(os.environ if env is None else env)
