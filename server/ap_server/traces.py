"""Traces: what each run did, kept for the harness's tuning loop.

When a run ends, the server writes its trace into its own store, under `("aps", "traces")`, as a file Deep Agents'
`StoreBackend` reads (`{"content", "encoding", "created_at", "modified_at"}`), at
`/<YYYY-MM-DD>/<agent_id>/<run_id>.json`, with `ts` (when it was kept, in epoch seconds: the store filters
numbers, not text) beside the file's fields. agent-harness's tuning loop mounts that namespace read-only at
`/traces/` and finds failures in it (agent-harness `tuning/`). Clients never reach it: the store routes keep every
namespace under the caller's tenant, and `aps` is no tenant (`identity.RESERVED_TENANTS`).

**A held-out eval run's trace is kept apart.** A run whose metadata says `eval_split: "heldout"` (agent-harness
`scripts/run_evals.py`, the held-out split of an eval dataset) is kept under `("aps", "heldout-traces")` instead, at the
same path. That namespace is beside `("aps", "traces")`, not under it, so the tuning loop's mount never lists it: the
loop that fixes the harness never reads a held-out failure, or the split would stop being held out.

A trace holds:

| Key | What |
|---|---|
| `run_id`, `thread_id`, `agent`, `agent_metadata` | the run, and the version it ran with its listing's metadata (kind, model or route) |
| `tenant`, `caller`, `platform` | where it ran and who started it: a person, a platform (its id), an agent or the scheduler; never which person |
| `metadata` | the run's metadata as its LangSmith trace has it (below), without the keys that name an owner or a person (`tenant_id`, `user_id`, `agent_id`, `acting_for`, an email address): a caller's own labels (`dataset`, `eval_split`, `example_id`, ...) among them. The tuning loop skips a trace whose `metadata.eval_split` is `heldout` |
| `revision`, `server_version` | the harness image the run ran on (`LANGSMITH_REVISION_ID`) and this package's version; `unknown` when they aren't set or installed |
| `started_at`, `ended_at`, `duration_s`, `status`, `error`, `errors` | how it ended, how long it ran in seconds (null when it never started), and the error events it streamed |
| `input` | the run's input, or its command |
| `answers` | for a resume of a human-in-the-loop interrupt: each asked tool call with the decision it got, when it was asked (`asked_at`: when the run stopped, null when the server can't tell), when the answer arrived (`answered_at`), what the person took (`wait_s`) and the run that stopped for them (`asked_run_id`) |
| `messages` | the messages the run added to its thread: content (each part cut at `CUT` characters), tool calls and results, the model's reasoning, the answering model and its routing decision, token usage |
| `asked` | what the run stopped for, when it stopped for a person |
| `usage` | its tokens by model, from every model call it made (summaries and routing calls too): input, output and total, with prefix-cache hits (`input_token_details.cache_read`) and reasoning (`output_token_details.reasoning`) where the model reports them |
| `calls` | one entry per model call, in the order they started: the model, when it started, its latency, its tokens, its error (`calls.py`) |
| `cost` | `{"usd", "by_model", "unpriced"}`: the calls at the owner's prices (`APS_MODEL_PRICES`); null when none are set (`calls.py`) |
| `policy` | what the run's policy checks decided: `counts` (`allow`, `ask`, `deny`, over every check the run made: its `agent.run` and `ask.answer`, and its tools' `tool.call`, `command.run` and `web.fetch`) and `decisions`, only those the policy's default didn't make (a deny, an ask, or an allow a rule made), each `{action, resource: {type, name}, effect, rules, at}`. The name is a tool's name, a command's program, a url's host, an agent's id; never the command line. A run keeps its first 1,000 (`policy.Recorder`); `counts` go on counting |

**LangSmith's side.** A run's LangSmith trace carries the same labels, so a trace in LangSmith and this one find each
other, and an eval can group by them. Its metadata (the server's values replace any a caller sent) and tags:

| Metadata | Tag | What |
|---|---|---|
| `aps_run_id`, `aps_resumed` | | the run (every part of it), and a part a restart resumed |
| `aps_tenant` | `tenant:<tenant>` | the run's tenant |
| `aps_caller` | `caller:<kind>` | `person`, `platform`, `agent` or `anonymous` |
| `aps_platform` | `platform:<id>` | the platform's id; only for a platform's run |
| `aps_agent`, `aps_agent_version` | `agent:<id>` | the agent without its version, and the version it ran (`researcher@3`; an agent that has no versions is its bare id) |
| `aps_revision`, `aps_server` | | `LANGSMITH_REVISION_ID` and the package's version, `unknown` when not known |

A caller's own tags, and its metadata (`config.metadata` and the run body's `metadata`: `dataset`, `dataset_version`,
`eval_split`, `example_id`, ...), stay. Never a person: no email, user id or `acting_for`, in tags or metadata.

**Langfuse.** A run is also traced in a self-hosted Langfuse, beside LangSmith, with the same labels (`langfuse_traces.py`);
a held-out eval run is not. The trace's id is the run's id hashed (`langfuse_traces.trace_id_of`), so a client finds it
from the run id. A trace is public, for anyone who has its link, only for a run of an agent `APS_LANGFUSE_PUBLIC_AGENTS` lists.

`APS_TRACES=0` turns traces off. Writing one never fails its run: an error is logged and the run stands.
"""

import functools
import importlib.metadata
import json
import logging
import os
import re
import time
from datetime import UTC, datetime

from . import calls as model_calls
from .policy import Recorder

log = logging.getLogger(__name__)

TRACES = ("aps", "traces")
HELDOUT_TRACES = ("aps", "heldout-traces")  # a held-out eval run's: beside TRACES, never under it
CUT = 20_000  # characters kept of each message's text, reasoning or tool result
METADATA = ("model_name", "model", "finish_reason", "stop_reason", "switchyard")
# Metadata keys that name an owner or a person: a trace and a LangSmith trace never carry them.
IDENTITY_KEYS = ("tenant_id", "user_id", "agent_id", "acting_for", "langgraph_auth_user", "user", "email")
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+")


def revision(env=None):
    """The harness image the server runs on: `LANGSMITH_REVISION_ID`, else `unknown`."""
    return (os.environ if env is None else env).get("LANGSMITH_REVISION_ID") or "unknown"


@functools.cache
def server_version():
    """This package's version, else `unknown`."""
    try:
        return importlib.metadata.version("ap-server")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


def names_a_person(key, value):
    """Whether a metadata entry names an owner or a person: an identity key, a key with `email` or `user_id` in it,
    or a value that is an email address."""
    name = str(key).lower()
    return (
        name in IDENTITY_KEYS
        or "email" in name
        or "user_id" in name
        or (isinstance(value, str) and EMAIL.fullmatch(value) is not None)
    )


def without_people(metadata):
    """`metadata` without the entries that name an owner or a person (`names_a_person`)."""
    return {k: v for k, v in (metadata or {}).items() if not names_a_person(k, v)}


def platform_of(subject):
    """The platform's id when a platform started the run, else None."""
    if subject is not None and subject.kind == "platform":
        return subject.identity.removeprefix("platform:")
    return None


def labels(run, spec, resumed=False):
    """The server's metadata for a run's LangSmith trace (the table in this module's notes), and its tags."""
    subject, agent = run.subject, spec.agent_id.partition("@")[0]
    platform = platform_of(subject)
    metadata = {
        **({"aps_tenant": subject.tenant_id, "aps_caller": subject.kind} if subject is not None else {}),
        **({"aps_platform": platform} if platform else {}),
        "aps_agent": agent,
        "aps_agent_version": spec.agent_id,
        "aps_revision": revision(),
        "aps_server": server_version(),
        "aps_run_id": run.run_id,
        **({"aps_resumed": True} if resumed else {}),
    }
    tags = [
        *([f"tenant:{subject.tenant_id}", f"caller:{subject.kind}"] if subject is not None else []),
        f"agent:{agent}",
        *([f"platform:{platform}"] if platform else []),
    ]
    return metadata, tags


def cut(text):
    return text if len(text) <= CUT else f"{text[:CUT]}… [{len(text) - CUT} more characters cut]"


def content_view(content):
    """A message's content with each text part cut, and other parts (images, files) named, not kept."""
    if isinstance(content, str):
        return cut(content)
    if isinstance(content, list):
        parts = []
        for part in content:
            if isinstance(part, str):
                parts.append(cut(part))
            elif isinstance(part, dict) and part.get("type") == "text":
                parts.append({"type": "text", "text": cut(str(part.get("text", "")))})
            elif isinstance(part, dict):
                parts.append({"type": part.get("type", "part")})
        return parts
    return content


def message_view(message):
    """What the tuning loop reads of one message, from its JSON form (`registry.plain`)."""
    if not isinstance(message, dict):
        return {"type": "value", "content": cut(str(message))}
    view = {"type": message.get("type"), "content": content_view(message.get("content", ""))}
    for key in ("id", "name", "tool_call_id", "status"):
        if message.get(key):
            view[key] = message[key]
    if message.get("tool_calls"):
        view["tool_calls"] = [
            {"name": c.get("name"), "args": c.get("args"), "id": c.get("id")}
            for c in message["tool_calls"]
            if isinstance(c, dict)
        ]
    if message.get("invalid_tool_calls"):
        view["invalid_tool_calls"] = message["invalid_tool_calls"]
    reasoning = (message.get("additional_kwargs") or {}).get("reasoning_content")
    if isinstance(reasoning, str) and reasoning:
        view["reasoning"] = cut(reasoning)
    metadata = message.get("response_metadata") or {}
    kept = {k: metadata[k] for k in METADATA if metadata.get(k) is not None}
    if kept:
        view["response_metadata"] = kept
    if message.get("usage_metadata"):
        view["usage"] = message["usage_metadata"]
    return view


def seconds_between(start, end):
    """Seconds from one ISO time to a later one (never below 0); None when either is missing."""
    if not start or not end:
        return None
    return round(max(0.0, (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()), 3)


def answers(pending, *, asked_at=None, answered_at=None, asked_run_id=None):
    """Each tool call a person was asked about, with the decision they gave (LangChain's human-in-the-loop answer
    is `{"decisions": [...]}`, one per action request, in order); `pending` is `[(interrupt value, answer)]`.
    Each also says when the run stopped to ask (`asked_at`), when the answer came (`answered_at`), how long that took
    (`wait_s`) and which run stopped (`asked_run_id`), as far as the server can tell."""
    when = {"asked_at": asked_at, "answered_at": answered_at, "wait_s": seconds_between(asked_at, answered_at),
            "asked_run_id": asked_run_id}
    out = []
    for value, answer in pending:
        requests = value.get("action_requests") if isinstance(value, dict) else None
        decisions = answer.get("decisions") if isinstance(answer, dict) else None
        if not isinstance(requests, list) or not isinstance(decisions, list):
            out.append({"asked": value, "answer": answer, **when})
            continue
        for request, decision in zip(requests, decisions, strict=False):
            request = request if isinstance(request, dict) else {}
            out.append({"tool": request.get("name"), "args": request.get("args"), "decision": decision, **when})
    return out


def trace(run, spec, *, added, asked, answered, started_at, metadata=None, calls=(), prices=None, policy=None):
    """The trace of `run`, which ran `spec`, from what it added to its thread (`added`, JSON messages), what it
    stopped for (`asked`, interrupt values) and the human-in-the-loop answers it resumed with (`answered`, as
    `answers` gives them). Also the metadata its LangSmith trace had (`metadata`), its model `calls` (`Calls.view`),
    the owner's `prices` (`calls.prices`) and what its policy checks decided (`policy`, a `policy.Recorder`)."""
    subject = run.subject
    return {
        "run_id": run.run_id,
        "thread_id": run.thread_id,
        "agent": spec.agent_id,
        "agent_metadata": spec.metadata,
        "tenant": subject.tenant_id if subject is not None else None,
        "caller": subject.kind if subject is not None else None,
        "platform": platform_of(subject),
        "metadata": without_people(metadata),
        "revision": revision(),
        "server_version": server_version(),
        "started_at": started_at,
        "ended_at": run.updated_at,
        "duration_s": seconds_between(started_at, run.updated_at),
        "status": run.status,
        "error": run.error,
        "errors": [data for event, data in run.events if event == "error"],
        "input": run.kwargs.get("input") if "input" in run.kwargs else {"command": run.kwargs.get("command")},
        "answers": answered,
        "messages": [message_view(m) for m in added],
        "asked": asked,
        "usage": run.usage,
        "calls": list(calls),
        "cost": model_calls.cost(calls, prices),
        "policy": (policy or Recorder()).view(),
    }


def path(value):
    """Where a trace is kept: `/<YYYY-MM-DD>/<agent_id>/<run_id>.json`, the agent without its version."""
    day = (value.get("started_at") or datetime.now(UTC).isoformat())[:10]
    return f"/{day}/{value['agent'].partition('@')[0]}/{value['run_id']}.json"


def heldout(metadata):
    """Whether a run's metadata marks it a held-out eval run: `eval_split` is `heldout`."""
    return (metadata or {}).get("eval_split") == "heldout"


def namespace(value):
    """Where a trace is kept: `HELDOUT_TRACES` for a held-out eval run's, else `TRACES` (this module's notes)."""
    return HELDOUT_TRACES if heldout(value.get("metadata")) else TRACES


async def keep(store, value):
    """Write a trace as a file in its namespace (`namespace`); returns its path."""
    ts = time.time()
    at = datetime.fromtimestamp(ts, UTC).isoformat()
    key = path(value)
    await store.aput(
        namespace(value),
        key,
        {"content": json.dumps(value, ensure_ascii=False, indent=1), "encoding": "utf-8", "created_at": at,
         "modified_at": at, "ts": ts},
        index=False,
    )
    return key
