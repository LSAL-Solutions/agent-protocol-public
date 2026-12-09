"""The decision log: every policy decision that wasn't the default allow, kept as the server's own audit record.

The policy allows by default, so the decisions worth keeping are the ones a rule made: a deny, an ask, or an allow a
rule decided (`policy.Decision.default`). Each is a record in the server's store, under `("aps", "decisions")`, out
of every tenant's reach as `("aps", "traces")` is (`aps` is no tenant, `identity.RESERVED_TENANTS`), at
`/<YYYY-MM-DD>/<id>`, the day it was decided:

| Key | What |
|---|---|
| `who` | the principal's uid, as the policy had it: `Person::"leo@example.com"`, `Platform::"resume"`, or, for a tool's check, the agent. This is an audit log, so a person is named here, which a trace never does |
| `acting_for` | for a tool's check, whom the agent acted for (the person or platform's uid); else null |
| `action`, `resource` | what was asked: `agent.run`, `ask.answer`, `tool.call`, `command.run`, `web.fetch` or `event.publish`, and its resource's `{type, name}` (a tool's name, a command's program, a url's host, an agent's id; never a command line) |
| `effect`, `rules` | `allow`, `ask` or `deny`, and the `@id` of each rule that decided it |
| `run_id`, `thread_id`, `tenant` | the run the check was made for and its thread (null for a check before any run: a start the policy refused has no run, and `event.publish` none), and the tenant it was made in |
| `at`, `ts` | when it was decided, as text and in epoch seconds (the store filters numbers, not text) |

A run's decisions are written when it ends, or stops with the server; a start the policy refuses is written as it is
refused. Writing never fails a run: an error is logged and the run stands.

`APS_DECISION_LOG=0` turns the log off. `APS_DECISION_LOG_DAYS` (`90`) is how long a record is kept, in days; `0` keeps
them for ever. Records older than that are deleted by one search on `ts`, at most once a day: when the server starts
and by the first write of each day, so the log costs nothing between.
"""

import logging
import time
import uuid
from datetime import UTC, datetime

from langgraph.store.base import PutOp

log = logging.getLogger(__name__)

DECISIONS = ("aps", "decisions")
DEFAULT_DAYS = 90
DAY = 86_400
BATCH = 200  # records deleted at a time


def days_from(text):
    """`APS_DECISION_LOG_DAYS`: the days a record is kept (`DEFAULT_DAYS` when unset; 0 keeps them for ever)."""
    if text is None or not str(text).strip():
        return DEFAULT_DAYS
    days = int(str(text).strip())
    if days < 0:
        raise ValueError("APS_DECISION_LOG_DAYS is a number of days, 0 to keep them for ever")
    return days


def path(record):
    """Where a record is kept: `/<YYYY-MM-DD>/<id>`, the day it was decided."""
    return f"/{record['at'][:10]}/{uuid.uuid4().hex}"


class Log:
    """The decision log, in the server's store."""

    def __init__(self, store, days=DEFAULT_DAYS):
        self.store, self.days = store, days
        self.pruned = None  # the day (UTC) old records were last deleted

    def record(self, found, *, run_id=None, thread_id=None, tenant=None):
        """A decision a `policy.Recorder` kept, as the log keeps it."""
        return {
            **found,
            "run_id": run_id,
            "thread_id": thread_id,
            "tenant": tenant,
            "ts": datetime.fromisoformat(found["at"]).timestamp(),
        }

    async def add(self, found, *, run_id=None, thread_id=None, tenant=None):
        """Keep `found` (a `policy.Recorder`'s decisions) for the run, its thread and tenant. Never raises."""
        try:
            if found:
                records = [self.record(d, run_id=run_id, thread_id=thread_id, tenant=tenant) for d in found]
                await self.store.abatch([PutOp(DECISIONS, path(r), r, index=False) for r in records])
            await self.prune()
        except Exception:
            log.exception("could not keep %d policy decisions (run %s)", len(found or ()), run_id)

    async def prune(self, at=None):
        """Delete the records older than `days`, at most once a day; never raises."""
        at = time.time() if at is None else at
        today = datetime.fromtimestamp(at, UTC).date()
        if not self.days or self.pruned == today:
            return
        self.pruned = today
        try:
            while old := await self.store.asearch(DECISIONS, filter={"ts": {"$lt": at - self.days * DAY}}, limit=BATCH):
                await self.store.abatch([PutOp(DECISIONS, item.key, None) for item in old])
                if len(old) < BATCH:
                    break
        except Exception:
            log.exception("could not delete policy decisions older than %d days", self.days)
