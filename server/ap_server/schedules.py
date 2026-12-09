"""Schedules: runs the server starts on its own (`APS_SCHEDULES`), as agent-harness's tuning loop wants.

    APS_SCHEDULES='[{"agent_id": "harness-engineer", "every_minutes": 360, "tenant_id": "estate-internal",
                     "input": {"messages": [{"role": "user", "content": "Scan the traces and work the open issues."}]}}]'

Each schedule runs its agent every `every_minutes`, the first time that long after the server starts, on a new
thread each time. It runs as the scheduler: a platform caller named `schedule` (`Platform::"schedule"` to the
policy) in the schedule's tenant (`tenant_id`, else `APS_DEFAULT_TENANT`), acting for itself. A schedule whose last
run is still going skips its turn. Its last run is the newest it started, by an earlier process too: a run a restart
stopped goes on as the same run (`Registry.load`), and the schedule waits for it rather than start another beside
it. A run that can't start (the agent is gone, the policy forbids it) is logged, and the schedule tries again at its
next turn.
"""

import asyncio
import json
import logging
from dataclasses import dataclass, field

from .identity import Caller, tenant_id
from .registry import IN_FLIGHT

log = logging.getLogger(__name__)

SCHEDULER = "platform:schedule"


@dataclass(frozen=True)
class Schedule:
    agent_id: str
    every_minutes: float
    tenant_id: str
    input: dict = field(default_factory=dict)

    @classmethod
    def many(cls, raw, default_tenant):
        """The schedules `APS_SCHEDULES` lists (a JSON list), checked."""
        entries = json.loads(raw or "[]")
        if not isinstance(entries, list):
            raise TypeError("APS_SCHEDULES is a JSON list of schedules")
        schedules = []
        for entry in entries:
            if not isinstance(entry, dict) or set(entry) - {"agent_id", "every_minutes", "tenant_id", "input"}:
                raise ValueError("a schedule has agent_id, every_minutes, and optionally tenant_id and input")
            agent, every = entry.get("agent_id"), entry.get("every_minutes")
            if not isinstance(agent, str) or not agent:
                raise ValueError("a schedule names its agent: agent_id")
            if isinstance(every, bool) or not isinstance(every, int | float) or every <= 0:
                raise ValueError(f"schedule {agent}: every_minutes is a positive number")
            if not isinstance(entry.get("input", {}), dict):
                raise TypeError(f"schedule {agent}: input is the run's input, an object")
            schedules.append(cls(agent, float(every), tenant_id(entry.get("tenant_id") or default_tenant),
                                 dict(entry.get("input") or {})))
        return schedules

    @property
    def caller(self):
        return Caller("platform", SCHEDULER, self.tenant_id, SCHEDULER, "Platform", display_name="schedule")


def last_run(registry, schedule):
    """The newest run `schedule` started (its agent, as the scheduler in its tenant), whichever process started
    it; None when it has started none."""
    caller = schedule.caller
    started = [
        r for r in registry.runs.records.values()
        if r.agent_id.partition("@")[0] == schedule.agent_id.partition("@")[0]
        and r.subject is not None and r.subject.identity == caller.identity
        and r.subject.tenant_id == caller.tenant_id
    ]
    return max(started, key=lambda r: r.created_at, default=None)


async def turn(registry, schedule, last=None):
    """One turn of `schedule`: start its run unless `last` (its previous run) is still going. Returns the run it
    started, `last` when it skipped, or None when the run couldn't start."""
    if last is not None and last.status in IN_FLIGHT:
        log.info("schedule %s: the last run (%s) is still going; skipping this turn", schedule.agent_id,
                 last.run_id)
        return last
    try:
        return await registry.runs.start({"agent_id": schedule.agent_id, "input": schedule.input}, schedule.caller)
    except Exception:  # a schedule never stops the server; it tries again next turn
        log.exception("schedule %s: the run could not start", schedule.agent_id)
        return None


async def keep(registry, schedule, sleep=asyncio.sleep):
    """Run `schedule` until cancelled."""
    last = last_run(registry, schedule)
    while True:
        await sleep(schedule.every_minutes * 60)
        last = await turn(registry, schedule, last)


def start(registry, schedules):
    """A task per schedule; cancel them when the server stops."""
    return [asyncio.create_task(keep(registry, s), name=f"schedule:{s.agent_id}") for s in schedules]
