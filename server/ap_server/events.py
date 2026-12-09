"""Events: what happens around the agents, on NATS JetStream, and the runs it wakes.

| Variable | Default | What |
|---|---|---|
| `APS_NATS_URL` | unset: no events | the NATS server, `nats://nats.infra.svc.cluster.local:4222` in the cluster |
| `APS_NATS_USER`, `APS_NATS_PASSWORD` | unset | the `HARNESS` account's user |
| `APS_EVENTS_PREFIX` | `hx.dev` | the subject space, `hx.<env>`: events are `<prefix>.events.<tenant>.<source>.<kind>` |
| `APS_EVENTS_MAX_AGE_DAYS` | `14` | how long the stream keeps an event |
| `APS_EVENTS_REPLICAS` | `1` | the stream's replicas (`3` on the cluster's three servers) |

**An event** is one JSON message, `{"id", "tenant", "source", "kind", "at", "data", "origin"}`, on
`<prefix>.events.<tenant>.<source>.<kind>`. `source` is where it came from (`github`, `runs`, `agent`, a webhook's
name), `kind` what happened (`pull_request.merged`, `success`), `data` its fields, shaped by its kind, and `origin`
the run that wrote it, when a run did. The stream (`<prefix>` with dots as dashes, then `-events`) keeps every event
`APS_EVENTS_MAX_AGE_DAYS`. A publish carries the event's id as `Nats-Msg-Id`, so the same webhook delivered twice is
one event.

**What publishes:** webhooks (`webhooks.py`); platforms, with their key (`POST /events`: a platform's events are
`<platform_id>.<kind>` in its tenant); every run as it ends (`runs.<status>`, with its run, thread, agent and
tokens by model);
and agents, through `RunEvents`, the handle each run's config carries as `aps_events`. An agent's events are
`agent.<agent_id>.<kind>`: the handle names the agent, so one agent can't speak as another.

**What subscribes:** agents, through the same handle, and the server's configuration (`APS_SUBSCRIPTIONS`,
`declared`). A subscription is a pattern over `<source>.<kind>` with NATS's wildcards (`*` one token, `>` the rest),
the fields `data` must have (`match`), and the thread to wake, if any; an agent's are records in the store, under
`("aps", "subscriptions", tenant)`. The server's durable consumer (`aps-deliveries`) reads each event and starts a
run for every subscription in its tenant that it matches:
- on the subscription's thread, after any run there (`enqueue`), so the agent picks up where it was;
- on a thread of its own when the subscription wakes none, or its thread waits on a person: one thread per event
  and subscription (`delivery_thread`), so the run is easy to find from the event;
- as the platform caller `events` (`Platform::"events"` to the policy), acting for whoever's run subscribed.

The run's message is the event, and its config carries the event as `aps_event` (the server's, never a body's). A
declared subscription can give the run more input (`input`: `{"workflow": "quantlay-game-report"}`), and hold its
runs to `concurrency` at once: the rest wait, in the order their events came, as `pending` runs that a restart
resumes in that order. An agent's own events never wake it, and runs that wake each other through their events stop
after ten in a row (`MAX_HOPS`; a run's `event_hops`).

**An event can expire.** One posted with `expires` (an ISO 8601 moment with its offset) starts runs that run only
until then: a run still waiting for its turn (`concurrency`, its model's queue) when the moment passes ends `timeout`,
saying so, without calling a model, and the next run takes its turn. A platform sets it when a run that starts late
is no use, such as a game's report once the game is over (2026-10-19: Sunday's halftime reports were still being
written on Monday, a day behind the queue).

**Each event starts one run per subscription.** A delivery first looks for a run that event already started for
the subscription, in this process or an earlier one (runs keep their `event_id` and `subscription_id`), so an
event JetStream delivers again (a restart before its ack, a run that couldn't start for another subscription) never
starts a second. An event whose run couldn't start comes back, up to five times; one that arrives while the server
stops comes back to the next process. A run the server refuses (the agent is gone, the policy forbids it) isn't
tried again.

    APS_SUBSCRIPTIONS='[{"tenant_id": "quantlay-research-lab", "agent_id": "quantlay-research-team",
                         "pattern": "quantlay-research.game.ready", "input": {"workflow": "quantlay-game-report"},
                         "concurrency": 1, "note": "the game's report"}]'

A declared subscription's id is `decl-` and a digest of its tenant, agent, pattern, match and input, so it is the
same in every process; changing its `concurrency` or `note` keeps it.

A declared subscription for a reconciler (an agent that reads the whole state and acts on what it finds, such as a
board's dispatcher) has three more settings:
- `coalesce`: while one of its runs waits to start, an event it matches starts no other; the waiting run sees that
  change too.
- `any_tenant`: it hears the events of every tenant, and its runs still run in its own (`tenant_id`).
- `acting_for`: the platform identity its runs act for (`platform:<id>`), in place of `platform:events`, so the policy
  and `APS_ANY_TENANT` can name it alone.

`match` takes dotted keys into nested fields: `{"metadata.board": "dispatch"}`. A run's end (`runs.<status>`) carries
the run's `metadata`, which a caller sets (an A2A message's `run_metadata`), so a subscription can follow the runs it
started and no others.
"""

import asyncio
import hashlib
import json
import logging
import re
import time
import uuid
from collections import OrderedDict, deque
from dataclasses import dataclass
from datetime import UTC, datetime

from .identity import Caller, tenant_id

log = logging.getLogger(__name__)

SUBSCRIPTIONS = ("aps", "subscriptions")
EVENTS = "platform:events"
DURABLE = "aps-deliveries"
TOKEN = re.compile(r"[A-Za-z0-9_-]{1,64}")
MAX_DELIVER = 5
MAX_HOPS = 10
HANDLED = 10_000
DECLARED = ("tenant_id", "agent_id", "pattern", "match", "input", "concurrency", "coalesce", "any_tenant", "acting_for",
            "note")
PLATFORM = re.compile(r"platform:[A-Za-z0-9_-]{1,64}")
DELIVERIES = uuid.UUID("5d1c3a52-8e2b-4f0a-9c6e-3b7a1f0d2e94")  # the namespace of delivery threads' ids


def tokens(name, *, wildcards=False):
    """`name` as subject tokens, checked: letters, digits, `_` and `-`; with `wildcards`, `*` too, and `>` last."""
    parts = name.split(".") if isinstance(name, str) else []
    if not parts or len(parts) > 16:
        raise ValueError(f"{name!r}: dot-separated names of letters, digits, _ and -")
    for i, part in enumerate(parts):
        wild = wildcards and (part == "*" or (part == ">" and i == len(parts) - 1))
        if not wild and not TOKEN.fullmatch(part):
            raise ValueError(f"{name!r}: dot-separated names of letters, digits, _ and -"
                             + (", with * for one and > for the rest" if wildcards else ""))
    return parts


def matches(pattern, name):
    """Whether `name` (`<source>.<kind>`) is one `pattern` names, with NATS's `*` and `>`."""
    want, have = pattern.split("."), name.split(".")
    for i, part in enumerate(want):
        if part == ">":
            return len(have) > i
        if i >= len(have) or (part != "*" and part != have[i]):
            return False
    return len(want) == len(have)


def field(data, key):
    """`data`'s field `key`; a dotted key (`metadata.board`) reaches into nested objects. None when it has none."""
    if isinstance(data, dict) and key in data:
        return data[key]
    for part in key.split("."):
        if not isinstance(data, dict) or part not in data:
            return None
        data = data[part]
    return data


def contains(data, match):
    """Whether `data` has every field `match` names, with its value (`field`: a dotted key reaches nested objects)."""
    return all(isinstance(data, dict) and field(data, key) == value for key, value in (match or {}).items())


def declared(raw, default_tenant):
    """The subscriptions `APS_SUBSCRIPTIONS` declares (a JSON list), checked, as the records `deliver` reads."""
    entries = json.loads(raw or "[]")
    if not isinstance(entries, list):
        raise TypeError("APS_SUBSCRIPTIONS is a JSON list of subscriptions")
    found = []
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) - set(DECLARED):
            raise ValueError("a subscription has agent_id and pattern, and optionally tenant_id, match, input, "
                             "concurrency and note")
        agent, pattern = entry.get("agent_id"), entry.get("pattern")
        if not isinstance(agent, str) or not agent:
            raise ValueError("a subscription names its agent: agent_id")
        tokens(pattern, wildcards=True)
        for flag in ("coalesce", "any_tenant"):
            if not isinstance(entry.get(flag, False), bool):
                raise TypeError(f"subscription {agent} {pattern}: {flag} is true or false")
        acting_for = entry.get("acting_for")
        if acting_for is not None and not (isinstance(acting_for, str) and PLATFORM.fullmatch(acting_for)):
            raise ValueError(f"subscription {agent} {pattern}: acting_for is a platform identity, platform:<id>")
        match, given, limit = entry.get("match") or {}, entry.get("input") or {}, entry.get("concurrency")
        if not isinstance(match, dict):
            raise TypeError(f"subscription {agent} {pattern}: match is an object, the fields an event's data has")
        if not isinstance(given, dict) or "messages" in given:
            raise TypeError(f"subscription {agent} {pattern}: input is the run's input besides its messages "
                            "(the event is its message)")
        if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
            raise ValueError(f"subscription {agent} {pattern}: concurrency is a positive whole number")
        tenant = tenant_id(entry.get("tenant_id") or default_tenant)
        any_tenant = entry.get("any_tenant", False)
        identity = [tenant, agent, pattern, match, given] + ([any_tenant, acting_for] if any_tenant or acting_for else [])
        digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode())
        found.append({"id": "decl-" + digest.hexdigest()[:12], "tenant": tenant, "agent_id": agent,
                      "pattern": pattern, "match": match, "input": given, "concurrency": limit,
                      "coalesce": entry.get("coalesce", False), "any_tenant": any_tenant, "thread_id": None,
                      "user_id": acting_for, "acting_type": "Platform" if acting_for else None,
                      "note": str(entry.get("note") or "")[:200], "declared": True})
    return found


def delivery_thread(e, sub):
    """The thread a subscription that wakes none runs an event on: one per event and subscription."""
    return str(uuid.uuid5(DELIVERIES, f"{e['tenant']}/{e['id']}/{sub['id']}"))


def event(tenant, source, kind, data, *, origin=None, id=None, at=None, expires=None):
    """An event, checked: its tenant, source and kind are subject tokens; `data` is an object; `expires`, when given,
    is a moment with its offset (ISO 8601), kept in UTC."""
    tokens(tenant)
    tokens(source)
    tokens(kind)
    if not isinstance(data, dict):
        raise TypeError("an event's data is an object")
    return {"id": id or str(uuid.uuid4()), "tenant": tenant, "source": source, "kind": kind,
            "at": at or datetime.now(UTC).isoformat(), "data": data, **({"origin": origin} if origin else {}),
            **({"expires": moment(expires)} if expires is not None else {})}


def moment(value):
    """An ISO 8601 moment with its offset, as UTC's isoformat; a non-string is a TypeError, anything else a ValueError."""
    if not isinstance(value, str):
        raise TypeError("an event's expires is an ISO 8601 moment with its offset")
    try:
        when = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f"an event's expires is an ISO 8601 moment with its offset, not {value[:40]!r}") from None
    if when.tzinfo is None:
        raise ValueError(f"an event's expires names its offset (Z or +00:00): {value[:40]!r}")
    return when.astimezone(UTC).isoformat()


def subject(prefix, e):
    return f"{prefix}.events.{e['tenant']}.{e['source']}.{e['kind']}"


# The NATS client gives up after `max_reconnect_attempts` (60, about two minutes) and stays closed for good; the
# consumers that retry on it ("the consumer stopped; starting it again") then fail on `ConnectionClosedError` until the
# process restarts. A node that hosts a NATS server went down for 9.5 hours (spark2, 2026-10-16 00:14 EDT): the agent
# server ran on, every event, queue and push failed for the rest of that time, and every research run ended on it. So the
# server keeps reconnecting for as long as it runs.
RECONNECT = {"max_reconnect_attempts": -1, "reconnect_time_wait": 2}


class JetStreamBus:
    """Events on a JetStream stream: publish, read back, and consume once per server."""

    def __init__(self, nc, prefix, *, max_age_days=14, replicas=1):
        tokens(prefix)
        self.nc, self.js, self.prefix = nc, nc.jetstream(), prefix
        self.stream = prefix.replace(".", "-") + "-events"
        self.max_age, self.replicas = max_age_days * 86400, replicas

    @classmethod
    async def connect(cls, url, *, user=None, password=None, prefix="hx.dev", max_age_days=14, replicas=1):
        import nats

        nc = await nats.connect(url, user=user, password=password, name="agent-protocol", **RECONNECT)
        bus = cls(nc, prefix, max_age_days=max_age_days, replicas=replicas)
        await bus.ensure()
        return bus

    async def ensure(self):
        """The stream, made or brought to this configuration."""
        from nats.js.api import StorageType, StreamConfig
        from nats.js.errors import NotFoundError

        config = StreamConfig(name=self.stream, subjects=[f"{self.prefix}.events.>"], max_age=self.max_age,
                              storage=StorageType.FILE, num_replicas=self.replicas, duplicate_window=120)
        try:
            await self.js.stream_info(self.stream)
        except NotFoundError:
            await self.js.add_stream(config)
        else:
            await self.js.update_stream(config)

    async def publish(self, e):
        ack = await self.js.publish(subject(self.prefix, e), json.dumps(e).encode(), headers={"Nats-Msg-Id": e["id"]})
        return {"id": e["id"], "subject": subject(self.prefix, e), "seq": ack.seq, "duplicate": bool(ack.duplicate)}

    async def recent(self, tenant, pattern, limit=10, *, days=7):
        """The latest `limit` events in `tenant` that `pattern` names, oldest first, from the last `days`."""
        from nats.errors import TimeoutError as Quiet
        from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

        start = datetime.fromtimestamp(time.time() - days * 86400, UTC).isoformat()
        sub = await self.js.pull_subscribe(
            f"{self.prefix}.events.{tenant}.{pattern}", stream=self.stream,
            config=ConsumerConfig(deliver_policy=DeliverPolicy.BY_START_TIME, opt_start_time=start,
                                  ack_policy=AckPolicy.NONE, inactive_threshold=30))
        found = deque(maxlen=limit)
        try:
            for _ in range(100):  # at most 10,000 read
                try:
                    batch = await sub.fetch(100, timeout=0.5)
                except Quiet:
                    break
                found.extend(json.loads(m.data) for m in batch)
                if batch[-1].metadata.num_pending == 0:
                    break
        finally:
            await sub.unsubscribe()
        return list(found)

    async def consume(self, handle, *, retry_after=10):
        """Hand every new event to `handle`, once across the server's replicas (the durable `aps-deliveries`, which
        keeps its place while the server is down); an event `handle` raises on comes back `retry_after` seconds
        later, up to `MAX_DELIVER` times."""
        from nats.errors import TimeoutError as Quiet
        from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

        sub = await self.js.pull_subscribe(
            f"{self.prefix}.events.>", durable=DURABLE, stream=self.stream,
            config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.NEW,
                                  max_deliver=MAX_DELIVER, ack_wait=60))
        try:
            while True:
                try:
                    batch = await sub.fetch(10, timeout=5)
                except Quiet:
                    continue
                for message in batch:
                    try:
                        await handle(json.loads(message.data))
                    except Exception:  # the event comes back; the consumer keeps going
                        log.exception("event %s: delivery failed", message.subject)
                        await message.nak(delay=retry_after)
                    else:
                        await message.ack()
        finally:
            await sub.unsubscribe()  # the inbox; the durable stays, at its place

    async def close(self):
        await self.nc.drain()


class MemoryBus:
    """The same, in this process: for tests, and a server run without NATS."""

    def __init__(self, prefix="hx.dev"):
        self.prefix, self.events, self.queue = prefix, [], asyncio.Queue()

    async def publish(self, e):
        duplicate = any(kept["id"] == e["id"] for kept in self.events)
        if not duplicate:
            self.events.append(e)
            self.queue.put_nowait(e)
        return {"id": e["id"], "subject": subject(self.prefix, e), "seq": len(self.events), "duplicate": duplicate}

    async def recent(self, tenant, pattern, limit=10, *, days=7):
        found = [e for e in self.events if e["tenant"] == tenant and matches(pattern, f"{e['source']}.{e['kind']}")]
        return found[-limit:]

    async def consume(self, handle, *, retry_after=0):
        while True:
            e = await self.queue.get()
            for _ in range(MAX_DELIVER):
                try:
                    await handle(e)
                    break
                except Exception:
                    log.exception("event %s: delivery failed", e["id"])

    async def close(self):
        pass


@dataclass(frozen=True)
class Config:
    url: str
    user: str | None = None
    password: str | None = None
    prefix: str = "hx.dev"
    max_age_days: float = 14
    replicas: int = 1

    @classmethod
    def from_env(cls, env):
        """The events configuration `APS_NATS_URL` and its neighbours give; None without it."""
        if not env.get("APS_NATS_URL"):
            return None
        prefix = env.get("APS_EVENTS_PREFIX") or "hx.dev"
        tokens(prefix)
        return cls(env["APS_NATS_URL"], env.get("APS_NATS_USER") or None, env.get("APS_NATS_PASSWORD") or None,
                   prefix, float(env.get("APS_EVENTS_MAX_AGE_DAYS") or 14), int(env.get("APS_EVENTS_REPLICAS") or 1))

    async def bus(self):
        return await JetStreamBus.connect(self.url, user=self.user, password=self.password, prefix=self.prefix,
                                          max_age_days=self.max_age_days, replicas=self.replicas)


class Events:
    """The server's events: its bus, and the subscriptions it keeps in the store."""

    def __init__(self, bus, store, declared=()):
        self.bus, self.store, self.declared = bus, store, list(declared)
        self.handled = OrderedDict()  # (event, subscription) pairs delivered lately, so a redelivery skips them

    async def publish(self, e):
        return await self.bus.publish(e)

    async def ended(self, run):
        """A run's end, as `runs.<status>` in its tenant; never fails the run."""
        try:
            agent = run.agent_id.partition("@")[0]
            await self.publish(event(
                run.subject.tenant_id, "runs", run.status,
                {"run_id": run.run_id, "thread_id": run.thread_id, "agent_id": run.agent_id, "status": run.status,
                 **({"error": run.error} if run.error else {}),
                 **({"usage": run.usage} if run.usage else {}),
                 **({"metadata": dict(run.metadata)} if run.metadata else {})},
                origin=origin_of(agent, run.thread_id, run.run_id, hops_of(run.metadata))))
        except Exception:
            log.exception("run %s: could not publish its end", run.run_id)

    def handle(self, caller, agent_id, thread_id, run_id, metadata=None):
        """What a run reaches events through (`aps_events` in its config); `metadata` is the run's."""
        return RunEvents(self, caller, agent_id.partition("@")[0], thread_id, run_id, hops_of(metadata))

    async def subscriptions(self, tenant, agent_id=None):
        """The subscriptions a tenant's events reach: its agents' (the store's), and the server's own (`declared`) in
        that tenant or listening in every tenant (`any_tenant`)."""
        items = await self.store.asearch((*SUBSCRIPTIONS, tenant), limit=10_000)
        found = [i.value for i in items] + [s for s in self.declared if s["tenant"] == tenant or s.get("any_tenant")]
        return [s for s in found if agent_id is None or s.get("agent_id") == agent_id]

    def _remember(self, e, sub):
        self.handled[e["id"], sub["id"]] = True
        while len(self.handled) > HANDLED:
            self.handled.popitem(last=False)

    @staticmethod
    def started(registry, e, sub, tenant=None):
        """The run `e` already started for `sub` (in `tenant`, the event's by default), in this process or an earlier
        one; None when it started none."""
        tenant = tenant or e["tenant"]
        return next((r for r in registry.runs.records.values()
                     if r.metadata.get("event_id") == e["id"] and r.metadata.get("subscription_id") == sub["id"]
                     and r.subject is not None and r.subject.tenant_id == tenant), None)

    @staticmethod
    def waiting(registry, sub, tenant):
        """A run of `sub` in `tenant` that hasn't started yet, if there is one: a coalescing subscription's next run
        would only repeat it."""
        return next((r for r in registry.runs.records.values()
                     if r.metadata.get("subscription_id") == sub["id"] and r.status == "pending" and r.task is not None
                     and r.subject is not None and r.subject.tenant_id == tenant), None)

    async def deliver(self, registry, e):
        """Start a run for each subscription in the event's tenant that it matches, unless the event started one
        for it already; returns the runs it started.

        A run the server refuses (the agent is gone, the policy forbids it) is logged and not tried again. Any
        other failure raises once the other subscriptions have their runs, so the event comes back, and only the
        subscriptions still without a run get one; so does a server that is stopping, for the next one to deliver."""
        from .registry import Problem

        name, origin, started, failed = f"{e['source']}.{e['kind']}", e.get("origin") or {}, [], None
        hops = hops_of({"event_hops": origin.get("hops")})
        if hops >= MAX_HOPS:
            log.warning("event %s: %d runs woke each other in a row; it wakes no more", e["id"], hops)
            return started
        for sub in await self.subscriptions(e["tenant"]):
            if not matches(sub["pattern"], name) or not contains(e.get("data"), sub.get("match")):
                continue
            if origin.get("agent_id") == sub["agent_id"]:
                continue  # an agent's own events never wake it
            if (e["id"], sub["id"]) in self.handled:
                continue
            home = sub["tenant"] if sub.get("any_tenant") else e["tenant"]  # where its run runs
            if self.started(registry, e, sub, home) is not None:  # delivered again: its run exists
                self._remember(e, sub)
                continue
            if sub.get("coalesce") and self.waiting(registry, sub, home) is not None:
                self._remember(e, sub)  # a run of its that hasn't started yet sees this too
                continue
            thread = registry.threads.records.get(sub.get("thread_id") or "")
            body = {"agent_id": sub["agent_id"],
                    "metadata": {"event_id": e["id"], "subscription_id": sub["id"], "event_hops": hops + 1},
                    "input": {**(sub.get("input") or {}),
                              "messages": [{"role": "user", "content": delivered(sub, e)}]}}
            if thread is not None and thread.status != "interrupted":
                body.update(thread_id=thread.thread_id, multitask_strategy="enqueue")
            else:
                body.update(thread_id=delivery_thread(e, sub), if_not_exists="create")
            gate = ({"key": f"subscription:{home}:{sub['id']}", "limit": sub["concurrency"]}
                    if sub.get("concurrency") else None)
            try:
                started.append(await registry.runs.start(body, caller(home, sub), event=e, gate=gate))
            except Problem as problem:
                if problem.status == 503:  # the server is stopping: the event comes back to the next one
                    failed = problem
                    continue
                log.warning("subscription %s: event %s started no run: %s", sub["id"], e["id"], problem)
            except Exception as exc:  # noqa: BLE001 - it may pass: raised once the others have their runs
                failed = exc
                continue
            self._remember(e, sub)
        if failed is not None:
            raise failed
        return started

    async def keep(self, registry, *, again_after=5):
        """Deliver events until cancelled; a consumer that stops (NATS went away) starts again."""
        while True:
            try:
                await self.bus.consume(lambda e: self.deliver(registry, e))
            except Exception:
                log.exception("events: the consumer stopped; starting it again in %ss", again_after)
                await asyncio.sleep(again_after)


def caller(tenant, sub):
    """Whom a delivered run is for: the platform's `events`, acting for whoever's run subscribed."""
    acting_for = sub.get("user_id") or EVENTS
    acting_type = sub.get("acting_type") or ("Platform" if acting_for.startswith("platform:") else "Person")
    return Caller("platform", EVENTS, tenant, acting_for, acting_type, display_name="events")


def hops_of(metadata):
    """How many runs, each woken by the last one's event, led to a run (its metadata's `event_hops`)."""
    try:
        return max(0, int((metadata or {}).get("event_hops") or 0))
    except (TypeError, ValueError):
        return 0


def origin_of(agent_id, thread_id, run_id, hops, in_reply_to=None):
    return {"agent_id": agent_id, "thread_id": thread_id, "run_id": run_id, **({"hops": hops} if hops else {}),
            **({"in_reply_to": in_reply_to} if in_reply_to else {})}


def delivered(sub, e):
    """The message a delivered run starts with: what matched, and the event."""
    note = f" ({sub['note']})" if sub.get("note") else ""
    return (f"Event {e['id']} matched your subscription {sub['id']} to {sub['pattern']}{note}. Handle it, and when "
            f"you report on it, name it as in_reply_to.\n\n```json\n{json.dumps(e, indent=1)}\n```")


class RunEvents:
    """A run's handle on events, in its tenant and as its agent: what agent-harness's event tools call."""

    def __init__(self, events, caller_, agent_id, thread_id, run_id, hops=0):
        self.events, self.caller, self.agent_id = events, caller_, agent_id
        self.thread_id, self.run_id, self.hops = thread_id, run_id, hops

    @property
    def tenant(self):
        return self.caller.tenant_id

    async def publish(self, kind, data, *, in_reply_to=None):
        """Publish `agent.<agent_id>.<kind>` in the run's tenant; returns `{id, subject, seq, duplicate}`."""
        tokens(kind)
        origin = origin_of(self.agent_id, self.thread_id, self.run_id, self.hops, in_reply_to)
        return await self.events.publish(event(self.tenant, "agent", f"{self.agent_id}.{kind}", data, origin=origin))

    async def subscribe(self, pattern, *, match=None, wake=True, note=""):
        """Subscribe the agent to `pattern` (over `<source>.<kind>`), waking this thread unless `wake` is False;
        returns the subscription."""
        tokens(pattern, wildcards=True)
        if match is not None and not isinstance(match, dict):
            raise TypeError("match is an object: the fields an event's data must have")
        sub = {"id": "sub-" + uuid.uuid4().hex[:12], "agent_id": self.agent_id, "pattern": pattern,
               "match": match or {}, "thread_id": self.thread_id if wake else None,
               "user_id": self.caller.acting_for, "acting_type": self.caller.acting_type, "note": str(note or "")[:200],
               "created_at": datetime.now(UTC).isoformat(), "created_by_run": self.run_id}
        await self.events.store.aput((*SUBSCRIPTIONS, self.tenant), sub["id"], sub, index=False)
        return sub

    async def unsubscribe(self, subscription_id):
        """Drop one of this agent's subscriptions; whether there was one."""
        item = await self.events.store.aget((*SUBSCRIPTIONS, self.tenant), subscription_id)
        if item is None or item.value.get("agent_id") != self.agent_id:
            return False
        await self.events.store.adelete((*SUBSCRIPTIONS, self.tenant), subscription_id)
        return True

    async def subscriptions(self):
        return await self.events.subscriptions(self.tenant, self.agent_id)

    async def recent(self, pattern, limit=10):
        tokens(pattern, wildcards=True)
        return await self.events.bus.recent(self.tenant, pattern, max(1, min(int(limit), 50)))
