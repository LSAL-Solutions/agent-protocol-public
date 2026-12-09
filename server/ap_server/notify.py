"""Events from the server's own database: what an application that keeps its data beside the server's announces with
Postgres `NOTIFY`, published as events, so a subscription acts on a change as it happens rather than on a schedule.

    APS_DATABASE_EVENTS='{"work_board": {"tenant": "estate-internal", "source": "board"}}'

The server listens on each channel in `APS_DATABASE` (the database its checkpointer and store use). A notification's
payload is a JSON object: its `kind` (a dotted name, else `changed`) and its `id` (else a new one) name the event,
and the rest is its data; a payload that isn't an object is `{"payload": <text>}`. Each becomes `<source>.<kind>` in
the channel's tenant.

`NOTIFY` keeps nothing for a listener that isn't there: a change made while the server is down, or between a lost
connection and the next, is never announced. So each time the server (re)connects and listens, it publishes
`<source>.listening` for each channel, and a subscriber that reconciles (reads the whole state and acts on what it
finds) subscribes to that too, catching up on whatever changed meanwhile.
"""

import asyncio
import json
import logging
import uuid

from . import events
from .identity import tenant_id

log = logging.getLogger(__name__)
LISTENING = "listening"


def channels(raw):
    """The channels `APS_DATABASE_EVENTS` names (a JSON object), checked: channel -> (tenant, source)."""
    found = json.loads(raw or "{}")
    if not isinstance(found, dict):
        raise TypeError("APS_DATABASE_EVENTS is a JSON object: channel -> {tenant, source}")
    checked = {}
    for channel, spec in found.items():
        if not isinstance(channel, str) or not events.TOKEN.fullmatch(channel):
            raise ValueError(f"{channel!r}: a channel is letters, digits, _ and -")
        if not isinstance(spec, dict) or set(spec) != {"tenant", "source"}:
            raise ValueError(f"channel {channel}: {{tenant, source}}")
        events.tokens(spec["source"])
        if spec["source"] in ("runs", "agent"):
            raise ValueError(f"channel {channel}: {spec['source']} is a source the server itself speaks for")
        checked[channel] = (tenant_id(spec["tenant"]), spec["source"])
    return checked


def as_event(tenant, source, payload):
    """A notification's payload as an event (module docstring)."""
    try:
        data = json.loads(payload) if payload else {}
    except ValueError:
        data = {"payload": payload}
    if not isinstance(data, dict):
        data = {"payload": payload}
    kind, id_ = data.pop("kind", None) or "changed", data.pop("id", None)
    return events.event(tenant, source, kind, data, id=str(id_) if id_ else None)


class DatabaseEvents:
    """Listens on the channels, publishing each notification on `bus` (module docstring)."""

    def __init__(self, dsn, found, bus):
        self.dsn, self.channels, self.bus = dsn, found, bus

    async def announce(self, channel, payload):
        tenant, source = self.channels[channel]
        try:
            e = as_event(tenant, source, payload)
        except (ValueError, TypeError) as exc:
            log.warning("database events: %s sent what isn't an event (%s): %.200s", channel, exc, payload)
            return None
        return await self.bus.publish(e)

    async def listening(self):
        """`<source>.listening` for each channel: the server is listening (again), whatever changed before."""
        for tenant, source in dict.fromkeys(self.channels.values()):
            await self.bus.publish(events.event(tenant, source, LISTENING, {}, id=f"{source}-{uuid.uuid4()}"))

    async def keep(self, *, again_after=5):
        """Listen until cancelled; a lost connection is made again, and announced again (`listening`)."""
        import psycopg
        from psycopg import sql

        while True:
            try:
                async with await psycopg.AsyncConnection.connect(self.dsn, autocommit=True) as conn:
                    for channel in self.channels:
                        await conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(channel)))
                    await self.listening()
                    async for note in conn.notifies():
                        await self.announce(note.channel, note.payload)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("database events: listening stopped; listening again in %ss", again_after)
                await asyncio.sleep(again_after)
