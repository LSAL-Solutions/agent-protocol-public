"""Events from the server's own database: a channel's notifications become events in its tenant, and each (re)connect
says the server is listening, so a reconciler catches up. The last test listens on a real Postgres: set
APS_TEST_DATABASE to a scratch database's DSN."""

import asyncio
import json
import os

import pytest

from ap_server import events, notify

pytestmark = pytest.mark.anyio
BOARD = {"work_board": ("estate-internal", "board")}


def test_the_channels_are_checked():
    assert notify.channels('{"work_board": {"tenant": "estate-internal", "source": "board"}}') == BOARD
    assert notify.channels("") == {}
    for bad in ('["work_board"]', '{"work board": {"tenant": "t", "source": "s"}}',
                '{"c": {"tenant": "t"}}', '{"c": {"tenant": "t", "source": "runs"}}',
                '{"c": {"tenant": "aps", "source": "s"}}'):
        with pytest.raises((TypeError, ValueError)):
            notify.channels(bad)


def test_a_notification_is_an_event_of_its_channel():
    e = notify.as_event("estate-internal", "board", json.dumps({"kind": "card.assigned", "card": 7, "id": "n-1"}))
    assert (e["tenant"], e["source"], e["kind"], e["id"], e["data"]) == (
        "estate-internal", "board", "card.assigned", "n-1", {"card": 7})
    assert notify.as_event("t", "board", "")["kind"] == "changed"
    assert notify.as_event("t", "board", "not json")["data"] == {"payload": "not json"}
    assert notify.as_event("t", "board", "[1, 2]")["data"] == {"payload": "[1, 2]"}
    with pytest.raises(ValueError):
        notify.as_event("t", "board", json.dumps({"kind": "card assigned"}))


async def test_announcements_and_listening_go_on_the_bus():
    bus = events.MemoryBus()
    listener = notify.DatabaseEvents("postgresql://unused", BOARD, bus)
    await listener.listening()
    await listener.announce("work_board", json.dumps({"kind": "card.assigned", "card": 7}))
    assert await listener.announce("work_board", json.dumps({"kind": "bad kind"})) is None   # dropped, logged
    assert [(e["source"], e["kind"]) for e in bus.events] == [("board", "listening"), ("board", "card.assigned")]
    assert all(e["tenant"] == "estate-internal" for e in bus.events)


DSN = os.environ.get("APS_TEST_DATABASE")


@pytest.mark.skipif(not DSN, reason="set APS_TEST_DATABASE to a scratch Postgres database")
async def test_a_real_notify_becomes_an_event():
    import psycopg

    bus = events.MemoryBus()
    listener = notify.DatabaseEvents(DSN, BOARD, bus)
    task = asyncio.create_task(listener.keep(again_after=0.1))
    try:
        for _ in range(100):
            if bus.events:
                break
            await asyncio.sleep(0.05)
        assert bus.events[0]["kind"] == "listening"
        async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as conn:
            await conn.execute("select pg_notify('work_board', %s)", (json.dumps({"kind": "card.assigned", "card": 3}),))
        for _ in range(100):
            if len(bus.events) > 1:
                break
            await asyncio.sleep(0.05)
        assert (bus.events[1]["kind"], bus.events[1]["data"]) == ("card.assigned", {"card": 3})
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
