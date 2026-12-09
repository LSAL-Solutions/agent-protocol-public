"""The NATS connections never give up reconnecting (events.RECONNECT): the client's default stops after 60 tries, about
two minutes, and a closed client stays closed, so a NATS outage longer than that left the server's events, run queue and
A2A pushes failing until it was restarted (2026-10-16: a 9.5 hour outage of the node that hosts one NATS server)."""

import pytest

from ap_server import events, queue

pytestmark = pytest.mark.anyio


class Connection:
    """What `nats.connect` returns, as far as the bus and the queue use it on connect."""

    def __init__(self):
        self.js = self

    def jetstream(self):
        return self

    async def stream_info(self, *a, **k):
        return None

    async def add_stream(self, *a, **k):
        return None

    async def update_stream(self, *a, **k):
        return None


def connecting(monkeypatch):
    import nats

    seen = []

    async def connect(url, **kwargs):
        seen.append(kwargs)
        return Connection()
    monkeypatch.setattr(nats, "connect", connect)
    return seen


async def test_the_events_connection_reconnects_for_as_long_as_the_server_runs(monkeypatch):
    seen = connecting(monkeypatch)
    await events.JetStreamBus.connect("nats://nats:4222", prefix="hx.test")
    assert seen[0]["max_reconnect_attempts"] == -1 and seen[0]["reconnect_time_wait"] == 2
    assert seen[0]["name"] == "agent-protocol"


async def test_the_run_queues_connection_does_too(monkeypatch):
    seen = connecting(monkeypatch)
    await queue.JetStreamQueue.connect("nats://nats:4222", prefix="hx.test")
    assert seen[0]["max_reconnect_attempts"] == -1 and seen[0]["reconnect_time_wait"] == 2
    assert seen[0]["name"] == "agent-protocol-queue"
