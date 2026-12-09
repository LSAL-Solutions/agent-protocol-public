"""Events on a real JetStream: the stream, a redelivered webhook as one event, reading back, and the durable consumer
delivering each event once. Set APS_TEST_NATS_URL to a NATS server with JetStream (`nats-server -js`)."""

import asyncio
import contextlib
import os
import uuid

import pytest

from ap_server import events

pytestmark = [pytest.mark.anyio,
              pytest.mark.skipif(not os.environ.get("APS_TEST_NATS_URL"), reason="set APS_TEST_NATS_URL")]


async def test_jetstream_keeps_reads_back_and_delivers_each_event_once():
    prefix = "hx.t" + uuid.uuid4().hex[:8]
    bus = await events.JetStreamBus.connect(os.environ["APS_TEST_NATS_URL"], prefix=prefix, max_age_days=1)
    try:
        await bus.ensure()  # again: brought to the same configuration
        merge = events.event("acme", "github", "pull_request.merged", {"number": 7}, id="d-1")
        first = await bus.publish(merge)
        again = await bus.publish(merge)
        other = await bus.publish(events.event("acme", "runs", "success", {"run_id": "r1"}))
        await bus.publish(events.event("beta", "github", "pull_request.merged", {"number": 9}))
        assert first["subject"] == f"{prefix}.events.acme.github.pull_request.merged"
        assert again["duplicate"] and not first["duplicate"] and other["seq"] == first["seq"] + 1
        assert [e["id"] for e in await bus.recent("acme", "github.>")] == ["d-1"]
        assert [e["kind"] for e in await bus.recent("acme", ">", limit=5)] == ["pull_request.merged", "success"]

        seen = []

        async def handle(e):
            seen.append(e["id"])
            if e["id"] == "flaky" and seen.count("flaky") == 1:
                raise RuntimeError("the first delivery fails")

        consumer = asyncio.create_task(bus.consume(handle, retry_after=0.2))
        await asyncio.sleep(0.5)  # the durable starts at new events
        await bus.publish(events.event("acme", "github", "push", {"ref": "main"}, id="new-1"))
        await bus.publish(events.event("acme", "github", "push", {"ref": "main"}, id="flaky"))
        for _ in range(150):
            if seen.count("flaky") >= 2:
                break
            await asyncio.sleep(0.1)
        consumer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await consumer
        assert seen.count("new-1") == 1 and seen.count("flaky") == 2 and "d-1" not in seen
    finally:
        await bus.js.delete_stream(bus.stream)
        await bus.close()
