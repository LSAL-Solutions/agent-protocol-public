"""The run queue: every run waits its turn on JetStream before it starts, and the server feeds each model only the
runs its inference server has room for, so a burst of work queues instead of jamming the models.

- **Lanes.** A run is `live` (someone is waiting: a person, a platform, an event) or `loop` (it acts for
  `platform:loop`: an `APS_LOOPS` loop's runs, and every run they start, members and evaluations alike, since a
  member acts for whoever its leader acts for). For each model, live runs go first; a loop run starts only when no
  live run waits for that model. A loop's work that a live run starts acts for that run's caller, so it is live.
- **Rooms.** The agent source says which model an agent calls (`arm(metadata)`, its `model` by default) and how many
  rooms that model's server has free now (`rooms(arm)`). agent-harness reads them from vLLM itself: its configured
  `--max-num-seqs` less the requests it is running and holding, so the feed follows each server's own
  configuration with no number written here. A source without `rooms` has room for every run, and an agent that
  calls no model starts at once.
- **Fed as rooms free, in parallel.** For each model, the dispatcher lets in as many waiting runs as it has free
  rooms, all at once, and lets the next one in as soon as a room frees: live runs first, and loop runs only into
  rooms no live run is waiting for. A run it lets in holds its room until its first model call reaches the server
  (or it ends), so a burst never takes more rooms than there are.
- **Runs events start, capped per model** (`APS_QUEUE_EVENT_RUNS`, `{"<model>": <runs>}`). A burst of events (a
  webhook per pull request, a report per game) starts its runs all at once, and each one lives in the server until
  it ends, though it holds a room only until its first model call. For a model the setting names, the runs events
  start take turns on its cap, held from before their turn for a room until they end; the runs people, platforms
  and loops start, and the members any run starts, never wait on it, so a person's call keeps the model's other
  rooms and a leader never waits on a cap its own members need.
- **JetStream.** A queued run is a message on `<prefix>.queue.<lane>.<model>` in the work-queue stream
  `<prefix>-queue`, its message id the run's id, and a durable consumer per lane and model takes them in order.
  The message is acked when its run starts; one whose run already started, ended or is gone is dropped. A restart
  queues again the runs it stopped (`Registry.load`), and they start as their turn and their model's room allow.
- **What a waiting run shows.** It stays `pending`, with `queue`: its lane, its model, its place among the runs
  waiting for that model (1: next), and since when. The runs API, A2A tasks and a leader's checks on its members
  report it, so an agent knows its work is queued, not stuck.

Without NATS (`APS_NATS_URL`) the queue is kept in the process (`MemoryQueue`): the same order and room, not durable.
"""

import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass, field

log = logging.getLogger(__name__)

LIVE, LOOP = "live", "loop"
LANES = (LIVE, LOOP)
LOOPER = "platform:loop"     # the caller APS_LOOPS runs act for (`loops.py`)
POLL_SECONDS = 1.0           # how often a model's room is looked at while runs wait for it
EVENT_RUNS = "APS_QUEUE_EVENT_RUNS"


def event_runs(raw):
    """`APS_QUEUE_EVENT_RUNS` read: `{"<model>": <runs>}`, how many runs events start may run on each model at once."""
    value = json.loads(raw or "{}")
    if not isinstance(value, dict) or not all(
            isinstance(model, str) and type(runs) is int and runs >= 1 for model, runs in value.items()):
        raise ValueError(f'{EVENT_RUNS} is {{"<model>": <runs, at least 1>}}')
    return value


def lane_of(run):
    """`loop` for a run that acts for a loop (a loop's run, or one its runs started), else `live`."""
    subject = getattr(run, "subject", None)
    return LOOP if subject is not None and getattr(subject, "acting_for", None) == LOOPER else LIVE


def token(arm):
    """A model's name as one subject token (`qwen3.8-27b` -> `qwen3_8-27b`)."""
    return re.sub(r"[^A-Za-z0-9_-]", "_", arm) or "_"


class JetStreamQueue:
    """Queued runs on JetStream: `<prefix>.queue.<lane>.<model>` in the work-queue stream `<prefix>-queue`."""

    def __init__(self, nc, prefix, *, replicas=1):
        self.nc, self.js, self.prefix = nc, nc.jetstream(), prefix
        self.stream = prefix.replace(".", "-") + "-queue"
        self.replicas, self.subs = replicas, {}

    @classmethod
    async def connect(cls, url, *, user=None, password=None, prefix="hx.dev", replicas=1):
        import nats

        from .events import RECONNECT

        nc = await nats.connect(url, user=user, password=password, name="agent-protocol-queue", **RECONNECT)
        queue = cls(nc, prefix, replicas=replicas)
        await queue.ensure()
        return queue

    async def ensure(self):
        from nats.js.api import RetentionPolicy, StorageType, StreamConfig
        from nats.js.errors import NotFoundError

        config = StreamConfig(name=self.stream, subjects=[f"{self.prefix}.queue.>"], retention=RetentionPolicy.WORK_QUEUE,
                              storage=StorageType.FILE, num_replicas=self.replicas, duplicate_window=120)
        try:
            await self.js.stream_info(self.stream)
        except NotFoundError:
            await self.js.add_stream(config)
        else:
            await self.js.update_stream(config)

    def subject(self, lane, arm):
        return f"{self.prefix}.queue.{lane}.{token(arm)}"

    async def put(self, lane, arm, run_id):
        await self.js.publish(self.subject(lane, arm), json.dumps({"run_id": run_id, "arm": arm}).encode(),
                              headers={"Nats-Msg-Id": run_id})

    async def take(self, lane, arm):
        """The next queued run's id for `lane` and `arm`, its message acked; None when none waits."""
        from nats.errors import TimeoutError as Quiet
        from nats.js.api import AckPolicy, ConsumerConfig

        key = (lane, token(arm))
        if key not in self.subs:
            self.subs[key] = await self.js.pull_subscribe(
                self.subject(lane, arm), durable=f"aps-queue-{lane}-{token(arm)}", stream=self.stream,
                config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, ack_wait=60, max_ack_pending=1))
        try:
            [message] = await self.subs[key].fetch(1, timeout=0.2)
        except Quiet:
            return None
        await message.ack()
        return json.loads(message.data)["run_id"]

    async def close(self):
        for sub in self.subs.values():
            await sub.unsubscribe()
        await self.nc.drain()


class MemoryQueue:
    """The same, in this process: for tests, and a server run without NATS."""

    def __init__(self):
        self.queued = {}

    async def put(self, lane, arm, run_id):
        waiting = self.queued.setdefault((lane, token(arm)), [])
        if run_id not in waiting:
            waiting.append(run_id)

    async def take(self, lane, arm):
        waiting = self.queued.get((lane, token(arm))) or []
        return waiting.pop(0) if waiting else None

    async def close(self):
        pass


@dataclass
class Waiting:
    future: asyncio.Future
    lane: str
    arm: str
    since: float = field(default_factory=time.time)


class Dispatcher:
    """Starts queued runs: for each model, as many as its server has free rooms, live before loop, in parallel."""

    def __init__(self, queue, rooms=None, *, poll=POLL_SECONDS, event_runs=None):
        """`queue`: a `JetStreamQueue` or `MemoryQueue`. `rooms`: an async callable, model -> how many requests its
        server takes now (every waiting run, when None). `event_runs`: `{model: runs}`, the cap on the runs events
        start on that model (`APS_QUEUE_EVENT_RUNS`)."""
        self.queue, self.rooms, self.poll = queue, rooms, poll
        self.waiting = {}   # run id -> Waiting
        self.warming = {}   # model -> runs let in that haven't reached its server yet (`admit`'s `reached`)
        self.feeds = {}     # model -> its feed task
        self.event_runs = dict(event_runs or {})
        self.caps = {}      # model -> the semaphore its event runs take turns on
        self.held = {}      # run id -> Waiting: an event's run waiting for its model's cap
        self.holding = {}   # run id -> the cap it holds until it ends (`done`)

    def position(self, run_id):
        """The run's place among the runs waiting for its model (1: next), live before loop, oldest first; a run
        waiting for its model's cap comes after every run waiting for a room, oldest first."""
        mine = self.waiting.get(run_id)
        if mine is not None:
            ahead = [w for w in self.waiting.values() if w.arm == mine.arm and
                     (LANES.index(w.lane), w.since) < (LANES.index(mine.lane), mine.since)]
            return len(ahead) + 1
        mine = self.held.get(run_id)
        if mine is None:
            return None
        rooms = [w for w in self.waiting.values() if w.arm == mine.arm]
        capped = [w for w in self.held.values() if w.arm == mine.arm and w.since < mine.since]
        return len(rooms) + len(capped) + 1

    def view(self, run_id):
        """What a waiting run shows (`queue`), or None for a run that isn't waiting; one waiting for its model's cap
        names the cap."""
        mine = self.waiting.get(run_id) or self.held.get(run_id)
        if mine is None:
            return None
        shown = {"lane": mine.lane, "model": mine.arm, "position": self.position(run_id),
                 "since": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(mine.since))}
        if run_id in self.held:
            shown["cap"] = self.event_runs[mine.arm]
        return shown

    def _cap(self, run, arm):
        """The cap `run` takes its turn on: its model's, for a run an event started (`event_runs`); else None."""
        if getattr(run, "event", None) is None or arm not in self.event_runs:
            return None
        if arm not in self.caps:
            self.caps[arm] = asyncio.Semaphore(self.event_runs[arm])
        return self.caps[arm]

    def done(self, run):
        """`run` ended: the cap it held lets the next of its model's event runs in."""
        cap = self.holding.pop(run.run_id, None)
        if cap is not None:
            cap.release()

    async def admit(self, run, arm, reached):
        """Wait for `run`'s turn on `arm`; None (a run whose agent calls no model) starts at once. `reached` is an
        `asyncio.Event` the run sets at its first model call, and at its end: until then it holds its room."""
        if arm is None:
            return
        lane = lane_of(run)
        cap = self._cap(run, arm)
        if cap is not None:   # an event's run: its turn on its model's cap first, held until it ends (`done`)
            self.held[run.run_id] = Waiting(asyncio.get_running_loop().create_future(), lane, arm)
            try:
                await cap.acquire()
            finally:
                self.held.pop(run.run_id, None)
            self.holding[run.run_id] = cap
        waiting = Waiting(asyncio.get_running_loop().create_future(), lane, arm)
        self.waiting[run.run_id] = waiting
        try:
            await self.queue.put(lane, arm, run.run_id)
            self._feed(arm)
            await waiting.future
        finally:
            self.waiting.pop(run.run_id, None)
        self.warming[arm] = self.warming.get(arm, 0) + 1
        asyncio.get_running_loop().create_task(self._warmed(arm, reached))

    async def _warmed(self, arm, reached):
        try:
            await reached.wait()
        finally:
            self.warming[arm] = max(0, self.warming.get(arm, 0) - 1)

    def _feed(self, arm):
        task = self.feeds.get(arm)
        if task is None or task.done():
            self.feeds[arm] = asyncio.create_task(self._serve(arm), name=f"queue:{arm}")

    async def _free(self, arm):
        """The rooms `arm`'s server has for runs waiting here: its own free rooms, less the runs let in that haven't
        reached it yet. Every waiting run, without a `rooms` source; none, when its server can't say."""
        if self.rooms is None:
            return len(self.waiting)
        try:
            free = int(await self.rooms(arm))
        except Exception:   # a server that can't say: its runs wait, and the feed asks again
            log.warning("queue: no word from %s's server; its runs wait", arm, exc_info=True)
            return 0
        return max(0, free - self.warming.get(arm, 0))

    async def _let_in(self, lane, arm, limit):
        """Let in up to `limit` runs waiting in `lane` for `arm`, in order; returns how many went in."""
        let_in = 0
        while let_in < limit and (run_id := await self.queue.take(lane, arm)) is not None:
            waiting = self.waiting.get(run_id)
            if waiting is not None and not waiting.future.done():   # else started or gone: dropped
                waiting.future.set_result(None)
                let_in += 1
        return let_in

    async def _serve(self, arm):
        """While runs wait for `arm`: fill its free rooms, live runs first, then loop runs into what is left."""
        while any(w.arm == arm for w in self.waiting.values()):
            free = await self._free(arm)
            if free > 0:
                free -= await self._let_in(LIVE, arm, free)
                if free > 0 and not any(w.arm == arm and w.lane == LIVE and not w.future.done()
                                        for w in self.waiting.values()):
                    await self._let_in(LOOP, arm, free)
            await asyncio.sleep(self.poll)

    async def close(self):
        for task in self.feeds.values():
            task.cancel()
        await self.queue.close()
