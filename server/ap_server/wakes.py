"""A member's answer wakes the agent that asked for it, through A2A's push notifications.

A lead hands a member work with A2A `SendMessage`: `returnImmediately`, so the call comes back with the task at once,
and a push config naming the lead's own thread. Each run's config carries that config as `aps_push` (the server's,
never a body's): `{"url": "<APS_SELF_URL>/webhooks/a2a/<thread>", "token": ...}`, the token an HMAC of the thread
under the server's token secret, so a push can wake that thread and no other. The server takes push URLs on its own
`/webhooks/a2a/` only (the SDK's `push_url_validator`), and the push sender (`LocalPushSender`) hands each of the
member task's events straight to `Wakes.delivered`, in process, as the SDK would post them.

A task that ends (completed, failed, canceled, rejected) or waits for a person (input required) queues a run on the
lead's thread, after what runs there (`enqueue`), whose message is the member's answer, read from the member's
thread (its A2A context): the lead picks up where it was. Each task wakes the lead once per state, however often the
push comes. A run woken this way acts for whoever the lead's thread acts for, as the platform caller `a2a`.

A member run the server resumes after a restart has no SDK call waiting on it (the task store is in memory): when it
ends, `finished` wakes its lead from what the run itself recorded (`a2a_task_id`, `a2a_parent_thread`).

The member's runs carry `a2a_parent_thread` (from the push URL), which is also how the server knows a lead's members
are still out (`Runs.members_out`): a gated run (a subscription's `concurrency`) whose members are out keeps its
turn for its thread until they are back and the thread is idle (`Runs` gates).
"""

import hashlib
import hmac
import logging
import re

from a2a.server.tasks import PushNotificationSender
from a2a.types import StreamResponse, TaskState
from a2a.utils.proto_utils import to_stream_response
from google.protobuf.json_format import MessageToDict, ParseDict

from .identity import Caller

log = logging.getLogger(__name__)

PATH = "/webhooks/a2a/"
THREAD = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
ANSWER = 12_000  # characters of a member's answer a wake carries; the rest is on the member's thread
WAKE = "platform:a2a"
STATES = {
    TaskState.TASK_STATE_COMPLETED: "completed",
    TaskState.TASK_STATE_FAILED: "failed",
    TaskState.TASK_STATE_CANCELED: "canceled",
    TaskState.TASK_STATE_REJECTED: "rejected",
    TaskState.TASK_STATE_INPUT_REQUIRED: "input-required",
}
RUN_STATES = {"success": "completed", "error": "failed", "timeout": "failed", "interrupted": "input-required"}


def last_reply(values):
    """The text of the agent's last message in a thread's values (`a2a_server.last_reply`, without the import)."""
    for message in reversed((values or {}).get("messages", [])):
        role = message.get("role") or message.get("type")
        if role in ("ai", "assistant"):
            content = message.get("content")
            if isinstance(content, list):
                return "".join(b.get("text", "") for b in content if isinstance(b, dict))
            return str(content)
    return ""


class Wakes:
    """Push configs for leads, and the runs a member's push wakes (module docstring)."""

    def __init__(self, registry, self_url="http://127.0.0.1:2026"):
        self.registry = registry
        self.base = self_url.rstrip("/") + PATH
        self.live = set()  # member runs an A2A call waits on: their pushes come from the SDK, not `finished`

    # ---- the lead's side: where its members' pushes go ----

    def token(self, thread_id):
        secret = self.registry.identities.secret
        return hmac.new(secret, f"aps-a2a-push.{thread_id}".encode(), hashlib.sha256).hexdigest()

    def signed(self, thread_id, token):
        """Whether `token` is the push token of `thread_id`."""
        return isinstance(token, str) and hmac.compare_digest(token, self.token(thread_id))

    def push(self, thread_id):
        """The push config a run on `thread_id` gives the members it starts (its config's `aps_push`)."""
        return {"url": self.base + thread_id, "token": self.token(thread_id)}

    def thread_of(self, url):
        """The lead thread a push URL names, or None for a URL that isn't this server's."""
        if not isinstance(url, str) or not url.startswith(self.base):
            return None
        thread_id = url[len(self.base):]
        return thread_id if THREAD.fullmatch(thread_id) else None

    async def allowed(self, url):
        """The SDK's push URL policy: this server's `/webhooks/a2a/<thread>` only."""
        return self.thread_of(url) is not None

    # ---- a member's push: the lead wakes ----

    async def delivered(self, thread_id, token, payload):
        """A push for the lead on `thread_id` (a `StreamResponse`, as JSON): the run it woke, or None when the event
        wakes no one (a task still working, a token that isn't this thread's)."""
        if not self.signed(thread_id, token):
            log.warning("a2a push for thread %s: the token isn't the thread's", thread_id)
            return None
        response = ParseDict(payload, StreamResponse(), ignore_unknown_fields=True)
        which = response.WhichOneof("payload")
        if which == "task":
            task_id, context_id, state = response.task.id, response.task.context_id, response.task.status.state
        elif which == "status_update":
            event = response.status_update
            task_id, context_id, state = event.task_id, event.context_id, event.status.state
        else:
            return None
        if state not in STATES:
            return None
        member = self.registry.threads.records.get(context_id)
        return await self.wake(thread_id, task_id, context_id, STATES[state],
                               member.agent_id if member is not None else None)

    async def finished(self, run):
        """A member run's end that no A2A call waits on (resumed after a restart): its lead wakes all the same."""
        parent, task_id = run.metadata.get("a2a_parent_thread"), run.metadata.get("a2a_task_id")
        if not parent or not task_id or run.run_id in self.live or run.status not in RUN_STATES:
            return None
        state = RUN_STATES[run.status]
        if state == "input-required":  # interrupted: for a person, or cut off by a follow-up on its thread
            thread = self.registry.threads.records.get(run.thread_id)
            if thread is None or not await self.registry.threads.interrupts(thread):
                state = "canceled"
        return await self.wake(parent, task_id, run.thread_id, state, run.agent_id, run=run)

    async def wake(self, thread_id, task_id, context_id, state, member, run=None):
        """Queue a run on the lead's thread whose message is the member's answer; once per task and state."""
        runs, threads = self.registry.runs, self.registry.threads
        lead = threads.records.get(thread_id)
        if lead is None or not lead.agent_id:
            log.warning("a2a push: no lead thread %s for task %s", thread_id, task_id)
            return None
        if lead.status == "interrupted":  # the lead waits on a person: its answer resumes it, and the task is there
            log.warning("a2a push: lead thread %s waits on a person; task %s (%s) wakes it no sooner",
                        thread_id, task_id, state)
            return None
        if state == "canceled" and runs.in_flight(context_id):  # cut off by a follow-up: its answer wakes the lead
            return None
        key = f"{task_id}:{state}"
        for earlier in runs.records.values():
            if earlier.thread_id == thread_id and earlier.metadata.get("a2a_wake") == key:
                return earlier
        text = await self.message(task_id, context_id, state, member, run)
        caller = Caller("platform", WAKE, lead.tenant_id, lead.user_id,
                        "Platform" if lead.user_id.startswith("platform:") else "Person", display_name="a2a")
        body = {"thread_id": thread_id, "agent_id": lead.agent_id, "multitask_strategy": "enqueue",
                "input": {"messages": [{"role": "user", "content": text}]}}
        return await runs.start(body, caller, own={"a2a_wake": key})

    async def message(self, task_id, context_id, state, member, run=None):
        """What the lead reads: which member's task, how it ended, and its answer (or what it asks, or why it failed)."""
        who = (member or "a member").partition("@")[0]
        head = (f"Your member {who} {'finished' if state == 'completed' else 'stopped'}: task {context_id} is {state}"
                f" (A2A task {task_id}).")
        thread = self.registry.threads.records.get(context_id)
        if state == "failed":
            failed = run if run is not None else next(
                (r for r in reversed(list(self.registry.runs.records.values()))
                 if r.metadata.get("a2a_task_id") == task_id), None)
            return f"{head} Why: {(failed.error if failed is not None else None) or 'the run failed'}"
        if thread is None:
            return f"{head} Its thread ({context_id}) is gone."
        if state == "input-required":
            asked = await self.registry.threads.interrupts(thread)
            return (f"{head} It waits for a person's answer on its thread ({context_id}): "
                    f"{[getattr(i, 'value', i) for i in asked]}"[:ANSWER])
        answer = last_reply(await self.registry.threads.values(thread))
        if len(answer) > ANSWER:
            answer = answer[:ANSWER] + f"\n\n[cut at {ANSWER} characters: the whole answer is on its thread, {context_id}]"
        return f"{head} Its answer:\n\n{answer or '(no reply)'}"


class LocalPushSender(PushNotificationSender):
    """The SDK's push sender for this server's own push URLs: each event goes to `Wakes.delivered` in process, as
    the SDK's `BasePushNotificationSender` would post it (`StreamResponse` JSON with the config's token)."""

    def __init__(self, wakes, config_store):
        self.wakes, self.config_store = wakes, config_store

    async def send_notification(self, task_id, event):
        for config in await self.config_store.get_info_for_dispatch(task_id) or []:
            thread_id = self.wakes.thread_of(config.url)
            if thread_id is None:
                continue  # the validator lets no other URL in
            try:
                await self.wakes.delivered(thread_id, config.token, MessageToDict(to_stream_response(event)))
            except Exception:
                log.exception("a2a push for task %s to thread %s failed", task_id, thread_id)
