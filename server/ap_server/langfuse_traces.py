"""Langfuse: every run's trace, beside LangSmith's, for the harness's evals.

The harness's evals and online evaluators read run traces in a self-hosted Langfuse (v4). When it is set up, each run
the server makes is also traced there: Langfuse's LangChain callback handler rides beside the server's own callbacks
(`registry.Runs._execute`), so a run's LangSmith tracing is as it was, and a Langfuse that is down changes nothing
about it. The run's labels (`traces.labels`) are the trace's:

| Langfuse | What |
|---|---|
| trace id | the run's id, hashed (`trace_id_of`): the first 16 bytes of its SHA-256, in hex, which is what `Langfuse.create_trace_id(seed=run_id)` returns. A client that holds a run's id (the stream's `metadata` event gives it) finds the run's trace, and links its dataset run items and scores to it, with no lookup |
| session | the run's thread, so every run of a conversation is one session |
| user | the run's tenant, `tenant:<id>`; for a platform's run the platform, `platform:<id>`. Never a person |
| tags | the run's tags: the server's (`tenant:`, `caller:`, `agent:`, `platform:`) and the caller's own, less any that is an email address |
| metadata | the run's metadata as its LangSmith trace has it: `aps_*` and the caller's own labels (`dataset`, `dataset_version`, `eval_split`, `example_id`, ...), less the keys that name an owner or a person (`traces.without_people`) |
| public | set only for a run of an agent that `APS_LANGFUSE_PUBLIC_AGENTS` lists (`is_public`), so that anyone who has the trace's link can open it in Langfuse without signing in: a visitor to the résumé site follows the link from their own Ask answer. Every other run's trace stays private to the project's members |

**A run's trace is the same trace when the server runs it again.** A run a restart stopped goes on as the same run
(`registry.Runs.resume`), so its Langfuse trace id is the same: the part it ran before and the part it runs now are two
root observations in one trace (the second marked `aps_resumed`), where LangSmith has a trace for each. A run that
stopped for a person and was resumed is two runs, so two traces.

**A public trace is for the agents the owner lists, and nothing else.** `APS_LANGFUSE_PUBLIC_AGENTS` is a comma-separated
list of agent ids (`resume-ask`); empty or unset, which is the default, makes no trace public. A run is matched by its
agent's id without the version (`public_agents`, `agent_of`): the id of the `agent:` tag, of `aps_agent` and of
LangGraph's `assistant_id`, which stays the same when the agent gets a new version, where the version (`resume-ask@3`,
LangGraph's `graph_id`) changes with each one. It is an exact match: `resume-ask-eval-haiku`, an eval sibling of
`resume-ask`, is not `resume-ask`, so it is public only when it is listed too, and an entry with a version in it
(`resume-ask@3`) matches no run. The handler marks the trace public on the root observation of each part of the run
(`set_trace_as_public`, which sets the trace attribute `langfuse.trace.public`); Langfuse then shows the whole trace, its
inputs, outputs, tool calls and metadata, to anyone who has its URL, unless the project's organization has turned public
sharing off, in which case the flag is ignored and the trace stays private. A trace can't be made private again from
here: the setting only decides which runs are marked from then on. The setting is read for each run, as the others are.
An eval run (its metadata has an `eval_split`) is never public, even of a listed agent: the link is for a visitor's own
answer, and the eval sets stay the project's.

**Held-out eval runs are not sent.** A run whose metadata says `eval_split: "heldout"` (`traces.heldout`) gets no handler,
so Langfuse's production traces, which its online evaluators and the tuning loop read, never hold one. The eval runner
logs its experiments to Langfuse on its own.

It is on when `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY` and an address (`LANGFUSE_BASE_URL`, else the SDK's older
`LANGFUSE_HOST`) are set and `APS_LANGFUSE` is not `0`. Without an address nothing is sent: the SDK's own default is
Langfuse Cloud, and no run goes there. The `langfuse` package is imported when the first run is traced.

**It never fails or slows a run.** The handler only records spans in memory: the SDK sends them from its own thread, in
batches, and what it can't send (Langfuse down, a 4xx) is logged and dropped after the SDK's export timeout
(`EXPORT_SECONDS`, retries inside it), never retried for ever. A handler that raises during a run is logged by
LangChain and the run goes on (`raise_error` is off). A handler that can't be made is logged once, and no run is
traced to Langfuse from then on. When the server stops, the spans not yet sent are flushed for at most
`FLUSH_SECONDS`.
"""

import functools
import hashlib
import logging
import os
import threading

from . import traces

log = logging.getLogger(__name__)

PUBLIC_KEY, SECRET_KEY = "LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY"
PUBLIC_AGENTS = "APS_LANGFUSE_PUBLIC_AGENTS"
EXPORT_SECONDS = 5  # the SDK's per-batch export timeout, retries included; what it can't send in it is dropped
FLUSH_SECONDS = 5.0  # how long stopping the server waits for the SDK to send what it holds


def setting(env, name):
    """A setting's value, stripped, else None."""
    return (env.get(name) or "").strip() or None


def address(env=None):
    """Where Langfuse is: `LANGFUSE_BASE_URL`, else `LANGFUSE_HOST` (deprecated in the SDK, still set by the
    cluster's deploy), else None."""
    env = os.environ if env is None else env
    return setting(env, "LANGFUSE_BASE_URL") or setting(env, "LANGFUSE_HOST")


def enabled(env=None):
    """Whether runs are traced to Langfuse: its keys and an address are set, and `APS_LANGFUSE` is not `0`."""
    env = os.environ if env is None else env
    return (
        env.get("APS_LANGFUSE", "1") != "0"
        and setting(env, PUBLIC_KEY) is not None
        and setting(env, SECRET_KEY) is not None
        and address(env) is not None
    )


def trace_id_of(run_id):
    """The Langfuse trace id of the run `run_id`: the first 16 bytes of the SHA-256 of the id, as 32 lowercase hex
    characters. It is what `Langfuse.create_trace_id(seed=run_id)` returns (the SDK's own seeded id), computed here
    so that nothing imports the SDK for it; a client computes the same from the run id the stream's `metadata`
    event gives it."""
    return hashlib.sha256(run_id.encode("utf-8")).digest()[:16].hex()


def public_agents(env=None):
    """The agent ids whose runs get a public trace: `APS_LANGFUSE_PUBLIC_AGENTS`, comma-separated, each stripped,
    empty ones dropped. Empty when it is unset."""
    env = os.environ if env is None else env
    return frozenset(a for a in (part.strip() for part in (setting(env, PUBLIC_AGENTS) or "").split(",")) if a)


def agent_of(run):
    """The id of the agent `run` ran, without its version (`resume-ask@3` is `resume-ask`): the id the server's
    `agent:` tag and `aps_agent` carry (`traces.labels`) and LangGraph's `assistant_id`, which a new version of the
    agent keeps."""
    return run.agent_id.partition("@")[0]


def is_public(run, env=None):
    """Whether `run`'s trace is made public: its agent is one of `public_agents`, by its id without the version and
    exactly (an eval sibling such as `resume-ask-eval-haiku` is another agent)."""
    return agent_of(run) in public_agents(env)


def labels(run):
    """Langfuse's session and user for `run`: its thread, and its tenant (a platform's run: the platform), never
    which person. A run with no subject has no user."""
    subject = run.subject
    platform = traces.platform_of(subject)
    user = f"platform:{platform}" if platform else (f"tenant:{subject.tenant_id}" if subject is not None else None)
    return {"session_id": run.thread_id, "user_id": user}


def clean_tags(tags):
    """`tags` less any that isn't text or holds an email address; None stays None."""
    if tags is None:
        return None
    return [t for t in tags if isinstance(t, str) and traces.EMAIL.search(t) is None]


def clean_metadata(metadata):
    """`metadata` less the entries that name an owner or a person (`traces.without_people`) and Langfuse's own
    `langfuse_*` keys, which the server sets and a caller can't."""
    return {k: v for k, v in traces.without_people(metadata).items() if not str(k).startswith("langfuse_")}


@functools.cache
def handler_class():
    """Langfuse's LangChain handler, as a class that adds the run's session and user to its trace, puts the run's
    trace id on it, marks it public when the run's agent is one `APS_LANGFUSE_PUBLIC_AGENTS` lists, and drops what
    names a person from everything it is told. Made when first needed: it imports `langfuse`."""
    from langfuse.langchain import CallbackHandler

    class RunTrace(CallbackHandler):
        """The handler of one run. Langfuse reads a trace's session and user from the root chain's metadata
        (`langfuse_session_id`, `langfuse_user_id`); they are added here, to the handler's copy, so LangSmith's
        trace never carries them. The trace's id is the SDK's `trace_context`: the root observation joins the trace
        with that id (`trace_id_of`, the run's), and is its root, parented by a span the SDK makes up. The SDK has no
        trace-level `public` in what it propagates from the root chain (`propagate_attributes`): a public trace is
        the root observation's own `set_trace_as_public()`, called once the handler has made it."""

        raise_error = False  # LangChain logs what a handler raises and goes on

        def __init__(self, *, public_key, session_id=None, user_id=None, trace_id=None, public=False):
            super().__init__(public_key=public_key, trace_context={"trace_id": trace_id} if trace_id else None)
            self._aps_public = public
            self._aps_trace = {
                **({"langfuse_session_id": session_id} if session_id else {}),
                **({"langfuse_user_id": user_id} if user_id else {}),
            }

        def on_chain_start(self, serialized, inputs, *, run_id, parent_run_id=None, tags=None, metadata=None,
                           **kwargs):
            metadata = clean_metadata(metadata)
            if parent_run_id is None:
                metadata.update(self._aps_trace)
            started = super().on_chain_start(
                serialized, inputs, run_id=run_id, parent_run_id=parent_run_id, tags=clean_tags(tags),
                metadata=metadata, **kwargs
            )
            if parent_run_id is None and self._aps_public:
                self._make_public(run_id)
            return started

        def _make_public(self, run_id):
            """Mark the trace public from the root observation the SDK made for `run_id`. A trace Langfuse marks
            public once any of its observations is, so the root's is enough; one the SDK did not make stays private
            (logged), never public by guess."""
            root = self._runs.get(run_id)
            if root is None:
                log.warning("Langfuse: a run's trace is not public, the SDK made no root observation for it")
                return
            root.set_trace_as_public()

        def on_chat_model_start(self, serialized, messages, *, tags=None, metadata=None, **kwargs):
            return super().on_chat_model_start(
                serialized, messages, tags=clean_tags(tags), metadata=clean_metadata(metadata), **kwargs
            )

        def on_llm_start(self, serialized, prompts, *, tags=None, metadata=None, **kwargs):
            return super().on_llm_start(
                serialized, prompts, tags=clean_tags(tags), metadata=clean_metadata(metadata), **kwargs
            )

        def on_tool_start(self, serialized, input_str, *, tags=None, metadata=None, **kwargs):
            return super().on_tool_start(
                serialized, input_str, tags=clean_tags(tags), metadata=clean_metadata(metadata), **kwargs
            )

        def on_retriever_start(self, serialized, query, *, tags=None, metadata=None, **kwargs):
            return super().on_retriever_start(
                serialized, query, tags=clean_tags(tags), metadata=clean_metadata(metadata), **kwargs
            )

    return RunTrace


def sdk_client(**settings):
    """Langfuse's client for this process, made once: it sends spans from threads of its own."""
    from langfuse import Langfuse

    return Langfuse(**settings)


class RunTraces:
    """Langfuse for one server: the handler each run gets (`handlers`), and the flush when the server stops
    (`flush`). `client` and `handler` replace the SDK's client and handler: `client(**settings)` gives a client
    (with a `flush()`), and `handler(session_id=, user_id=, trace_id=, public=)` a LangChain callback handler. Tests
    inject both."""

    def __init__(self, env=None, *, client=None, handler=None, flush_seconds=FLUSH_SECONDS):
        self.env = env  # None: the process's environment, read for each run
        self.make_client = client or sdk_client
        self.make_handler = handler
        self.flush_seconds = flush_seconds
        self.client = None  # made when the first run is traced
        self.off = False  # making the client or a handler failed: logged once, and none is made again

    def handlers(self, run, config):
        """The callback handlers a run gets from Langfuse, in a list: none when Langfuse isn't set up, for a
        held-out eval run (`config`'s metadata, which has the caller's labels) or after a failure to make one. The
        handler marks the trace public when the run's agent is one `APS_LANGFUSE_PUBLIC_AGENTS` lists
        (`is_public`) and the run is no eval run (its metadata has no `eval_split`). Raises nothing."""
        if self.off or not enabled(self.env):
            return []
        metadata = (config or {}).get("metadata")
        if traces.heldout(metadata):
            return []
        public = is_public(run, self.env) and not (metadata or {}).get("eval_split")  # an eval run is no visitor's
        try:
            return [self._handler(trace_id=trace_id_of(run.run_id), public=public, **labels(run))]
        except Exception as exc:  # noqa: BLE001 - Langfuse is an extra: a run is none of its business
            self.off = True
            log.warning("Langfuse: no run is traced to it from now on, its handler can't be made: %s: %s",
                        type(exc).__name__, str(exc)[:200])
            return []

    def _handler(self, session_id, user_id, trace_id, public):
        env = os.environ if self.env is None else self.env
        public_key = setting(env, PUBLIC_KEY)
        if self.client is None:
            self.client = self.make_client(public_key=public_key, secret_key=setting(env, SECRET_KEY),
                                           base_url=address(env), timeout=EXPORT_SECONDS)
        if self.make_handler is not None:
            return self.make_handler(session_id=session_id, user_id=user_id, trace_id=trace_id, public=public)
        return handler_class()(public_key=public_key, session_id=session_id, user_id=user_id, trace_id=trace_id,
                               public=public)

    def flush(self, timeout=None):
        """Send what the SDK still holds, waiting at most `timeout` seconds (`flush_seconds`): the SDK's own flush has
        no bound, so it runs on a thread of its own that is left behind when it overruns. True when it finished in
        time. Raises nothing."""
        client = self.client
        if client is None:
            return True
        wait = self.flush_seconds if timeout is None else timeout
        done = threading.Event()
        failed = []

        def work():
            try:
                client.flush()
            except Exception as exc:  # noqa: BLE001 - as above
                failed.append(f"{type(exc).__name__}: {exc}"[:200])
            finally:
                done.set()

        threading.Thread(target=work, name="aps-langfuse-flush", daemon=True).start()
        if not done.wait(wait):
            log.warning("Langfuse: not everything was sent in the %.1f s a stopping server waits; the rest is dropped", wait)
            return False
        if failed:
            log.warning("Langfuse: flush failed: %s", failed[0])
        return not failed
