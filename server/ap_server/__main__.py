"""`python -m ap_server`: serve the agents `APS_AGENTS` names.

| Variable | Default | What |
|---|---|---|
| `APS_AGENTS` | the echo agent | JSON: `[{"agent_id": "general", "graph": "package.module:graph", "description": "..."}]` |
| `APS_PUBLIC_URL` | `http://localhost:2026` | where other agents reach this server (the A2A card) |
| `APS_SELF_URL` | `http://127.0.0.1:2026` | where this server's own A2A pushes go: a lead's `aps_push` URL, `<this>/webhooks/a2a/<thread>` (`wakes.py`) |
| `APS_DATABASE` | unset: memory | a Postgres DSN for LangGraph's checkpointer and store: threads, their records and runs survive restarts |
| `APS_STORE_INDEX` | unset: no index | `package.module:factory`: `factory(env)` is the store's vector index (LangGraph's `index`: `dims`, `embed`, `fields`), or None; agent-harness's is `agent_harness.backend.store:server_index`, which its agents' `/knowledge/` and `/library/` search by meaning |
| `APS_POLICY` | unset: allow everything | a Cedar policy file; anything it doesn't forbid is allowed |
| `APS_TOOLS` | `[]` | JSON: `[{"name": "harness.board", "effect": "edit", "egress": []}]`, the tools as the policy sees them |
| `APS_AGENT_SOURCE` | unset | `package.module:factory`: `factory(store)` (or its awaitable) is an agent source (`registry.AgentSource`), whose agents are served beside `APS_AGENTS`'s; agent-harness's is `agent_harness.agents.serving:source` |
| `APS_TENANTS` | `{}` | JSON: a person's tenant by address or domain, `{"alice@example.com": "acme", "@example.com": "acme"}` |
| `APS_DEFAULT_TENANT` | `default` | the tenant of a person `APS_TENANTS` doesn't name |
| `APS_ANY_TENANT` | `[]` | JSON: whom a caller may act for and act in any tenant, naming it with `X-Tenant`: `["owner@example.com", "platform:schedule"]` (`identity.py`) |
| `APS_PLATFORM_KEYS` | `{}` | JSON: `{"<sha256 of the key, hex>": {"platform_id": "resume", "tenant_id": "acme"}}`; a platform sends its key as `Authorization: Bearer` |
| `APS_CF_ACCESS_TEAM`, `APS_CF_ACCESS_AUD` | unset: trust the email header | Cloudflare Access's team and application audience tag: people are named by the signed `Cf-Access-Jwt-Assertion`, not the email header |
| `APS_TOKEN_SECRET` | unset: a key per process | the HMAC key of run tokens; set it so tokens outlive a restart and work across replicas |
| `APS_TOKEN_TTL` | `43200` | how long a run token is good for, in seconds |
| `APS_TRACES` | `1` | `0` keeps no trace of runs; otherwise each run's trace is kept in the store for the tuning loop (`traces.py`) |
| `APS_MODEL_PRICES` | unset: traces have no `cost` | JSON: `{"nemotron-3-super": {"input": 0.12, "output": 0.6, "cache_read": 0.03}}`, dollars per million tokens by model name (`cache_read` optional), from which each trace's `cost` is added up (`calls.py`) |
| `APS_FEEDBACK` | `1` | `0` posts no human decisions to LangSmith as feedback; otherwise, with `LANGSMITH_API_KEY` set and `LANGSMITH_TRACING` (or `LANGCHAIN_TRACING_V2`) true, each decision a person gives a paused run is posted on the trace that asked (`feedback.py`) |
| `APS_LANGFUSE` | `1` | `0` traces no run to Langfuse; otherwise, with `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY` and an address (`LANGFUSE_BASE_URL`, else `LANGFUSE_HOST`) set, each run is also traced to Langfuse, except a held-out eval run (`langfuse_traces.py`) |
| `APS_LANGFUSE_PUBLIC_AGENTS` | unset: no trace is public | comma-separated agent ids, `resume-ask`: a run of an agent listed here (by its id without the version, exactly) has its Langfuse trace marked public, so anyone with its link opens it without signing in (`langfuse_traces.py`) |
| `APS_DECISION_LOG`, `APS_DECISION_LOG_DAYS` | `1`, `90` | `0` keeps no log of the policy's decisions; otherwise each one the default allow didn't make is kept in the store, `APS_DECISION_LOG_DAYS` days (`0`: for ever) (`decisions.py`) |
| `APS_QUEUE` | `1` | the run queue (`queue.py`): every run waits its turn on JetStream (`<prefix>-queue`, in the process without NATS) and starts when its model's server has a free room, in parallel as rooms free, live runs before loop runs; `0` starts runs at once |
| `APS_QUEUE_EVENT_RUNS` | `{}` | JSON: `{"nemotron-3.5-lightning": 4}`, at most that many runs that events start (subscriptions) run on that model at once; the rest wait, pending, until one ends. People's, platforms', loops' and members' runs never wait on it (`queue.py`) |
| `APS_SCHEDULES` | `[]` | JSON: runs the server starts on its own, `[{"agent_id": "harness-engineer", "every_minutes": 360, "tenant_id": "...", "input": {...}}]` (`schedules.py`) |
| `APS_NATS_URL`, `APS_NATS_USER`, `APS_NATS_PASSWORD` | unset: no events | NATS JetStream: events, webhooks into them, and the runs subscriptions start (`events.py`); `APS_EVENTS_PREFIX` (`hx.dev`), `APS_EVENTS_MAX_AGE_DAYS` (`14`) and `APS_EVENTS_REPLICAS` (`1`) shape the stream |
| `APS_WEBHOOKS` | `{}` | JSON: `{"github": {"tenant": "...", "secret_env": "APS_WEBHOOK_GITHUB_SECRET"}}`, the signed webhooks `POST /webhooks/{source}` takes into events (`webhooks.py`) |
| `APS_DATABASE_EVENTS` | `{}` | JSON: `{"<channel>": {"tenant": "...", "source": "..."}}`, the Postgres `NOTIFY` channels in `APS_DATABASE` the server listens on, each notification an event `<source>.<kind>`; `<source>.listening` each time it (re)connects (`notify.py`) |
| `APS_SUBSCRIPTIONS` | `[]` | JSON: the server's own subscriptions, `[{"tenant_id": "...", "agent_id": "...", "pattern": "<source>.<kind>", "input": {...}, "concurrency": 1}]`: each event they match starts a run of the agent with that input, at most `concurrency` at once (`events.declared`) |
| `APS_SHUTDOWN_SECONDS` | `10` | how long a stopping server waits for its open connections to close; keep it under the pod's termination grace period |

Who is calling and in which tenant is `identity.py`'s.

**Checking.** `python -m ap_server --check [--env deployment.json]` parses every setting above and loads everything
they name, as starting does before it connects to anything, then exits: 1 when the server would not start with
them, or they name something this image doesn't have (`check.py`). A pipeline runs it in the image a change would
deploy, so a setting waits for the image it needs, and an image for the settings it needs.

**Stopping.** On SIGTERM (a new image rolling out), the server first stops its runs in flight, keeping each in flight
in the store, then stops taking connections, then closes. The next process runs each of them on as the same run
(`registry.Registry.load`). Stopping the runs first means none of them meets a closed server on its way out: a
member's run it starts or waits on, or a call back with its run token.
"""

import argparse
import asyncio
import importlib
import inspect
import json
import logging
import os
from contextlib import AsyncExitStack, asynccontextmanager

from . import calls, decisions, events, notify, schedules, webhooks
from .identity import Identities
from .policy import Policy
from .registry import AgentSpec, Registry, ToolSpec

log = logging.getLogger(__name__)


def load(reference):
    module, _, attribute = reference.partition(":")
    value = getattr(importlib.import_module(module), attribute)
    return value() if callable(value) and not hasattr(value, "astream") else value


def agents_from(env):
    configured = json.loads(env.get("APS_AGENTS") or "[]")
    if not configured and env.get("APS_AGENT_SOURCE"):
        return []
    if not configured:
        from .echo import echo_graph

        return [
            AgentSpec(
                "echo",
                echo_graph(),
                description="Answers with what it was told (no model).",
            )
        ]
    return [
        AgentSpec(
            a["agent_id"],
            load(a["graph"]),
            name=a.get("name"),
            description=a.get("description", ""),
            metadata=a.get("metadata", {}),
        )
        for a in configured
    ]


def index_from(env):
    """The vector index `APS_STORE_INDEX` names for the store; None when it isn't set, or names none."""
    reference = env.get("APS_STORE_INDEX")
    if not reference:
        return None
    module, _, attribute = reference.partition(":")
    return getattr(importlib.import_module(module), attribute)(env)


async def source_from(env, store):
    """The agent source `APS_AGENT_SOURCE` names, over the server's store; None when it isn't set."""
    reference = env.get("APS_AGENT_SOURCE")
    if not reference:
        return None
    module, _, attribute = reference.partition(":")
    made = getattr(importlib.import_module(module), attribute)(store)
    return await made if inspect.isawaitable(made) else made


def tools_from(env):
    return [
        ToolSpec(
            t["name"],
            t.get("description", ""),
            t.get("effect", "read"),
            tuple(t.get("egress", ())),
        )
        for t in json.loads(env.get("APS_TOOLS") or "[]")
    ]


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m ap_server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=2026)
    parser.add_argument("--check", action="store_true",
                        help="check the settings this server would start with, and exit (check.py)")
    parser.add_argument("--env", metavar="FILE", help="with --check: a deployment's settings, laid over the environment")
    args = parser.parse_args(argv)
    if args.check:
        from .check import main as check

        raise SystemExit(check(args.env))
    import uvicorn
    from starlette.applications import Starlette

    from .main import create_app

    env = os.environ
    database = env.get("APS_DATABASE")
    identities = Identities.from_env(env)
    scheduled = schedules.Schedule.many(env.get("APS_SCHEDULES"), identities.default_tenant)
    events_config, hooks = events.Config.from_env(env), webhooks.from_env(env)
    subscriptions = events.declared(env.get("APS_SUBSCRIPTIONS"), identities.default_tenant)
    database_events = notify.channels(env.get("APS_DATABASE_EVENTS"))
    if database_events and not (events_config and database):
        log.warning("APS_DATABASE_EVENTS: no events without APS_NATS_URL and APS_DATABASE")
    if subscriptions and events_config is None:
        log.warning("APS_SUBSCRIPTIONS: %d subscriptions, but no events without APS_NATS_URL", len(subscriptions))
    stops = []  # what stops the runs in flight, once the lifespan has made the registry

    class Server(uvicorn.Server):
        """uvicorn's server, stopping the runs in flight before it stops taking connections (module notes)."""

        async def shutdown(self, sockets=None):
            for stop in stops:
                await stop()
            await super().shutdown(sockets)

    @asynccontextmanager
    async def lifespan(app):
        async with AsyncExitStack() as stack:
            checkpointer = store = None
            index = index_from(env)
            if database:
                from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
                from langgraph.store.postgres.aio import AsyncPostgresStore

                checkpointer = await stack.enter_async_context(
                    AsyncPostgresSaver.from_conn_string(database)
                )
                store = await stack.enter_async_context(
                    AsyncPostgresStore.from_conn_string(database, index=index)
                )
                await checkpointer.setup()
                await store.setup()
            else:
                from langgraph.store.memory import InMemoryStore

                store = InMemoryStore(index=index)
            source = await source_from(env, store)
            dispatcher = None
            if env.get("APS_QUEUE", "1") != "0":   # the run queue (`queue.py`): JetStream when events are on
                from .queue import Dispatcher, JetStreamQueue, MemoryQueue, event_runs

                kept = (await JetStreamQueue.connect(events_config.url, user=events_config.user,
                                                     password=events_config.password, prefix=events_config.prefix,
                                                     replicas=events_config.replicas)
                        if events_config else MemoryQueue())
                dispatcher = Dispatcher(kept, getattr(source, "rooms", None),
                                        event_runs=event_runs(env.get("APS_QUEUE_EVENT_RUNS")))
            registry = Registry(
                agents_from(env),
                tools=tools_from(env),
                checkpointer=checkpointer,
                store=store,
                source=source,
                policy=Policy.from_file(env["APS_POLICY"])
                if env.get("APS_POLICY")
                else Policy(),
                identities=identities,
                traced=env.get("APS_TRACES", "1") != "0",
                prices=calls.prices(env.get("APS_MODEL_PRICES")),
                decisions_kept=env.get("APS_DECISION_LOG", "1") != "0",
                decision_days=decisions.days_from(env.get("APS_DECISION_LOG_DAYS")),
                bus=await events_config.bus() if events_config else None,
                subscriptions=subscriptions,
                queue=dispatcher,
                self_url=env.get("APS_SELF_URL", "http://127.0.0.1:2026"),
            )
            await registry.load()
            stops.append(registry.runs.stop)
            inner = create_app(
                registry,
                public_url=env.get("APS_PUBLIC_URL", "http://localhost:2026"),
                webhook_sources=hooks,
            )
            app.mount("/", inner)
            running = schedules.start(registry, scheduled)
            if registry.events is not None:
                running.append(asyncio.create_task(registry.events.keep(registry), name="events"))
                if database_events and database:
                    listener = notify.DatabaseEvents(database, database_events, registry.events)
                    running.append(asyncio.create_task(listener.keep(), name="database-events"))
            try:
                yield
            finally:
                for task in running:
                    task.cancel()
                # Again, while the store is still open: a run started since is kept in flight too.
                await registry.runs.stop()
                if registry.events is not None:
                    await registry.events.bus.close()
                if dispatcher is not None:
                    await dispatcher.close()

    grace = float(env.get("APS_SHUTDOWN_SECONDS", "10"))
    config = uvicorn.Config(Starlette(lifespan=lifespan), host=args.host, port=args.port,
                            timeout_graceful_shutdown=grace)
    Server(config).run()


if __name__ == "__main__":
    main()
