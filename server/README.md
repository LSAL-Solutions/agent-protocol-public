# ap_server

Agent Protocol's server stubs, filled in: the estate's one agent server, for the agent harness ([lcoleman0422/agent-harness](https://github.com/lcoleman0422/agent-harness)).
It speaks two protocols over the same agents, threads and store:

- **[Agent Protocol](https://github.com/langchain-ai/agent-protocol) v0.1.6** (OpenAPI 3.1.0, `openapi.json` at
  this repository's root): agents, threads, runs, streaming and the store, for people's apps and the console.
- **[A2A](https://a2a-protocol.org) 1.0** (`a2a-sdk` 1.2.2): for other agents. An agent card is served at
  `/.well-known/agent-card.json` and JSON-RPC at `/a2a`.

It replaces the ops service (quantlay-agent `ops/`) as the estate's single server. The Work board is the
exception: it is served from Postgres by NpgsqlRest (agent-harness `docs/BOARD.md`).

The [harness platform profile integration](docs/HARNESS_PLATFORM_PROFILES.md) supplies the five platform roles,
marketing team and family assistant through the same agent source, with explicit memory/skill libraries and
tenant bindings. It documents the difference between model-scoped file mounts and this server's tenant-wide
administrative store API.

## The stubs, filled in

`make gen-server` (in `tooling/`) generates `ap_server/models.py` and `ap_server/routers/` from `openapi.json`:
Pydantic models for every schema, and one FastAPI route per operation with an empty body. Those routes are the
server. Each body is filled in with a call to the registry, and nothing else about the route changes: its path,
its models and its responses are the generated ones.

```python
@router.post("/threads", response_model=Thread, ...)                       # generated
async def create_thread(body: ThreadCreate, *, r: RegistryDep) -> ...:     # generated, plus the registry
    sent = fields(body)
    thread = r.threads.create(sent.get("thread_id"), sent.get("metadata"), sent.get("if_exists", "raise"))
    return await r.threads.view(thread)
```

| File | What |
|---|---|
| `models.py` | generated, never edited |
| `routers/*.py` | generated, with the bodies filled in, `route_class=SpecRoute` and the imports those need |
| `routers/langgraph_runs.py` | not generated: the LangGraph SDK's runs on a thread, which aren't in the spec (below) |
| `routers/langgraph_assistants.py` | not generated: what LangSmith Studio reads (`/info`, the agents as assistants, a thread's state) |
| `main.py` | `create_app(registry)`: the generated routers, A2A and the LangGraph SDK's routes beside them, and `/` as the health check |
| `deps.py` | what the routers share: the registry and the caller as dependencies, the body as the registry reads it, SSE, and errors as the spec's `ErrorResponse` |
| `registry.py`, `identity.py`, `policy.py`, `a2a_server.py`, `echo.py`, `__main__.py` | the server itself (below) |

What the models change:
- **Bodies are checked.** A body the spec rejects is a 422 with `code: "invalid_request"` and the errors in
  `metadata.errors`, before the registry sees it.
- **Ids are UUIDs.** `thread_id` and `run_id` are UUIDs in the spec, so any other id is a 422.
- **Answers are checked too.** `SpecRoute` validates each answer with the route's response model and sends the
  fields the handler set, not every field of the model with `null` for the rest.

**After a spec change**, regenerate beside the stubs and carry the differences over:

```sh
cd tooling && make gen-server            # writes ../server/ap_server.generated (ignored by git)
diff -ru ../server/ap_server.generated ../server/ap_server
```

The generated parts of `routers/` are kept exactly as generated (`ruff` leaves their imports and annotations
alone), so that diff shows the spec's changes and the filled-in bodies only.

## The registry

Everything the server serves is in one object, `Registry` (`registry.py`). The routers and A2A only call it, so
each route reads as what it does:

```python
registry = Registry([AgentSpec("ops-builder", graph)], tools=[ToolSpec("harness.board", effect="edit")],
                    policy=Policy.from_file("policy.cedar"), checkpointer=saver, store=store, source=source)

caller = registry.identities.resolve(headers)                 # who is calling, in which tenant
await registry.agents.get("researcher@3")                     # the agents (a source's by version), their schemas
await registry.threads.create(thread_id, metadata, caller=caller)  # threads: the caller's, with metadata
await registry.runs.start(body, caller)                        # checks agent.run, then runs in the background
registry.policy.check(caller.entity, "web.fetch", policy.url("https://example.com"))
```

| Part | What |
|---|---|
| `registry.agents` | the agents: an id and a compiled LangGraph graph each, sharing one checkpointer and store; the registry's own, and an agent source's (below) |
| `registry.tools` | the tools, as the policy sees them: their effect (read, edit, test, mutate, outward) and the hosts they reach |
| `registry.policy` | the policy (below) |
| `registry.identities` | who is calling (`identity.py`, below), and the runs' tokens |
| `registry.threads`, `registry.runs`, `registry.store` | where the agents work; thread and run records are kept in the store too, and `await registry.load()` reads them back after a restart |

### Agent sources

An agent source (`registry.AgentSource`, `APS_AGENT_SOURCE`) keeps agents somewhere else, in versions, like
agent-harness's agent registry. It answers three calls, and the server makes each in a worker thread. That way a
source over the server's async store (`AsyncPostgresStore`) can use its sync API, and building a graph doesn't hold
up the event loop.

| Call | Answers |
|---|---|
| `listed()` | the agents to list: the current version of each (`agent_id`, `name`, `description`, `metadata`, `skills`) |
| `pin(ref)` | the exact version a ref names now (`researcher` and `researcher@latest` -> `researcher@3`), or None |
| `spec(pinned)` | that version's entry, with its compiled `graph`, under its pinned `agent_id` |

- **Listing and running:** a source's agents are listed beside the registry's own (`/agents/search`, the A2A
  card, `/`). A run that names one runs the version its ref names now. A run's `agent_id` is the pinned version.
- **Built once:** a pinned version never changes, so it's built the first time a run names it and kept.
- **Threads:** a thread stays on the version it started on. A later run on it that names the agent without a
  version (`researcher`, `researcher@latest`) runs that version. One that names another version is a 409.

## The policy

One check for everything a person or an agent may do: `check(subject, action, resource, context)`, the request
shape of OpenID AuthZEN 1.0. Cedar decides it in the process (`cedarpy`). The answer is **allow**, **ask** or
**deny**, with the rules that decided it.

- **Allow by default** (owner's decision, 2026-10-07): a rule exists only because someone wrote it.
- **`forbid` denies**, and **`@decision("ask")` on a `forbid` asks a person** instead.
- **Actions:**
  - `agent.run`: the server checks it before every run, on both protocols;
  - `ask.answer`: the server checks it before a resume answers what a paused run asks (below), on both
    protocols. The context is the answer: `decisions` (`approve`, `edit`, ...) and `resume`, the whole answer as
    JSON text;
  - `command.run`, `web.fetch`, `tool.call`: an agent's tools check them during a run.
- **Resources:** each has its own helper, so a rule reads the same attributes wherever it applies:
  - `command(line)`: program, words, line, cwd;
  - `url(address)`: scheme, host, port, path;
  - `tool(name)`: effect, egress;
  - `agent(id)`;
  - `ask(agent_id, tools, effects, thread_id, acting_for)`: agent, the tools the run asks about, their effects
    (from `APS_TOOLS`, `unknown` for a tool it doesn't list), thread, and the person or caller the run acts for.

```cedar
@id("scale-needs-a-person")
@decision("ask")
forbid (principal, action == Action::"command.run", resource)
  when { resource.program == "kubectl" && context.line like "* scale *" };

@id("no-cluster-urls")
forbid (principal, action == Action::"web.fetch", resource)
  when { resource.host like "*.svc.cluster.local" };

@id("asks-are-answered-by-their-person")
forbid (principal, action == Action::"ask.answer", resource)
  unless { resource has acting_for && resource.acting_for == principal };
```

A run's tools reach the policy through the run's config: `config["configurable"]["policy"]` is a `RunPolicy`
for that agent, acting for the run's caller. A tool asks before it acts:

```python
decision = config["configurable"]["policy"].command("kubectl scale deploy/x --replicas=0")
# Decision(effect="ask", rules=("scale-needs-a-person",))
```

The principal is the caller (`Caller.entity`, below): `Person::"leo@example.com"`, `Platform::"resume"`,
`Agent::"researcher"` for an agent calling back with its run's token, or `Caller::"anonymous"`. Each has
`tenant_id`, `identity` and `acting_for` attributes.

Cedar skips a rule whose condition can't be evaluated (an attribute the resource doesn't have). A rule should
guard its attributes with `has`, and `Decision.errors` lists the rules that were skipped.

**What the policy decided is kept.** A run's `RunPolicy` carries a `Recorder`, which counts every check the run makes
(`agent.run` and `ask.answer` before it, then its tools' `tool.call`, `command.run` and `web.fetch`) and keeps each
decision the default didn't make: a deny, an ask, or an allow a rule made (`Decision.default` says which). The run's
trace has them (`policy`, below), without who, and the **decision log** has them with it:
- **Where.** The server's store, under `("aps", "decisions")`, out of every tenant's reach as `("aps", "traces")` is,
  one record per decision at `/<YYYY-MM-DD>/<id>` (`decisions.py`).
- **What a record holds:** `who` (the principal's uid: `Person::"leo@example.com"`, or the agent for a tool's check),
  `acting_for` (for a tool's check, the person or platform the agent acted for), `action`, `resource` (`{type,
  name}`: a tool's name, a command's program, a url's host, an agent's id; never a command line or a path), `effect`,
  `rules`, `run_id`, `thread_id`, `tenant`, `at` and `ts` (epoch seconds, which the store filters on).
- **What it covers.** A run's decisions are written when it ends (or stops with the server). A start the policy
  refuses has no run: it is written as it is refused, with no `run_id`. So is a refused `event.publish`.
- **Who is named.** This is an audit log, so the person is: unlike a trace, which never says which person.
- **Settings.** `APS_DECISION_LOG=0` turns it off. `APS_DECISION_LOG_DAYS` (`90`) is how long a record is kept (`0`:
  for ever). The old ones are deleted by one search on `ts`, once a day: at start, and by the first write of the day.
  Writing it never fails a run.

## Callers and tenants

Every request names its caller (`identity.py`), and every caller is in a tenant. Nothing reaches a thread, a run
or the store without one.

| Caller | How the server knows | `identity` | `acting_for` |
|---|---|---|---|
| a person | Cloudflare Access: the signed `Cf-Access-Jwt-Assertion` when `APS_CF_ACCESS_TEAM` and `APS_CF_ACCESS_AUD` are set, otherwise the `Cf-Access-Authenticated-User-Email` the console's proxy sets | the email | the email |
| a platform | `Authorization: Bearer <key>`, a key `APS_PLATFORM_KEYS` lists by its SHA-256 | `platform:<id>` | itself, or `<id>/<visitor>` with `X-Visitor-Id` |
| an agent | `Authorization: Bearer aps1.…`: the run token the server gave the run that is calling | `agent:<agent_id>` | whoever that run acts for |
| no one | none of the above | `anonymous` | `anonymous`, in the `public` tenant |

A person's tenant comes from `APS_TENANTS` (by address, or `@domain`), else `APS_DEFAULT_TENANT`. A platform key
names its own tenant. A token or key that doesn't check out is a 401, never anonymous.

**Acting in another tenant.** A caller acting for someone `APS_ANY_TENANT` lists may name another tenant with an
`X-Tenant` header, and the request is made in that tenant, on all three protocols. That is the person or platform
itself, or a run acting for them with its token. A list entry is a person's email, `platform:<id>`, or
`platform:schedule` for the server's schedules. This is how the estate's owner, and the agents working for them,
reach every platform's agents: a run started in another tenant acts there for the owner, and its threads are the
owner's in that tenant. Anyone else naming a tenant other than their own gets a 403 (`tenant_forbidden`), and a
visitor never leaves its platform's tenant.

- **Threads are their owner's.** The server stamps `tenant_id`, `user_id` (whom the caller acts for) and
  `agent_id` into a thread's metadata, and a client can't set or change them. Every thread and run route, on all
  three protocols, answers only the caller's own: another owner's thread or run is a 404, and searches leave them
  out. A thread with `metadata.visibility: "tenant"` is seen by everyone in its tenant; the policy then decides
  who may run on it or answer what it asks.
- **The store is the tenant's.** A namespace starts with the caller's tenant: reading outside it finds nothing,
  writing outside it is a 403, and a search or listing without a prefix covers the tenant. The server's own records
  (`("aps", ...)`) are out of every tenant's reach. A store label can't contain a dot, so a namespace names a
  person by a label with each dot as `~2E` (the harness's `label()`: `alice@acme~2Etest`).
- **A run is told who it runs for.** Its config carries `assistant_id` (the agent without its version),
  `graph_id` (the version) and `langgraph_auth_user` (the caller), so `runtime.server_info` is LangGraph
  Platform's: `server_info.user.identity`, `.tenant_id`, `.acting_for`. A body's own values for these are replaced.
- **Agents act for the run's person.** `configurable["aps_run_token"]` is the run's token (`RunToken`; its
  `value` is the string). A team leader sends it as its members' `Authorization`, so they run in the same tenant,
  for the same person, and their threads are that person's. Tokens are HMAC-signed with `APS_TOKEN_SECRET` and
  last `APS_TOKEN_TTL` seconds. The token is an object, not a string, so LangGraph never copies it into a
  checkpoint's metadata.
- **Records survive restarts.** Thread and run records are written through to the store, by tenant, and read back
  when the server starts. A run in flight when the server stopped goes on as the same run (`Registry.load`); one
  that can't (its thread or agent is gone, the policy no longer lets it run) is `error`, saying why.

## Approvals

A run that stops for a person (LangGraph's `interrupt`, which the harness's `PolicyApprovalMiddleware` raises
when the policy asks about a tool call) leaves its thread `interrupted`. Each protocol shows what it asks and takes
the answer, which resumes the thread where it stopped:

| | What the run asks | The answer |
|---|---|---|
| Threads | `interrupts` on the thread, `{task_id: [{id, value}]}`; `tasks[].interrupts` and `interrupts` on each state of `/history` | |
| Runs | the run's events end with `input.requested`: `{namespace, timestamp, data: {interruptId, payload}}` | a run on the thread with `command: {"resume": ...}` (also `update`, `goto`), on `POST /runs`, `/runs/wait` and `/runs/stream` |
| Streaming | | `POST /threads/{id}/commands`, `input.respond`: `interruptId` and `response`, or several as `responses`. The result names the run (`runId`). |
| A2A | the task is `INPUT_REQUIRED`, with a data part `{"interrupts": [{id, value}]}` | a message on the task or its context with a data part `{"decisions": [...]}`, or any other answer as `{"resume": ...}` |

LangChain's human-in-the-loop interrupt has `action_requests` (the tool, its arguments, a description) and
`review_configs` (`allowed_decisions`) as its value. Its answer is `{"decisions": [{"type": "approve"}]}`, one
decision per action request: `approve`, `edit` (`edited_action`), `reject` (`message`) or `respond`.

A resume's trace says how each decision went: when the run stopped to ask (`asked_at`), when the answer came
(`answered_at`, the resume run's creation, before any queue), how long the person took (`wait_s`) and which run stopped
for them (`asked_run_id`). The server can tell when it kept the run: a thread that stopped before the server did so
has them null. With LangSmith on, each decision is also posted there as feedback on the run that asked (below).

Every resume is checked first:
- **The thread must be waiting**: otherwise 409 `thread_not_interrupted` (`no_such_interrupt` for
  `input.respond`).
- **The policy must allow `ask.answer`**: a refusal is a 403 naming the rules (`permission_denied` for
  `input.respond`), or a failed A2A task.
- **The answer must fit what the run asks**, as LangGraph and LangChain will read it. A bad answer is refused
  before any run starts, rather than failing the run it resumes (`invalid_argument` for `input.respond`, a
  failed A2A task):
  - A resume keyed by interrupt ids names only interrupts the thread waits on: otherwise 409 `no_such_interrupt`.
  - Any other answer goes to a thread waiting on one interrupt: when several wait, 422 `interrupt_id_required`
    (key the answers by id).
  - An answer to LangChain's human-in-the-loop interrupt has one decision per action request, each a type that
    request's `allowed_decisions` has, with what the type takes: `edit` an `edited_action` with the tool's `name`
    and `args`, `respond` a `message`, `reject` an optional `message`. Otherwise 422 `invalid_decision`, naming
    each decision that doesn't fit. Other interrupts take any answer.

## How it relates to the harness

The harness builds agents. Its worker layer gives each attempt a Deep Agent, a compiled LangGraph graph. This
server serves graphs, so it depends on the harness and never the other way round. That is why it lives here and
not in agent-harness, nor as a submodule of it:
- **Releases:** a change to either ships on its own.
- **Images:** the server's image is built `FROM` the harness's platform image, which already holds
  `agent_harness`, LangGraph and psycopg.
- **No private clone in CI:** neither repository's CI needs to clone the other with a token.

To serve the harness's agents, set `APS_AGENT_SOURCE=agent_harness.agents.serving:source`. The harness's agent
registry, in the server's store, is then the source. Its teams' leaders run their members here, as Deep Agents
async subagents, through the LangGraph SDK's routes. A graph can also be named in `APS_AGENTS`.

## This repository

[lcoleman0422/agent-protocol](https://github.com/lcoleman0422/agent-protocol) is upstream's tree
([langchain-ai/agent-protocol](https://github.com/langchain-ai/agent-protocol) at `fb81f3e`, 2026-09-22), owned
here: the server is upstream's `server/` filled in, and upstream's changes are taken in when they are wanted.

| Upstream's | What it is to this server |
|---|---|
| `openapi.json` | the spec it serves, and what its models and routes are generated from. The tests check every JSON answer against it. |
| `tooling/` | `make gen-server`, which generates the stubs |
| `streaming/` | the Agent Streaming Protocol (`protocol.cddl`, Python types published as `langchain-protocol`): what the thread streaming routes will speak |
| `client-python/` | a generated client: not used here |

Changed from upstream:
- **`openapi.json`:** `RunStream` (the body of `POST /runs` and `POST /runs/stream`) required `run_id`,
  `created_at`, `updated_at`, `status` and `metadata`, copied from `Run`. No client sends those, and the generated
  model refused every run.
- **`openapi.json`:** approvals, for which the spec has no shape, take LangGraph Platform's: `interrupts` on
  `Thread` (by task id) and on `ThreadState`, with its `tasks` (`Interrupt`: `id`, `value`; `ThreadTask`), and
  `command` on `RunCreate` (`Command`: `resume`, `update`, `goto`; `Send`).
- **`tooling/`:** `gen-server` runs on Linux as well as macOS, produces stubs that import, and writes beside the
  filled-in stubs unless told otherwise (`OUT=`). `pyproject.toml` has no readme, which current hatchling refuses
  outside the project.

## What it serves

| Agent Protocol | |
|---|---|
| `POST /agents/search`, `GET /agents/{id}`, `GET /agents/{id}/schemas` | the agents and their graphs' JSON schemas |
| `POST /threads`, `/threads/search`, `GET`/`PATCH`/`DELETE /threads/{id}`, `/history`, `/copy` | threads: LangGraph checkpointer threads with metadata, each its owner's |
| `POST /runs` (background), `/runs/wait`, `/runs/stream` (SSE) | runs on an agent, on a thread or without one |
| `GET /runs/{id}`, `/wait`, `/stream`, `POST /runs/{id}/cancel`, `DELETE /runs/{id}`, `POST /runs/search` | a run's record, waiting on it, replaying and following its events |
| `PUT`/`GET`/`DELETE /store/items`, `POST /store/items/search`, `POST /store/namespaces` | LangGraph's store, inside the caller's tenant |
| `POST /threads/{id}/commands` | `input.respond`, answering a thread's interrupts (Approvals, above); **501 for now** for the other commands |
| `POST`/`GET /threads/{id}/stream` | **501 for now**: the thread streaming channels |

How runs and threads behave:
- **Runs** always stream (`graph.astream`) and keep their events. Waiting, streaming live and replaying a
  finished run read the same record. The stream modes are `values`, `messages`, `updates` and `custom`.
- **Threads** belong to the agent of their first run. A run without a thread gets a temporary one, deleted when
  it ends.
- **Errors** are the spec's `ErrorResponse`: `{code, message}`.

| A2A | |
|---|---|
| the agent card | one card; each agent is a skill, tagged `tenant:<id>` for each tenant it serves (its metadata `tenants`) |
| `SendMessage` (JSON-RPC, `A2A-Version: 1.0`) | runs the agent named by the message's metadata `agent_id`, or the default |
| contexts | an A2A `contextId` is a thread id, so a conversation's later messages continue its thread |
| results | the agent's last message is the task's artifact; a run waiting for input leaves the task `INPUT_REQUIRED`, with what it asks as data |
| answers | a message with `decisions` or `resume` in a data part resumes the thread (Approvals, above) |

| LangGraph SDK (`routers/langgraph_runs.py`) | |
|---|---|
| `POST /threads/{id}/runs` | a background run on the thread; answers LangGraph's `Run` |
| `GET /threads/{id}/runs`, `GET /threads/{id}/runs/{run_id}` | the thread's runs, newest first (`limit`, `offset`, `status`), and one of them |
| `POST /threads/{id}/runs/{run_id}/cancel` | 202, or with `wait=1` the run's outcome once it has stopped |
| `POST /threads/{id}/runs/wait`, `/runs/stream` | a run and its outcome (the thread's values, with `__interrupt__` or `__error__`), or its events (SSE, opening with `metadata`) |
| `POST /threads`, `GET /threads/{id}` | Agent Protocol's: they take and answer what the SDK sends and reads |
| `GET /threads/{id}/runs/{run_id}/stream`, `/join` | join a run: its events from the first (SSE), or its outcome once it ends |

| LangSmith Studio (`routers/langgraph_assistants.py`) | |
|---|---|
| `GET /info` | the server and its `flags` (`assistants` on, no `crons`, `langsmith` when tracing is on); open, as `/agents/search` is |
| `POST /assistants/search`, `/assistants/count`, `GET /assistants/{id}` | the agents as LangGraph assistants: `assistant_id` = `graph_id` = the agent id (`agent@version` as runs), filtered by `graph_id`, `name`, `metadata` |
| `GET /assistants/{id}/graph`, `/schemas`, `/subgraphs[/{ns}]`, `POST /assistants/{id}/versions` | its drawable graph (`xray`), its input, output, state and context schemas, its subgraphs' schemas, and the one version it is served at |
| `POST /assistants`, `PATCH`/`DELETE /assistants/{id}` | 405: an agent is defined by its source or the registry, never here |
| `POST /threads/count` | how many of the caller's threads a search finds |
| `GET /threads/{id}/state[/{checkpoint_id}]`, `POST /threads/{id}/state/checkpoint` | the thread's state (LangGraph's `ThreadState`: values, `next`, checkpoint and parent, tasks, interrupts), now or at a checkpoint; `subgraphs` adds theirs |
| `POST /threads/{id}/state` | update it (`values`, `as_node`, from a `checkpoint`): a new checkpoint, which a run then continues from; 409 while a run is in flight |
| `POST /threads/{id}/history` | its checkpoints as `ThreadState`s, newest first (`limit`, `before`, `metadata`, `checkpoint`) |

Studio connects from the browser (LangSmith → a trace → **Run in Studio**, or Studio → connect to a local endpoint): its
Base URL is this server's public address and its custom headers are the caller's, e.g. `Authorization: Bearer <key>`
and, behind Cloudflare Access, `CF-Access-Client-Id` / `CF-Access-Client-Secret` (a service token). The browser
sends a CORS preflight first: whatever is in front (the cluster's Gateway) answers it for `https://smith.langchain.com`.

| Events (`webhooks.py`) | |
|---|---|
| `POST /webhooks/{source}` | a webhook from a source `APS_WEBHOOKS` names, checked by its signature and published as an event (Events, below): 202 with the event's id and subject; 401 for a bad signature, 404 for a source it doesn't name, 503 without events |
| `POST /events` | a platform's own event, with its key: `{"kind", "data", "id"?}` as `<platform_id>.<kind>` in its tenant (Events, below): 202 with the event's id and subject; 403 for anyone but a platform, a platform named like a source the server speaks for, or the policy's refusal; 400 for a bad event, 413 past 64 KiB, 503 without events |

These are the LangGraph SDK's compatibility surface: `langgraph-sdk` clients, and Deep Agents' async subagents
(`AsyncSubAgent(name=..., description=..., graph_id=<agent id>, url=<this server>)`) with them, start, check,
update and cancel this server's agents. They are LangGraph Platform's paths, not Agent Protocol's, so they are not in
`openapi.json` and have no generated models. Every run they start goes through the registry like any other: the
same `agent.run` check (and `ask.answer` for a resume `command`), the same events, the same records.
- **`assistant_id`** names the agent. `agent@version` runs the agent before the `@`: versions are resolved by the
  registry's agent ids, so the whole string is kept in the run's metadata.
- **Statuses** are LangGraph's: `pending` until the graph starts, `running` while it runs, then `success`, `error`
  (the Run's `error` says why) or `interrupted` (paused for a person, or cancelled). Runs have no time limit, so
  none ends in `timeout`. The Agent Protocol routes show a running run as `pending`: their spec has no `running`.
- **`multitask_strategy`**, for a thread with a run in flight: `enqueue` (start once it has ended; the default, as
  on LangGraph Platform), `reject` (409, and the default on the Agent Protocol routes, whose spec has no strategy),
  `interrupt` (cancel it, and start once it has stopped), `rollback` (the same as `interrupt` here: the
  checkpointer keeps what the cancelled run wrote). It applies once the policy allows the new run, so a caller who
  may not run the agent cannot cancel its run that way either.
- **No effort:** a run has no reasoning effort. Each model runs as its model card says (agent-harness). A body that
  still sets `config.configurable.effort` or `context.effort` is a 400 (`bad_effort`) that says what to drop.
- **Run options:** `context`, `interrupt_before`, `interrupt_after` and `durability` go to the graph's `astream`
  as they are, and `checkpoint` (or `checkpoint_id`) starts the run from that checkpoint.
- **Accepted and not applied:** the run body's `webhook`, `after_seconds` and `on_disconnect`, and the thread
  body's `ttl` and `supersteps`.

## Run it

```sh
cd server
python -m venv .venv && .venv/bin/pip install -e ".[dev,postgres]"
.venv/bin/python -m ap_server --port 2026     # the echo agent, everything in memory
.venv/bin/pytest                              # the suite; every JSON answer is checked against the spec
```

| Variable | Default | What |
|---|---|---|
| `APS_AGENTS` | the echo agent | `[{"agent_id": "general", "graph": "package.module:attribute", "description": "..."}]`: a compiled graph, or a function returning one |
| `APS_PUBLIC_URL` | `http://localhost:2026` | where other agents reach this server (the A2A card) |
| `APS_DATABASE` | unset: memory | a Postgres DSN for LangGraph's checkpointer and store, so threads, their records and runs survive restarts |
| `APS_STORE_INDEX` | unset: no index | `package.module:factory`: `factory(env)` gives the store's vector index (LangGraph's `index`), or None. agent-harness's `agent_harness.backend.store:server_index` uses the fleet's embedding model (`HARNESS_EMBED_*`), so its agents' `/knowledge/` and `/library/` are searched by meaning; `setup()` creates the pgvector index, so the database needs the `vector` extension |
| `APS_POLICY` | unset: allow everything | a Cedar policy file (from git, reviewed by PR); anything it doesn't forbid is allowed |
| `APS_TOOLS` | `[]` | `[{"name": "harness.board", "effect": "edit", "egress": []}]`: the tools as the policy sees them |
| `APS_AGENT_SOURCE` | unset | `package.module:factory`: `factory(store)`, or its awaitable, is an agent source over the server's store; agent-harness's is `agent_harness.agents.serving:source` |
| `APS_TENANTS` | `{}` | a person's tenant by address or domain: `{"alice@example.com": "acme", "@example.com": "acme"}` |
| `APS_DEFAULT_TENANT` | `default` | the tenant of a person `APS_TENANTS` doesn't name |
| `APS_ANY_TENANT` | `[]` | whom a caller may act for and act in any tenant, with `X-Tenant`: `["owner@example.com", "platform:schedule"]` |
| `APS_PLATFORM_KEYS` | `{}` | `{"<sha256 of the key, hex>": {"platform_id": "resume", "tenant_id": "acme"}}` |
| `APS_CF_ACCESS_TEAM`, `APS_CF_ACCESS_AUD` | unset: the email header names people | Cloudflare Access's team (`quantlay` or its domain) and the application's audience tag |
| `APS_TOKEN_SECRET` | unset: a key per process | signs run tokens; set it so tokens outlive a restart and work across replicas |
| `APS_TOKEN_TTL` | `43200` | how long a run token lasts, in seconds |
| `APS_SSE_HEARTBEAT_SECONDS` | `15` | how long a run's event stream may be quiet before it sends a `: keepalive` comment (a run is quiet while it waits its turn, and while its grader thinks in a run of its own), so a client that bounds silence is bounding a dead server and not a slow run |
| `APS_TRACES` | `1` | `0` keeps no trace of runs; otherwise each run's trace is kept for the tuning loop (below) |
| `APS_MODEL_PRICES` | unset: no `cost` | `{"nemotron-3-super": {"input": 0.12, "output": 0.6, "cache_read": 0.03}}`: dollars per million tokens, by model name (`cache_read` is optional: without it cache hits cost the input price). Each trace's `cost` adds its calls up at these prices (below). The models are self-hosted, so the prices are the owner's |
| `APS_FEEDBACK` | `1` | `0` posts no decisions to LangSmith; otherwise, when `LANGSMITH_API_KEY` is set and `LANGSMITH_TRACING` (or `LANGCHAIN_TRACING_V2`) is true, each decision a person gives a paused run is posted as feedback (below) |
| `APS_LANGFUSE` | `1` | `0` traces no run to Langfuse; otherwise, when the keys and an address below are set, each run is also traced there, except a held-out eval run (Langfuse, below) |
| `APS_LANGFUSE_PUBLIC_AGENTS` | unset: no trace is public | comma-separated agent ids, `resume-ask`: a run of an agent listed here has its Langfuse trace marked public, so anyone with the trace's link opens it without signing in. Matched by the agent's id without its version, exactly (`resume-ask-eval-haiku` is another agent, public only if listed); a held-out eval run is not traced at all (Langfuse, below) |
| `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY` | unset: no Langfuse | the Langfuse project's keys. The cluster sets them from the optional secret `agent-server-langfuse` |
| `LANGFUSE_BASE_URL`, `LANGFUSE_HOST` | unset: no Langfuse | where Langfuse is, `http://langfuse-web.langfuse.svc.cluster.local:3000` in the cluster. `LANGFUSE_BASE_URL` wins; `LANGFUSE_HOST` is the SDK's older name for it. Without one, nothing is sent (the SDK's own default is Langfuse Cloud) |
| `APS_DECISION_LOG` | `1` | `0` keeps no log of the policy's decisions (The policy, above) |
| `APS_DECISION_LOG_DAYS` | `90` | how many days the decision log keeps a record; `0` keeps them for ever |
| `LANGSMITH_REVISION_ID` | unset: `unknown` | the harness image's revision: a run's LangSmith metadata `aps_revision` and its trace's `revision` |
| `APS_SCHEDULES` | `[]` | `[{"agent_id": "harness-engineer", "every_minutes": 360, "tenant_id": "...", "input": {...}}]`: runs the server starts on its own (below) |
| `APS_NATS_URL` | unset: no events | the NATS server whose JetStream carries events (below), `nats://nats.infra.svc.cluster.local:4222` in the cluster |
| `APS_NATS_USER`, `APS_NATS_PASSWORD` | unset | its user, in the `HARNESS` account |
| `APS_EVENTS_PREFIX` | `hx.dev` | the subject space, `hx.<env>`: events are `<prefix>.events.<tenant>.<source>.<kind>` |
| `APS_EVENTS_MAX_AGE_DAYS`, `APS_EVENTS_REPLICAS` | `14`, `1` | how long the stream keeps an event, and its replicas (`3` on the cluster's three NATS servers) |
| `APS_WEBHOOKS` | `{}` | `{"github": {"tenant": "estate-internal", "secret_env": "APS_WEBHOOK_GITHUB_SECRET"}}`: the signed webhooks `POST /webhooks/{source}` takes in as events, each with its tenant and the variable holding its secret (below) |
| `APS_DATABASE_EVENTS` | `{}` | the Postgres `NOTIFY` channels in `APS_DATABASE` the server publishes as events, `{"<channel>": {"tenant", "source"}}`, and `<source>.listening` at each (re)connect (Events, below) |
| `APS_SUBSCRIPTIONS` | `[]` | the server's own subscriptions, `[{"tenant_id", "agent_id", "pattern", "match"?, "input"?, "concurrency"?, "coalesce"?, "any_tenant"?, "acting_for"?, "note"?}]`: each event one matches starts a run of its agent with its input, at most `concurrency` at once (Events, below) |

The image (`Dockerfile`) is the harness's platform image plus this package, serving on 2026.

`python -m ap_server --check [--env deployment.json]` checks a deployment's settings without starting the server: it
parses each setting above and loads everything they name (the `APS_AGENTS` graphs, the agent source, the store's
index, the policy file), as starting does before it connects to anything, and exits 1 when the server would not start
with them or they name something this image doesn't have. `--env` lays a deployment's settings over the environment:
`{"env": {...}, "secrets": [names a secret holds], "unlisted": bool}`; a setting a secret holds counts as set and
isn't parsed (`check.py`). quantlay-infra runs it in the image a change would deploy (below).

## In the cluster

`agent-server` in quantlay-infra's `platform/agent-harness` runs this image with the harness's agents
(`APS_AGENT_SOURCE=agent_harness.agents.serving:source`). Clients reach it by its private name,
`agent-server.harness.internal:2026`, a pinned ClusterIP on the cluster's 10.43 network.

CI (`.github/workflows/server.yml`) builds and promotes it the way agent-harness's `platform.yml` builds the
harness, on the cluster's own runner (scale set `agent-protocol`, quantlay-infra `platform/arc`):

| Step | What |
|---|---|
| plan (`ci/server_image.py`) | reads the platform image quantlay-infra pins for the harness and the server image it pins, and builds only when the server's tree (`HEAD:server`) or that platform image has moved (the image's `org.opencontainers.image.base.name` label names its base) |
| build | `buildctl` through the shared buildkitd, `--build-arg BASE=<the pinned platform image>`, pushed to `registry.local:5000/agent-harness/agent-server` |
| fits (`ci/fits_infra.py`) | runs quantlay-infra's deploy check (its `ci/deploy_check.py`) with the new image against the settings infra's main gives the server: an image that wouldn't start with them, or misses something they name, isn't promoted, and the next tick tries again, so it lands once the settings it needs do |
| promote (`ci/promote.py`, the script every repository carries) | commits the digest and the server's tree to `platform/agent-harness/kustomization.yaml`; Flux rolls `agent-server` |

It runs on every push to main that touches the server and every 15 minutes, so a new harness image reaches the
server within a tick; `workflow_dispatch` with `force` rebuilds regardless.

The other half is quantlay-infra's: a pull request there that changes what the server runs is checked the same way
against the image main pins, and waits until that image can run it (quantlay-infra `ci/deploy_stage.py`). Between
them, a setting waits for the image it needs, and an image for the settings it needs.

## Traces and schedules

**Traces** (`traces.py`). When a run ends, the server keeps its trace in its own store, under `("aps", "traces")`,
as a file Deep Agents' `StoreBackend` reads: `/<YYYY-MM-DD>/<agent_id>/<run_id>.json`. A trace has:
- the run, the agent version and its listing's metadata;
- the tenant and the kind of caller (a platform by its id), never which person;
- `metadata`: the run's metadata as its LangSmith trace has it (below), without the keys that name an owner or a
  person (`tenant_id`, `user_id`, `agent_id`, `acting_for`, an email address). The caller's own labels are in it:
  `dataset`, `dataset_version`, `eval_split`, `example_id`, `corpus_*`. A trace whose `metadata.eval_split` is
  `heldout` is kept apart, under `("aps", "heldout-traces")`: beside the tuning loop's namespace, not under it, so the
  loop's `/traces/` mount never lists a held-out run (and its scan skips one anyway);
- `revision` (`LANGSMITH_REVISION_ID`) and `server_version` (this package's), `unknown` when not known;
- how the run ended and how long it took (`duration_s`, null when it never started), with its error events;
- its input, and for a resume each tool call a person was asked about with the decision they gave, when and how long
  they took (`asked_at`, `answered_at`, `wait_s`, `asked_run_id`);
- the messages the run added: text cut at 20,000 characters a part, tool calls and results, reasoning, the
  answering model and its routing decision, token usage;
- what it stopped for;
- its tokens by model (`usage`), from every model call it made, summaries and routing calls included;
- `calls`, one per model call, and the run's `cost`;
- `policy`: what its policy checks decided.

**Usage.** LangChain's usage callback (`UsageMetadataCallbackHandler`) is on every run, so each model call the run
makes is counted, by model, into the run's `usage`:
- input, output and total tokens;
- prefix-cache hits (`input_token_details.cache_read`) and reasoning (`output_token_details.reasoning`), where the
  model reports them, as agent-harness's fleet models do.

The run's record keeps it, and so do its trace and its `runs.<status>` event.

**Calls and cost** (`calls.py`). A second callback, beside the usage one, records each model call, chat or not:

```json
{"model": "nemotron-3-super", "started_at": "2026-11-30T10:00:01.2+00:00", "latency_s": 2.41,
 "input_tokens": 1210, "output_tokens": 88, "total_tokens": 1298, "cache_read": 1024, "reasoning": 31, "error": null}
```

- `model` is the one that answered (the response's `model_name`), else the one the call asked for, else null.
- A count the model doesn't report is null. A call that failed has its `error` and no tokens.
- `cost` is `{"usd", "by_model", "unpriced"}`: the calls at `APS_MODEL_PRICES` (dollars per million tokens, by exact
  model name). Cache hits are part of the input, priced at `cache_read` when the model has that price. A model with
  no price is in `unpriced` and adds nothing. Without `APS_MODEL_PRICES`, `cost` is null.

**Policy** (`policy.Recorder`). `policy.counts` is every check the run made, by answer (`allow`, `ask`, `deny`).
`policy.decisions` lists only the decisions the default didn't make, each `{action, resource: {type, name}, effect,
rules, at}`, the first 1,000 of a run (the counts go on counting). The same decisions are in the decision log, with
who made them (The policy, above). A run a restart resumed counts the checks made since.

**LangSmith.** Every run's trace in LangSmith carries labels that find it and group it, in its metadata (the server's
values replace any a caller sent) and tags:

| Metadata | Tag | |
|---|---|---|
| `aps_tenant` | `tenant:<tenant>` | the run's tenant |
| `aps_caller` | `caller:<kind>` | `person`, `platform`, `agent` or `anonymous` |
| `aps_platform` | `platform:<id>` | the platform's id; left out when a platform didn't call |
| `aps_agent` | `agent:<id>` | the agent without its version |
| `aps_agent_version` | | the version it ran (`researcher@3`); an agent that has none is its id |
| `aps_revision` | | `LANGSMITH_REVISION_ID`, else `unknown` |
| `aps_server` | | this package's version, else `unknown` |
| `aps_run_id`, `aps_resumed` | | the run, and a part a restart resumed (above) |

A caller's own tags stay. Its metadata stays too, whether it sent it as the body's `metadata` (the only place Agent
Protocol's routes take it) or as LangGraph's `config.metadata`, and `config.metadata` wins when both name a key. The
keys that name an owner or a person are dropped from both (`traces.without_people`): never a person in a tag or in
metadata. LangGraph copies a run's metadata into each of its checkpoints, so they carry the labels too. The policy
recorder is no part of it: it is inside the `RunPolicy` object, which no config value copies.

**Langfuse** (`langfuse_traces.py`). Beside LangSmith, every run is also traced in the self-hosted Langfuse v4 the
harness's evals and online evaluators read. Langfuse's LangChain callback handler (`langfuse.langchain.CallbackHandler`,
Python SDK 5.x, which needs a Langfuse server of 4.59 or later) is added to the run's own callbacks, so LangSmith's
tracing is as it was. It is on when `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY` and an address (`LANGFUSE_BASE_URL`,
else `LANGFUSE_HOST`) are set and `APS_LANGFUSE` is not `0`. The trace carries the run's labels:

| Langfuse | What |
|---|---|
| trace id | the run's id hashed: the first 16 bytes of its SHA-256, in hex (`langfuse_traces.trace_id_of`), which is what `Langfuse.create_trace_id(seed=run_id)` returns. A client that has a run's id (the stream's `metadata` event gives it) finds the run's trace, or links its eval results to it, by computing the same |
| session | the thread's id: the runs of one conversation are one session |
| user | the run's tenant, `tenant:<tenant>`, or for a platform's run `platform:<id>`; never a person |
| tags | the server's tags above and the caller's own, less any that holds an email address |
| metadata | `aps_*` and the caller's own labels (`dataset`, `dataset_version`, `eval_split`, `example_id`, ...), less the keys that name a person (`traces.without_people`) and any `langfuse_*` key |

A held-out eval run (`metadata.eval_split` is `heldout`) is not traced to Langfuse at all, so the production traces its
online evaluators and the tuning loop read never hold one; the eval runner logs its experiments there on its own. A run
that stopped for a person and was resumed is two traces in one session, one for each part (two runs, two ids); a run a
restart stopped and the server ran again is one trace, with a root observation for each part. Langfuse never fails or
slows a run: the SDK records spans in memory and sends them from a thread of its own, giving up on a batch after 5
seconds, so a Langfuse that is down or has no project costs the run nothing and loses its spans; a handler that can't be
made is logged once and the server stops tracing to Langfuse; a handler that raises during a run is logged by LangChain
and the run goes on. When the server stops it flushes what the SDK holds for at most 5 seconds. The `langfuse` package
is imported when the first run is traced: the image installs it (the Dockerfile pins it).

A trace is private to the Langfuse project's members unless the run's agent is one `APS_LANGFUSE_PUBLIC_AGENTS` lists.
For those runs the handler marks the trace public (`langfuse_traces.is_public`; the root observation's
`set_trace_as_public()`, the trace attribute `langfuse.trace.public`), and Langfuse then shows the whole trace (its
inputs, outputs, tool calls and metadata) to anyone who has the trace's URL, which a client builds from the run's id
(`trace_id_of`). The agent is matched by its id without the version (the `agent:` tag, LangGraph's `assistant_id`): a new
version of a listed agent stays public, and `resume-ask@3` in the setting matches nothing. Empty or unset, nothing is
public. If the Langfuse organization has turned public sharing off, Langfuse ignores the flag and the trace stays
private.

**Feedback** (`feedback.py`). When a trace with answers is written, and LangSmith tracing is on (`LANGSMITH_API_KEY`,
and `LANGSMITH_TRACING` or `LANGCHAIN_TRACING_V2` true), each decision is posted as feedback `human_decision` on the
run that stopped for the person (`asked_run_id`: a run's id is its trace's), else on the run that resumed. Its
`value` is the decision's type, its `score` 1.0 for `approve` and 0.0 for the rest, its `comment` the tool's name.
`APS_FEEDBACK=0` turns it off. It is posted on two threads of its own after the run has ended, and every error is
logged and dropped: a LangSmith that is down, or has no plan (403), never fails or slows a run. The `langsmith` package is
imported when the first is posted: the image has it from the harness's platform image.

agent-harness's tuning loop reads the traces (its `tuning/`). No client can: the store routes keep every namespace
under the caller's tenant, and `aps` is no tenant. Writing a trace never fails its run.

**Schedules** (`schedules.py`). `APS_SCHEDULES` lists runs the server starts on its own, every `every_minutes`,
each on a new thread. They run as the scheduler: `Platform::"schedule"` to the policy, in the schedule's
`tenant_id` (else `APS_DEFAULT_TENANT`). A schedule whose last run is still going skips its turn. The harness's
tuning loop is one: `harness-engineer`, every few hours.

## The run queue

Every run waits its turn before it starts (`queue.py`; `APS_QUEUE=0` turns it off), so a burst of work queues
instead of jamming the models:

- **JetStream holds the queue.** A run that is ready to start is a message on `<prefix>.queue.<lane>.<model>` in the
  work-queue stream `<prefix>-queue` (in the process, without NATS); a durable consumer per lane and model takes
  them in order, and a restart queues again the runs it stopped.
- **Fed as the model has rooms, in parallel.** The agent source names the model each agent calls (`arm`) and how
  many rooms its server has free (`rooms`). agent-harness reads them from vLLM: its `--max-num-seqs` less what it
  is running and holding. For each model the server lets in as many waiting runs as there are free rooms, all at
  once, and the next as soon as a room frees. A run let in holds its room until its first model call reaches the
  server (or it ends), so a burst never takes more rooms than there are. An agent that calls no model starts at once.
- **Live before loop.** Runs that act for `platform:loop` (an `APS_LOOPS` loop's runs, and the members and
  evaluations they start) are `loop`; every other run is `live`, a loop's work that a live run starts included.
  Live runs take the rooms first; loop runs go into rooms no live run is waiting for.
- **A waiting run says so.** It stays `pending`, and its views carry `queue`: `lane`, `model`, `position` (1: next)
  and `since`. A team leader checking a member sees that it is queued, not stuck.

## Events

Agents follow what happens around them, a pull request merged, checks that failed, another agent's report, on NATS
JetStream (`events.py`), and are woken by it. Set `APS_NATS_URL` to turn events on.

**An event** is one JSON message, `{"id", "tenant", "source", "kind", "at", "data", "origin"}`, on
`<prefix>.events.<tenant>.<source>.<kind>`, in the stream `<prefix, dots as dashes>-events` (`hx-prod-events`),
which keeps it `APS_EVENTS_MAX_AGE_DAYS`. `source` says where it came from and `kind` what happened. `data` holds
its fields, shaped by its kind. `origin` names the run that wrote it, when a run did. Each publish carries the
event's id as `Nats-Msg-Id`, so a webhook delivered twice is one event.

**What publishes:**
- **Webhooks** (`webhooks.py`). A source is a name in `APS_WEBHOOKS` with its tenant and the variable holding its
  secret. Its sender signs the body with HMAC-SHA256. GitHub signs in `X-Hub-Signature-256`; any other source in
  `X-Signature-256`, or the header its `signature` names.
  - GitHub's events are `github.<event>.<action>` with the fields an agent acts on: repository, number, title,
    author, state, head SHA, conclusion, a comment's text. A pull request closed with its merge is
    `github.pull_request.merged`. `X-GitHub-Delivery` is the event's id.
  - Any other source names its kind in `X-Event-Kind`, or the body's `kind` or `type`; its data is the body.
- **Platforms**, with their key: `POST /events`, `{"kind": "game.ready", "data": {...}, "id": "..."}`. A
  platform's events are `<platform_id>.<kind>` in its key's tenant, so it speaks only as itself, where its key
  belongs. `id` makes a repeat the same event. The policy is asked first (`event.publish`, the event as
  `Event::"<platform_id>.<kind>"`), and a platform named like a webhook, `runs` or `agent` can't post.
- **Every run, as it ends:** `runs.<status>` (`success`, `error`, `interrupted`), with its run, thread, agent and
  tokens by model (`usage`).
- **Agents**, through their run's handle: `agent.<agent_id>.<kind>`, such as agent-harness's typed reports
  (`agent.harness-engineer.pull_request_report`). The handle names the agent, so one agent can't speak as another.

**What subscribes.** Each run's config carries `aps_events`, its handle on events (`RunEvents`), in its tenant and
as its agent. The handle can `publish`, `subscribe(pattern, match=, wake=, note=)`, `unsubscribe`, list
`subscriptions()`, and read `recent(pattern)`. agent-harness's `harness.events` tools are the model's side of it.

A subscription is a record in the store, under `("aps", "subscriptions", tenant)`. It holds:
- a pattern over `<source>.<kind>`, with NATS's wildcards (`*` one part, `>` the rest);
- the fields the event's data must have (`match`, say `{"repo": "o/r"}`);
- the thread to wake, or none.

The server declares its own in `APS_SUBSCRIPTIONS`, for an agent a platform's events should start:

    APS_SUBSCRIPTIONS='[{"tenant_id": "quantlay-research-lab", "agent_id": "quantlay-research-team",
                         "pattern": "quantlay-research.game.ready", "input": {"workflow": "quantlay-game-report"},
                         "concurrency": 1, "note": "the game's report"}]'

Besides the pattern and `match`, a declared subscription gives its runs more input (`input`, here the workflow they
follow) and holds them to `concurrency` at once. Its id is `decl-` and a digest of its tenant, agent, pattern,
match and input, the same in every process.

A reconciler (an agent that reads the whole state and acts on what it finds) declares three more settings:
`coalesce` (while one of its runs waits to start, a matching event starts no other: that run sees the change too),
`any_tenant` (it hears every tenant's events, and runs in its own) and `acting_for` (the `platform:<id>` its runs act
for, so the policy and `APS_ANY_TENANT` name it alone). `match` takes dotted keys (`{"metadata.board": "dispatch"}`),
and a run's end (`runs.<status>`) carries the run's `metadata`; an A2A message sets some with its metadata's
`run_metadata` (names to short text, numbers or true/false), so a reconciler follows the runs it started.

**Events from the database** (`notify.py`). An application that keeps its data in the server's database announces a
change with Postgres `NOTIFY`, and the server publishes it as an event, so whoever acts on it does so as it happens
rather than on a schedule:

    APS_DATABASE_EVENTS='{"work_board": {"tenant": "estate-internal", "source": "board"}}'

A notification's payload is a JSON object: its `kind` (else `changed`) and `id` (else a new one) name the event
`<source>.<kind>` in the channel's tenant, and the rest is its data. `NOTIFY` keeps nothing for a listener that isn't
there, so each time the server (re)connects it publishes `<source>.listening`, and a reconciler subscribed to that
catches up on whatever changed while it wasn't listening.

The server's durable consumer, `aps-deliveries`, keeps its place while the server is down. It hands each event to
every matching subscription in the event's tenant, as a run whose message is the event:
- **Which thread.** The run goes on the subscription's thread, after any run there (`enqueue`), so the agent picks
  up where it was. When the subscription wakes none, or its thread waits on a person, it goes on a thread of its
  own, one per event and subscription (`delivery_thread`, a UUID5 of the tenant, event and subscription).
- **With the event.** The run's message is the event, and its config carries it as `aps_event` (the server's,
  never a body's), so the agent reads the event's fields as data.
- **How many at once.** A declared subscription's `concurrency` holds its runs `pending` while that many are
  running; they take their turns in the order their events came, across a restart too.
- **As whom.** The platform caller `events` (`Platform::"events"` to the policy), acting for whoever's run
  subscribed. The thread stays theirs.
- **Loops.** An agent's own events never wake it. Runs that wake each other through their events stop after ten in
  a row (`MAX_HOPS`; a run's metadata `event_hops` counts them).
- **One run per event and subscription.** Each run keeps its `event_id` and `subscription_id`, so an event
  JetStream delivers again (a restart before its ack, another subscription's run that couldn't start) starts a run
  only for the subscriptions still without one, in this process or the next. An event whose run couldn't start
  comes back, up to five times; one that arrives while the server stops comes back to the next process. A run the
  server refuses (the agent is gone, the policy forbids it) isn't tried again.

**In the cluster** it needs:
- **A `HARNESS` NATS account** with JetStream, and a user for the server (`APS_NATS_USER`, `APS_NATS_PASSWORD`).
  The subject space is `hx.<env>.>`, and the server makes its stream on start.
- **A public path to `POST /webhooks/*`**, outside Cloudflare Access: the signature is its authentication.
- **The webhook itself.** For GitHub, a repository or organization webhook on that path, JSON, with the secret in
  `APS_WEBHOOK_GITHUB_SECRET`. Its events are pull requests, reviews, issue comments, check suites, workflow runs
  and pushes.

## Not here yet

- **Expiring threads.** A thread TTL per tenant (the thread body's `ttl` is accepted and not applied), so
  episodes don't grow without bound.
- **Store items per person.** The store routes keep each tenant apart; inside a tenant, any caller can read any
  person's namespace.
- **A run's events after a restart.** Records come back; the events of a finished run don't.
- **The thread streaming channels.** `POST`/`GET /threads/{id}/stream` and the other `/commands`, speaking the
  streaming protocol in `../streaming/`. Until then, `input.requested` comes on the run's own stream.
- **The rest of the LangGraph SDK's paths.** Assistants made or changed through the API (they come from the
  source), an agent source's older versions as assistant versions, a run's `DELETE` by id, and crons.
- **A2A's `security_schemes`** on its card, naming the bearer keys and tokens it takes.
- **The policy at work in the harness.**
  - The sandbox's `execute` checks `command.run`.
  - The web and browser tools check `web.fetch`.
- **Asking before a run.** An `agent.run` rule that asks is refused for now (403 `policy_ask`).
- **Moving the ops service's routes over.** The estate, Kubernetes, delivery, asks and audit.

## Licenses

Agent Protocol, its spec, stubs and tooling are LangChain's, MIT (`../LICENSE`).
