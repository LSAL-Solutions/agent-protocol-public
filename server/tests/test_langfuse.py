"""Langfuse: each run is also traced to a self-hosted Langfuse, beside LangSmith, with the run's labels and never a
person; a held-out eval run is not; a trace is public only for the agents `APS_LANGFUSE_PUBLIC_AGENTS` lists; and
Langfuse failing, or being absent, never fails or slows a run. Langfuse is never called: the handler and the client are
injected, and the real SDK's handler writes to an in-memory exporter. A run's trace has an id of its own, the run's id
hashed, which a client computes from the run id to find the trace."""

import hashlib
import json
import logging
import re
import threading
import time
import uuid

import pytest
from langchain_core.callbacks import BaseCallbackHandler, UsageMetadataCallbackHandler
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.store.memory import InMemoryStore
from test_approvals import LEO, mailer_agent, resume, say, started
from test_evidence import EVAL, PLATFORM, capturing_graph
from test_traces import client_for, kept, metered_graph

from ap_server import langfuse_traces, traces
from ap_server.langfuse_traces import RunTraces
from ap_server.registry import AgentSpec, Registry, ToolSpec

pytestmark = pytest.mark.anyio

ENV = {"LANGFUSE_PUBLIC_KEY": "pk-lf-test", "LANGFUSE_SECRET_KEY": "sk-lf-test",
       "LANGFUSE_BASE_URL": "http://langfuse-web.langfuse.svc.cluster.local:3000"}
LANGFUSE_VARIABLES = ("APS_LANGFUSE", "APS_LANGFUSE_PUBLIC_AGENTS", "LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY",
                      "LANGFUSE_BASE_URL", "LANGFUSE_HOST")
PUBLIC = "langfuse.trace.public"  # the span attribute the SDK sets for a public trace, which Langfuse reads


@pytest.fixture(autouse=True)
def no_langfuse(monkeypatch):
    """Nothing here reaches Langfuse or LangSmith: their settings are out of the environment unless a test sets them."""
    for name in (*LANGFUSE_VARIABLES, "LANGSMITH_API_KEY", "LANGSMITH_TRACING", "LANGCHAIN_TRACING_V2", "APS_FEEDBACK"):
        monkeypatch.delenv(name, raising=False)


class Spy(BaseCallbackHandler):
    """A LangChain handler in Langfuse's place: it notes the trace id, whether it was told to make the trace public,
    and the labels it was made with, and what its root chain was told."""

    def __init__(self, trace_id=None, public=False, **labels):
        self.trace_id, self.public, self.labels, self.roots = trace_id, public, labels, []

    def on_chain_start(self, serialized, inputs, *, parent_run_id=None, tags=None, metadata=None, **kwargs):
        if parent_run_id is None:
            self.roots.append({"tags": tags, "metadata": metadata})


class Raises(BaseCallbackHandler):
    """A handler that raises at every event, so a run's graph, its model calls and its end all meet it."""

    def on_chain_start(self, serialized, inputs, **kwargs):
        raise RuntimeError("langfuse chain start")

    def on_chat_model_start(self, serialized, messages, **kwargs):
        raise RuntimeError("langfuse model start")

    def on_llm_end(self, response, **kwargs):
        raise RuntimeError("langfuse model end")

    def on_chain_end(self, outputs, **kwargs):
        raise RuntimeError("langfuse chain end")


class Client:
    """A Langfuse client that sends nothing: it keeps its settings and counts its flushes."""

    def __init__(self, **settings):
        self.settings, self.flushed = settings, 0

    def flush(self):
        self.flushed += 1


class Hung(Client):
    """A Langfuse client whose flush doesn't return until `released` is set."""

    def __init__(self, **settings):
        super().__init__(**settings)
        self.released = threading.Event()

    def flush(self):
        self.flushed += 1
        self.released.wait(30)


def traced(env=ENV, client=Client, **given):
    """A Langfuse over `env` whose handlers are `Spy`s and whose client is `client`. Returns it with what it made."""
    made = {"handlers": [], "clients": []}

    def handler(**labels):
        made["handlers"].append(Spy(**labels))
        return made["handlers"][-1]

    def make(**settings):
        made["clients"].append(client(**settings))
        return made["clients"][-1]

    return RunTraces(env, client=make, handler=handler, **given), made


def registry(langfuse, graph=None, **kwargs):
    r = Registry([AgentSpec("capture", graph or capturing_graph([]))], **kwargs)
    r.runs.langfuse = langfuse
    return r


def registry_of(langfuse, *agents):
    """A registry whose agents (each one the capturing graph) are `agents`, ids that may be one another's eval siblings."""
    graph = capturing_graph([])
    r = Registry([AgentSpec(agent, graph) for agent in agents])
    r.runs.langfuse = langfuse
    return r


async def run(client, agent="capture", **body):
    done = await client.post("/runs/wait", headers=LEO, json={"agent_id": agent, "input": {"n": 1}, **body})
    assert done.json()["run"]["status"] == "success"
    return done.json()["run"]


# ---- when it is on ----


@pytest.mark.parametrize(
    ("env", "on"),
    [
        (ENV, True),
        ({**ENV, "APS_LANGFUSE": "1"}, True),
        ({**ENV, "APS_LANGFUSE": "0"}, False),
        ({k: v for k, v in ENV.items() if k != "LANGFUSE_PUBLIC_KEY"}, False),
        ({k: v for k, v in ENV.items() if k != "LANGFUSE_SECRET_KEY"}, False),
        ({**ENV, "LANGFUSE_SECRET_KEY": "  "}, False),
        # no address: the SDK's own default is Langfuse Cloud, which no run goes to
        ({k: v for k, v in ENV.items() if k != "LANGFUSE_BASE_URL"}, False),
        ({**{k: v for k, v in ENV.items() if k != "LANGFUSE_BASE_URL"}, "LANGFUSE_HOST": "http://langfuse:3000"}, True),
        ({}, False),
    ],
)
def test_it_is_on_when_its_keys_and_an_address_are_set_and_aps_langfuse_is_not_0(env, on):
    assert langfuse_traces.enabled(env) is on


def test_the_address_is_the_base_url_else_the_older_host():
    assert langfuse_traces.address({"LANGFUSE_BASE_URL": "http://a", "LANGFUSE_HOST": "http://b"}) == "http://a"
    assert langfuse_traces.address({"LANGFUSE_HOST": "http://b"}) == "http://b"
    assert langfuse_traces.address({}) is None


async def test_a_run_gets_the_handler_beside_the_servers_own_callbacks_and_langsmiths_labels_are_as_they_were():
    seen = []
    langfuse, made = traced()
    r = registry(langfuse, capturing_graph(seen))
    async with client_for(r) as client:
        await run(client)
        await run(client)
    assert len(made["handlers"]) == len(made["clients"]) + 1 == 2        # a handler for each run, one client
    for spy, config in zip(made["handlers"], seen, strict=True):
        handlers = config["callbacks"].handlers
        assert spy in handlers
        assert any(isinstance(h, UsageMetadataCallbackHandler) for h in handlers)    # the server's own stay
        assert len(spy.roots) == 1                                        # and it heard the run's root chain
        # Langfuse's session and user are its handler's alone: the labels LangSmith's trace has are as they were
        assert not [k for k in config["metadata"] if k.startswith("langfuse")]
        assert {"tenant:default", "caller:person", "agent:capture"} <= set(config["tags"])
    assert len(await kept(r)) == 2                                         # the store's trace is kept as ever


async def test_the_clients_settings_are_the_environments():
    langfuse, made = traced({**ENV, "LANGFUSE_HOST": "http://old:3000"})
    async with client_for(registry(langfuse)) as client:
        await run(client)
    [settings] = (c.settings for c in made["clients"])
    assert settings == {"public_key": "pk-lf-test", "secret_key": "sk-lf-test", "base_url": ENV["LANGFUSE_BASE_URL"],
                        "timeout": langfuse_traces.EXPORT_SECONDS}
    langfuse, made = traced({k: v for k, v in ENV.items() if k != "LANGFUSE_BASE_URL"} | {"LANGFUSE_HOST": "http://old:3000"})
    async with client_for(registry(langfuse)) as client:
        await run(client)
    assert made["clients"][0].settings["base_url"] == "http://old:3000"


async def test_the_process_environment_is_read_for_each_run(monkeypatch):
    made = []
    r = registry(RunTraces(client=Client, handler=lambda **labels: made.append(labels) or Spy(**labels)))
    async with client_for(r) as client:
        await run(client)
        assert made == []                                                 # nothing is set
        for name, value in ENV.items():
            monkeypatch.setenv(name, value)
        await run(client)
        assert len(made) == 1
        monkeypatch.setenv("APS_LANGFUSE", "0")
        await run(client)
        assert len(made) == 1                                             # switched off again, without a restart


@pytest.mark.parametrize("env", [{**ENV, "APS_LANGFUSE": "0"}, {}, {"LANGFUSE_PUBLIC_KEY": "pk", "LANGFUSE_SECRET_KEY": "sk"}])
async def test_a_run_gets_no_handler_when_it_is_off_or_not_set_up(env):
    langfuse, made = traced(env)
    r = registry(langfuse)
    async with client_for(r) as client:
        await run(client)
    assert made == {"handlers": [], "clients": []}                         # not even a client is made
    assert len(await kept(r)) == 1
    assert await r.runs.stop() is None and langfuse.client is None         # and stopping has nothing to flush


# ---- held-out eval runs ----


async def test_a_held_out_eval_run_gets_no_handler_and_other_eval_runs_do():
    langfuse, made = traced()
    r = registry(langfuse)
    async with client_for(r) as client:
        await run(client, metadata={**EVAL, "eval_split": "dev"})
        assert len(made["handlers"]) == 1
        await run(client, metadata={**EVAL, "eval_split": "heldout"})
        assert len(made["handlers"]) == 1
        # on LangGraph's routes the caller's labels are config.metadata, which wins over the body's
        tid = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        for body_split, config_split, traced_to_langfuse in (("dev", "heldout", False), ("heldout", "dev", True),
                                                             ("heldout", "heldout", False)):
            before = len(made["handlers"])
            done = await client.post(f"/threads/{tid}/runs/wait", headers=LEO, json={
                "assistant_id": "capture", "input": {"n": 1}, "metadata": {**EVAL, "eval_split": body_split},
                "config": {"metadata": {"eval_split": config_split}}})
            assert "__error__" not in done.json()
            assert len(made["handlers"]) == before + traced_to_langfuse
    assert traces.heldout({"eval_split": "heldout"}) and not traces.heldout({"eval_split": "dev"})
    assert not traces.heldout(None) and not traces.heldout({})
    # the run is kept apart in the store as before, and is no different there for Langfuse
    apart = [json.loads(i.value["content"]) for i in await r.store.asearch(traces.HELDOUT_TRACES, limit=100)]
    assert apart and all(t["metadata"]["eval_split"] == "heldout" for t in apart)


# ---- the trace's id ----


def test_a_trace_id_is_the_run_ids_sha256_first_16_bytes_in_hex_the_same_every_time_and_not_another_runs():
    one, other = str(uuid.uuid4()), str(uuid.uuid4())
    trace_id = langfuse_traces.trace_id_of(one)
    assert re.fullmatch(r"[0-9a-f]{32}", trace_id)
    assert trace_id == langfuse_traces.trace_id_of(one) == hashlib.sha256(one.encode("utf-8")).digest()[:16].hex()
    assert trace_id != langfuse_traces.trace_id_of(other)
    # the contract, fixed: SHA-256("abc") starts ba7816bf8f01cfea414140de5dae2223
    assert langfuse_traces.trace_id_of("abc") == "ba7816bf8f01cfea414140de5dae2223"


def test_a_trace_id_is_what_the_sdk_makes_from_the_run_id_as_its_seed():
    sdk = pytest.importorskip("langfuse")
    for run_id in (str(uuid.uuid4()), str(uuid.uuid4()), "abc", "r\u00fcn-1"):
        assert langfuse_traces.trace_id_of(run_id) == sdk.Langfuse.create_trace_id(seed=run_id)


async def test_each_run_gets_a_handler_made_with_its_trace_id_which_a_client_finds_from_the_streams_metadata():
    langfuse, made = traced()
    r = registry(langfuse)
    async with client_for(r) as client:
        tid = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        streamed = await client.post(f"/threads/{tid}/runs/stream", headers=LEO,
                                     json={"assistant_id": "capture", "input": {"n": 1}})
        lines = streamed.text.splitlines()
        [sent] = [json.loads(lines[i + 1].removeprefix("data: ")) for i, line in enumerate(lines) if line == "event: metadata"]
        waited = await run(client)
    streamed_trace, waited_trace = (spy.trace_id for spy in made["handlers"])
    assert streamed_trace == langfuse_traces.trace_id_of(sent["run_id"])   # computed from the run id the stream gave
    assert waited_trace == langfuse_traces.trace_id_of(waited["run_id"]) != streamed_trace
    for spy in made["handlers"]:
        assert set(spy.labels) == {"session_id", "user_id"}                # the labels are as they were


async def test_a_run_the_server_runs_again_after_a_restart_has_the_same_trace_id_for_its_new_part():
    store, saver, seen = InMemoryStore(), InMemorySaver(), []

    def process():
        langfuse, made = traced()
        r = Registry([AgentSpec("capture", capturing_graph(seen))], store=store, checkpointer=saver)
        r.runs.langfuse = langfuse
        return r, made

    first, before = process()
    thread = await first.threads.create(caller=PLATFORM)
    started = await first.runs.start({"thread_id": thread.thread_id, "agent_id": "capture", "input": {"n": 1}}, PLATFORM)
    await first.runs.wait(started.run_id)
    [spy] = before["handlers"]
    started.status = "running"                                             # stopped by a restart, as the store keeps it
    await first.runs.save(started)
    second, after = process()
    await second.load()
    await second.runs.wait(started.run_id)
    [again] = after["handlers"]
    assert again.trace_id == spy.trace_id == langfuse_traces.trace_id_of(started.run_id)
    assert [root["metadata"].get("aps_resumed") for root in (*spy.roots, *again.roots)] == [None, True]   # marked, as in LangSmith


# ---- what a trace is labelled with ----


async def test_the_session_is_the_thread_and_the_user_is_the_tenant_or_the_platform_never_a_person():
    langfuse, made = traced()
    r = registry(langfuse)
    async with client_for(r) as client:
        tid = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        first, second = await run(client, thread_id=tid), await run(client, thread_id=tid)
        other = await run(client)
    sessions = [spy.labels["session_id"] for spy in made["handlers"]]
    assert sessions == [tid, tid, other["thread_id"]]                      # the thread's runs are one session
    assert first["thread_id"] == second["thread_id"] == tid != other["thread_id"]
    assert all(spy.labels == {"session_id": s, "user_id": "tenant:default"} for spy, s in zip(made["handlers"], sessions, strict=True))
    # a platform's run is its platform's, in the platform's tenant
    started = await r.runs.start({"agent_id": "capture", "input": {"n": 1}}, PLATFORM)
    await r.runs.wait(started.run_id)
    assert made["handlers"][-1].labels == {"session_id": started.thread_id, "user_id": "platform:resume"}
    for spy in made["handlers"]:
        assert "leo@example.com" not in json.dumps(spy.labels)


async def test_a_run_with_no_subject_has_a_session_and_no_user():
    class Orphan:
        thread_id, subject = "t-1", None

    assert langfuse_traces.labels(Orphan()) == {"session_id": "t-1", "user_id": None}


def test_tags_and_metadata_are_cleaned_of_people_and_of_langfuses_own_keys():
    assert langfuse_traces.clean_tags(None) is None
    assert langfuse_traces.clean_tags(["eval:v2", "leo@example.com", "by:bob@example.org", 7, "agent:researcher@3"]) == [
        "eval:v2", "agent:researcher@3"]
    cleaned = langfuse_traces.clean_metadata({
        "aps_run_id": "r1", "dataset": "pr-evals", "example_id": "e7", "user_id": "u-1", "email": "x@y.com",
        "requested_by": "leo@example.com", "langfuse_user_id": "leo@example.com", "langfuse_session_id": "mine",
        "langfuse_tags": ["a"], "tenant_id": "someone-else"})
    assert cleaned == {"aps_run_id": "r1", "dataset": "pr-evals", "example_id": "e7"}


@pytest.fixture
def exporter():
    """The real SDK's client over an in-memory span exporter, so nothing is sent. Its resources are process-wide:
    reset after, so no other test meets them."""
    from langfuse import Langfuse
    from langfuse._client.resource_manager import LangfuseResourceManager
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    spans = InMemorySpanExporter()
    created = []

    def client(**settings):
        created.append(Langfuse(span_exporter=spans, tracer_provider=TracerProvider(), **settings))
        return created[-1]

    spans.client = client
    yield spans
    LangfuseResourceManager.reset()


def root_spans(spans):
    """The finished spans whose parent isn't a finished span. The root of a trace that was given its id has a parent
    the SDK made up (a remote one), so `parent is None` doesn't find it."""
    finished = spans.get_finished_spans()
    ids = {s.context.span_id for s in finished}
    return [s for s in finished if s.parent is None or s.parent.span_id not in ids]


def root_span(spans):
    [root] = root_spans(spans)
    return root


def trace_of(span):
    """A span's trace id, as Langfuse shows it: 32 lowercase hex characters."""
    return format(span.context.trace_id, "032x")


async def test_the_real_handler_puts_the_runs_labels_in_its_langfuse_trace_and_no_person(exporter):
    env = {**ENV, "LANGFUSE_PUBLIC_KEY": f"pk-lf-{uuid.uuid4()}"}
    langfuse = RunTraces(env, client=exporter.client)
    r = registry(langfuse)
    async with client_for(r) as client:
        done = await client.post("/runs/wait", headers=LEO, json={
            "agent_id": "capture", "input": {"n": 1},
            # what a caller sends: its own labels and tags, a person's, and Langfuse's own keys
            "config": {"tags": ["eval:v2", "leo@example.com"],
                       "metadata": {"langfuse_user_id": "leo@example.com", "langfuse_session_id": "mine",
                                    "langfuse_tags": ["mine"]}},
            "metadata": {**EVAL, "user_id": "u-1", "email": "bob@example.com", "requested_by": "leo@example.com"}})
        run_record = done.json()["run"]
    await r.runs.stop()                                                    # flushes: the spans are in the exporter
    root = root_span(exporter)
    attributes = dict(root.attributes)
    assert attributes["session.id"] == run_record["thread_id"]
    assert attributes["user.id"] == "tenant:default"
    assert set(attributes["langfuse.trace.tags"]) == {"eval:v2", "tenant:default", "caller:person", "agent:capture"}
    metadata = {k.removeprefix("langfuse.trace.metadata."): json.loads(v)
                for k, v in attributes.items() if k.startswith("langfuse.trace.metadata.")}
    assert metadata["aps_run_id"] == run_record["run_id"] and metadata["aps_tenant"] == "default"
    assert metadata["aps_agent"] == "capture" and metadata["aps_caller"] == "person"
    assert {k: metadata[k] for k in EVAL} == EVAL                           # the caller's own eval labels stay
    assert not {"user_id", "email", "requested_by"} & set(metadata)
    assert not [k for k in metadata if k.startswith("langfuse")]
    # and nothing in any span of the trace names the person
    assert "leo@example.com" not in json.dumps([dict(s.attributes) for s in exporter.get_finished_spans()], default=str)
    assert "bob@example.com" not in json.dumps([dict(s.attributes) for s in exporter.get_finished_spans()], default=str)
    # every observation of the run is in the one trace, which has the run's id hashed, under the session
    assert {trace_of(s) for s in exporter.get_finished_spans()} == {langfuse_traces.trace_id_of(run_record["run_id"])}
    assert all(dict(s.attributes).get("session.id") == run_record["thread_id"] for s in exporter.get_finished_spans())


def test_the_real_handler_gives_the_sdk_its_trace_id_as_the_trace_context_of_every_root_chain_it_hears(exporter):
    public_key = f"pk-lf-{uuid.uuid4()}"
    sdk = exporter.client(public_key=public_key, secret_key="sk-lf-test", base_url=ENV["LANGFUSE_BASE_URL"])
    trace_id = langfuse_traces.trace_id_of(str(uuid.uuid4()))
    given = langfuse_traces.handler_class()(public_key=public_key, trace_id=trace_id)
    without = langfuse_traces.handler_class()(public_key=public_key)       # made with no id: the SDK's own, random
    for handler, chains in ((given, 2), (without, 1)):
        for _ in range(chains):
            root, node = uuid.uuid4(), uuid.uuid4()
            handler.on_chain_start({}, {"n": 1}, run_id=root, name="graph")
            handler.on_chain_start({}, {"n": 1}, run_id=node, parent_run_id=root, name="node")
            handler.on_chain_end({"n": 2}, run_id=node)
            handler.on_chain_end({"n": 2}, run_id=root)
    sdk.flush()
    assert given.last_trace_id == trace_id != without.last_trace_id
    spans = exporter.get_finished_spans()
    assert [trace_of(s) for s in spans].count(trace_id) == 4               # both chains of the run, with their node
    [loose] = [s for s in spans if trace_of(s) != trace_id and s.parent is None]
    assert trace_of(loose) == without.last_trace_id
    assert {s.name for s in root_spans(exporter) if trace_of(s) == trace_id} == {"graph"}


async def test_the_real_handler_traces_a_platforms_run_to_its_platform_and_a_model_call_to_a_generation(exporter):
    env = {**ENV, "LANGFUSE_PUBLIC_KEY": f"pk-lf-{uuid.uuid4()}"}
    r = Registry([AgentSpec("planner", metered_graph())])
    r.runs.langfuse = RunTraces(env, client=exporter.client)
    started = await r.runs.start({"agent_id": "planner", "input": say("plan the week")}, PLATFORM)
    await r.runs.wait(started.run_id)
    await r.runs.stop()
    spans = exporter.get_finished_spans()
    assert dict(root_span(exporter).attributes)["user.id"] == "platform:resume"
    generations = [s for s in spans if dict(s.attributes).get("langfuse.observation.type") == "generation"]
    assert len(generations) == 3                                           # the judge's call and the two turns
    assert all(dict(s.attributes).get("user.id") == "platform:resume" for s in spans)


async def test_a_run_that_stops_for_a_person_and_its_resume_are_two_traces_in_the_one_session(exporter):
    """The pause is no error in Langfuse (LangGraph's interrupt is control flow), and the resume is a run of its own."""
    env = {**ENV, "LANGFUSE_PUBLIC_KEY": f"pk-lf-{uuid.uuid4()}"}
    r = Registry([AgentSpec("mailer", mailer_agent())], tools=[ToolSpec("send_email", effect="outward")])
    r.runs.langfuse = RunTraces(env, client=exporter.client)
    async with client_for(r) as client:
        tid = await started(client, "mailer", say("restart the cache"), LEO)
        done = await resume(client, tid, {"decisions": [{"type": "approve"}]}, LEO)
        assert done.json()["run"]["status"] == "success"
    await r.runs.stop()
    spans = exporter.get_finished_spans()
    roots = root_spans(exporter)
    assert len(roots) == 2 and len({s.context.trace_id for s in roots}) == 2
    assert {dict(s.attributes)["session.id"] for s in spans} == {tid}
    ran = {x.run_id for x in r.runs.records.values() if x.thread_id == tid}
    assert {json.loads(dict(s.attributes)["langfuse.trace.metadata.aps_run_id"]) for s in roots} == ran and len(ran) == 2
    assert {trace_of(s) for s in roots} == {langfuse_traces.trace_id_of(i) for i in ran}    # each trace is its run's
    assert not [s for s in spans if dict(s.attributes).get("langfuse.observation.level") == "ERROR"]


# ---- public traces ----


@pytest.mark.parametrize(
    ("value", "agents"),
    [
        (None, set()),
        ("", set()),
        ("  ", set()),
        (",", set()),
        ("resume-ask", {"resume-ask"}),
        (" resume-ask , quantlay-desk,, ", {"resume-ask", "quantlay-desk"}),
    ],
)
def test_the_public_agents_are_a_comma_separated_list_of_ids_and_none_when_it_is_empty_or_unset(value, agents):
    env = {} if value is None else {"APS_LANGFUSE_PUBLIC_AGENTS": value}
    assert langfuse_traces.public_agents(env) == agents


def test_a_run_is_public_by_its_agents_id_without_the_version_and_exactly():
    class Ran:
        def __init__(self, agent_id):
            self.agent_id = agent_id

    def public(setting, agent_id):
        return langfuse_traces.is_public(Ran(agent_id), {"APS_LANGFUSE_PUBLIC_AGENTS": setting})

    # the id the server tags a run with (`agent:resume-ask`, LangGraph's assistant_id) is the id without the version,
    # so every version of a listed agent is public, and the setting does not change when the agent gets a new one
    assert [public("resume-ask", a) for a in ("resume-ask", "resume-ask@1", "resume-ask@latest", "resume-ask@12")] == [True] * 4
    # an eval sibling is another agent: it is public only when it is listed too
    assert not public("resume-ask", "resume-ask-eval-haiku")
    assert not public("resume-ask", "resume-ask-eval-haiku@2")
    assert not public("resume-ask", "resume")
    assert not public("resume-ask", "Resume-Ask")
    assert public("resume-ask,resume-ask-eval-haiku", "resume-ask-eval-haiku@2")
    # an entry with a version in it names no agent: it fails closed
    assert not public("resume-ask@1", "resume-ask@1") and not public("resume-ask@1", "resume-ask")
    assert not langfuse_traces.is_public(Ran("resume-ask"), {})
    assert not langfuse_traces.is_public(Ran("resume-ask"), {"APS_LANGFUSE_PUBLIC_AGENTS": ""})


async def test_a_trace_is_made_public_only_for_a_run_of_a_listed_agent():
    setting = {"APS_LANGFUSE_PUBLIC_AGENTS": "resume-ask"}
    agents = ("resume-ask", "resume-ask-eval-haiku", "capture")
    for env, expected in (
        (ENV, [False, False, False]),                                      # unset: nothing is public, as it was
        ({**ENV, "APS_LANGFUSE_PUBLIC_AGENTS": ""}, [False, False, False]),
        ({**ENV, **setting}, [True, False, False]),                        # listed: it is, its eval sibling is not
        ({**ENV, "APS_LANGFUSE_PUBLIC_AGENTS": "resume-ask,resume-ask-eval-haiku"}, [True, True, False]),
    ):
        langfuse, made = traced(env)
        async with client_for(registry_of(langfuse, *agents)) as client:
            for agent in agents:
                await run(client, agent=agent)
        assert [spy.public for spy in made["handlers"]] == expected, env


async def test_an_eval_run_of_a_listed_agent_is_never_public_and_a_held_out_one_not_traced_at_all():
    langfuse, made = traced({**ENV, "APS_LANGFUSE_PUBLIC_AGENTS": "resume-ask"})
    async with client_for(registry_of(langfuse, "resume-ask")) as client:
        await run(client, agent="resume-ask", metadata={**EVAL, "eval_split": "heldout"})
        assert made["handlers"] == []
        await run(client, agent="resume-ask", metadata={**EVAL, "eval_split": "dev"})
        await run(client, agent="resume-ask")
    assert [spy.public for spy in made["handlers"]] == [False, True]   # the dev eval run is traced, privately


async def test_a_versioned_agent_is_public_by_its_id_without_the_version():
    langfuse, made = traced({**ENV, "APS_LANGFUSE_PUBLIC_AGENTS": "resume-ask"})
    graph = capturing_graph([])
    r = Registry([AgentSpec("resume-ask@2", graph), AgentSpec("resume-ask-eval-haiku@1", graph)])
    r.runs.langfuse = langfuse
    async with client_for(r) as client:
        await run(client, agent="resume-ask@2")
        await run(client, agent="resume-ask-eval-haiku@1")
    assert [spy.public for spy in made["handlers"]] == [True, False]


async def test_the_public_agents_are_read_from_the_process_environment_for_each_run(monkeypatch):
    made = []
    r = registry_of(RunTraces(client=Client, handler=lambda **labels: made.append(labels) or Spy(**labels)), "resume-ask")
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)
    async with client_for(r) as client:
        await run(client, agent="resume-ask")
        monkeypatch.setenv("APS_LANGFUSE_PUBLIC_AGENTS", "resume-ask")
        await run(client, agent="resume-ask")
        monkeypatch.setenv("APS_LANGFUSE_PUBLIC_AGENTS", "")
        await run(client, agent="resume-ask")
    assert [labels["public"] for labels in made] == [False, True, False]


async def test_the_real_handler_marks_the_listed_agents_trace_public_and_no_other(exporter):
    env = {**ENV, "LANGFUSE_PUBLIC_KEY": f"pk-lf-{uuid.uuid4()}", "APS_LANGFUSE_PUBLIC_AGENTS": "resume-ask"}
    r = registry_of(RunTraces(env, client=exporter.client), "resume-ask", "resume-ask-eval-haiku")
    async with client_for(r) as client:
        listed = await run(client, agent="resume-ask")
        sibling = await run(client, agent="resume-ask-eval-haiku")
    await r.runs.stop()                                                    # flushes: the spans are in the exporter
    spans = exporter.get_finished_spans()
    assert {trace_of(s) for s in spans} == {langfuse_traces.trace_id_of(listed["run_id"]),
                                            langfuse_traces.trace_id_of(sibling["run_id"])}   # both were traced
    marked = [s for s in spans if PUBLIC in s.attributes]
    assert [dict(s.attributes)[PUBLIC] for s in marked] == [True]          # one span of one trace: the root observation
    assert marked == [s for s in root_spans(exporter) if trace_of(s) == langfuse_traces.trace_id_of(listed["run_id"])]


async def test_the_real_handler_marks_no_trace_public_when_the_setting_is_unset_or_empty(exporter):
    for value in (None, "", " , "):
        exporter.clear()
        env = {**ENV, "LANGFUSE_PUBLIC_KEY": f"pk-lf-{uuid.uuid4()}"}
        if value is not None:
            env["APS_LANGFUSE_PUBLIC_AGENTS"] = value
        r = registry_of(RunTraces(env, client=exporter.client), "resume-ask")
        async with client_for(r) as client:
            await run(client, agent="resume-ask")
        await r.runs.stop()
        spans = exporter.get_finished_spans()
        assert spans and not [s for s in spans if PUBLIC in s.attributes]  # not even a `false`


def test_the_real_handler_marks_each_root_chain_of_a_public_run_and_a_private_one_never(exporter):
    """A run a restart stopped goes on in the same trace with a root observation of its own: each one is marked."""
    public_key = f"pk-lf-{uuid.uuid4()}"
    sdk = exporter.client(public_key=public_key, secret_key="sk-lf-test", base_url=ENV["LANGFUSE_BASE_URL"])
    public_id, private_id = (langfuse_traces.trace_id_of(str(uuid.uuid4())) for _ in range(2))
    for trace_id, public in ((public_id, True), (private_id, False)):
        handler = langfuse_traces.handler_class()(public_key=public_key, trace_id=trace_id, public=public)
        for _ in range(2):
            root, node = uuid.uuid4(), uuid.uuid4()
            handler.on_chain_start({}, {"n": 1}, run_id=root, name="graph")
            handler.on_chain_start({}, {"n": 1}, run_id=node, parent_run_id=root, name="node")
            handler.on_chain_end({"n": 2}, run_id=node)
            handler.on_chain_end({"n": 2}, run_id=root)
    sdk.flush()
    spans = exporter.get_finished_spans()
    public_roots = [s for s in root_spans(exporter) if trace_of(s) == public_id]
    assert len(public_roots) == 2
    assert [s for s in spans if PUBLIC in s.attributes] == public_roots    # both roots, no node, none of the private one
    assert all(dict(s.attributes)[PUBLIC] is True for s in public_roots)


def test_a_trace_that_cant_be_made_public_stays_private_and_never_fails_the_run(caplog, exporter):
    """If the SDK made no root observation to mark (an SDK that changed), the trace is not public and it is logged."""
    public_key = f"pk-lf-{uuid.uuid4()}"
    exporter.client(public_key=public_key, secret_key="sk-lf-test", base_url=ENV["LANGFUSE_BASE_URL"])
    handler = langfuse_traces.handler_class()(public_key=public_key, trace_id=langfuse_traces.trace_id_of("r"), public=True)
    with caplog.at_level(logging.WARNING, logger="ap_server.langfuse_traces"):
        handler._make_public(uuid.uuid4())
    assert "not public" in caplog.text
    assert not [s for s in exporter.get_finished_spans() if PUBLIC in s.attributes]


# ---- never fails or slows a run ----


async def test_a_handler_that_cant_be_made_is_logged_once_and_never_fails_a_run(caplog):
    attempts = []

    def broken(**labels):
        attempts.append(labels)
        raise ImportError("no module named langfuse")

    langfuse = RunTraces(ENV, client=Client, handler=broken)
    r = registry(langfuse)
    with caplog.at_level(logging.WARNING, logger="ap_server.langfuse_traces"):
        async with client_for(r) as client:
            for _ in range(3):
                await run(client)
    assert len(attempts) == 1 and langfuse.off                             # tried once, then off for good
    [record] = [m for m in caplog.records if m.name == "ap_server.langfuse_traces"]
    assert "ImportError" in record.getMessage() and "no module named langfuse" in record.getMessage()
    assert len(await kept(r)) == 3                                         # the store's traces are kept as ever


async def test_a_client_that_cant_be_made_is_the_same(caplog):
    def broken(**settings):
        raise ValueError("bad address")

    r = registry(RunTraces(ENV, client=broken, handler=lambda **labels: Spy(**labels)))
    with caplog.at_level(logging.WARNING, logger="ap_server.langfuse_traces"):
        async with client_for(r) as client:
            await run(client)
            await run(client)
        assert await r.runs.stop() is None
    assert len([m for m in caplog.records if m.name == "ap_server.langfuse_traces"]) == 1
    assert r.runs.langfuse.client is None


async def test_a_handler_that_raises_during_a_run_never_fails_it():
    langfuse = RunTraces(ENV, client=Client, handler=lambda **labels: Raises())
    r = Registry([AgentSpec("planner", metered_graph())], prices=None)
    r.runs.langfuse = langfuse
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "planner", "input": say("plan the week")}, headers=LEO)
        assert done.json()["run"]["status"] == "success"
    [trace] = (await kept(r)).values()
    assert trace["status"] == "success" and len(trace["calls"]) == 3       # the server's own callbacks went on
    assert trace["usage"]["nemotron-3-super"]["total_tokens"] == 240
    assert langfuse_traces.handler_class().raise_error is False            # LangChain logs what the real one raises


async def test_a_run_never_waits_for_langfuse(exporter):
    """The real handler against a client that sends nothing: a run takes as long as it did, give or take."""
    env = {**ENV, "LANGFUSE_PUBLIC_KEY": f"pk-lf-{uuid.uuid4()}"}
    off, on = registry(RunTraces({})), registry(RunTraces(env, client=exporter.client))
    timings = []
    for r in (off, on):
        async with client_for(r) as client:
            await run(client)                                              # warm up (the client is made)
            began = time.perf_counter()
            for _ in range(5):
                await run(client)
            timings.append(time.perf_counter() - began)
    assert timings[1] < timings[0] + 2.0                                   # a handler is milliseconds, not seconds


# ---- stopping ----


async def test_stopping_flushes_langfuse_and_a_flush_that_hangs_is_given_up_on():
    langfuse, made = traced(client=Hung, flush_seconds=0.3)
    r = registry(langfuse)
    async with client_for(r) as client:
        await run(client)
    [hung] = made["clients"]
    began = time.perf_counter()
    try:
        await r.runs.stop()
        assert time.perf_counter() - began < 3.0                           # bounded, though the flush never returns
        assert hung.flushed == 1
        began = time.perf_counter()
        assert langfuse.flush(timeout=0.1) is False                        # and so is a flush asked for directly
        assert time.perf_counter() - began < 1.0
    finally:
        hung.released.set()                                                # let the threads it left behind end


async def test_stopping_sends_what_the_sdk_holds_and_a_failing_flush_raises_nothing(caplog):
    langfuse, made = traced()
    r = registry(langfuse)
    async with client_for(r) as client:
        await run(client)
    [sdk] = made["clients"]
    await r.runs.stop()
    await r.runs.stop()                                                    # safe to call twice
    assert sdk.flushed == 2 and langfuse.flush() is True

    class Failing(Client):
        def flush(self):
            raise ConnectionError("langfuse is down")

    failing = RunTraces(ENV, client=Failing, handler=lambda **labels: Spy(**labels))
    failing.client = Failing()
    with caplog.at_level(logging.WARNING, logger="ap_server.langfuse_traces"):
        assert failing.flush() is False
    assert "langfuse is down" in caplog.text
    assert RunTraces(ENV).flush() is True                                  # nothing was ever traced: nothing to flush
