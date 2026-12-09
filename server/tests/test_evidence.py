"""A run's evidence record: the tags and metadata its LangSmith trace carries, its model calls and what they cost,
the person's decisions it resumed with (their times, and LangSmith feedback), and what its policy checks decided,
in its trace and in the decision log. LangSmith is never called: the feedback poster is injected."""

import asyncio
import json
import threading
import time
from datetime import UTC, datetime, timedelta
from typing import TypedDict

import pytest
from langchain_core.language_models import BaseChatModel
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import START, StateGraph
from langgraph.store.memory import InMemoryStore
from test_agent_source import Versions
from test_approvals import LEO, mailer_agent, resume, say, started
from test_policy import RULES, checking_graph
from test_traces import client_for, kept, metered_graph

from ap_server import calls, decisions, feedback, traces
from ap_server import policy as P
from ap_server.identity import Caller
from ap_server.registry import AgentSpec, Registry, ToolSpec

pytestmark = pytest.mark.anyio

PLATFORM = Caller("platform", "platform:resume", "acme", "platform:resume", "Platform")
PRICES = calls.prices('{"nemotron-3-super": {"input": 1.0, "output": 4.0, "cache_read": 0.25}}')


@pytest.fixture(autouse=True)
def no_langsmith(monkeypatch):
    """Nothing here reaches LangSmith: its settings are out of the environment unless a test sets them."""
    for name in ("LANGSMITH_API_KEY", "LANGSMITH_TRACING", "LANGCHAIN_TRACING_V2", "LANGSMITH_REVISION_ID", "APS_FEEDBACK"):
        monkeypatch.delenv(name, raising=False)


class Count(TypedDict):
    n: int


def capturing_graph(seen):
    """A graph whose one step keeps the config LangChain gives it: what a run's tracing is told."""

    def step(state, config):
        seen.append(config)
        return {"n": state["n"] + 1}

    builder = StateGraph(Count)
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    return builder.compile()


def decided(r, namespace=decisions.DECISIONS):
    """The records the store holds under `namespace`, by key."""
    return {i.key: i.value for i in r.store.search(namespace, limit=1000)}


# ---- tags and metadata ----


EVAL = {"dataset": "pr-evals", "dataset_version": "3", "eval_split": "dev", "example_id": "e7", "corpus_id": "c9"}
NAMING_PEOPLE = {"user_id": "u-1", "tenant_id": "someone-else", "requested_by": "leo@example.com"}
SPOOFED = {"aps_tenant": "spoofed", "aps_server": "9.9", "aps_caller": "platform"}


async def test_a_runs_labels_reach_the_graph_and_its_trace_and_a_caller_keeps_its_own(monkeypatch):
    """On Agent Protocol's routes a caller's labels are the body's `metadata` (its `config` has no metadata); on
    LangGraph's they are `config.metadata` or `metadata`."""
    monkeypatch.setenv("LANGSMITH_REVISION_ID", "2cc74c2834ab")
    seen = []
    r = Registry([AgentSpec("capture", capturing_graph(seen))])
    async with client_for(r) as client:
        done = await client.post("/runs/wait", headers=LEO, json={
            "agent_id": "capture", "input": {"n": 1}, "config": {"tags": ["eval:v2"]},
            "metadata": {**EVAL, **NAMING_PEOPLE, **SPOOFED}})
        assert done.json()["run"]["status"] == "success"
        tid = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        done = await client.post(f"/threads/{tid}/runs/wait", headers=LEO, json={
            "assistant_id": "capture", "input": {"n": 1}, "metadata": {"example_id": "e8"},
            "config": {"tags": ["eval:v2"], "metadata": {**EVAL, **NAMING_PEOPLE, **SPOOFED, "example_id": "e9"}}})
        assert "__error__" not in done.json()
    version = traces.server_version()
    labels = {"aps_tenant": "default", "aps_caller": "person", "aps_agent": "capture", "aps_agent_version": "capture",
              "aps_revision": "2cc74c2834ab", "aps_server": version}
    traced = sorted((await kept(r)).values(), key=lambda t: t["started_at"])
    assert len(seen) == len(traced) == 2
    for config, trace, example in zip(seen, traced, ("e7", "e9"), strict=True):
        metadata = config["metadata"]
        assert {k: v for k, v in metadata.items() if k.startswith("aps_")} == {**labels, "aps_run_id": metadata["aps_run_id"]}
        assert {"tenant:default", "agent:capture", "caller:person", "eval:v2"} <= set(config["tags"])
        assert not [t for t in config["tags"] if t.startswith("platform:")] and "aps_platform" not in metadata
        # the caller's own labels pass through (a config's over a body's), and nothing that names a person
        assert {k: metadata[k] for k in EVAL} == {**EVAL, "example_id": example}
        assert not set(NAMING_PEOPLE) & set(metadata)
        assert "leo@example.com" not in json.dumps([metadata, config["tags"]], default=str)
        # and the trace has them too, which the tuning loop reads
        assert {k: trace["metadata"][k] for k in EVAL} == {**EVAL, "example_id": example}
        assert trace["metadata"]["aps_tenant"] == "default" and trace["metadata"]["aps_run_id"] == trace["run_id"]
        assert not set(NAMING_PEOPLE) & set(trace["metadata"])
        assert trace["revision"] == "2cc74c2834ab" and trace["server_version"] == version
        assert "leo@example.com" not in json.dumps(trace)


async def test_a_held_out_eval_runs_trace_is_kept_where_the_tuning_loop_never_looks():
    """`eval_split: "heldout"` puts the trace beside ("aps", "traces"), not under it: the loop's mount lists that
    namespace and everything below it, and a held-out failure must never reach the loop that fixes the harness."""
    r = Registry([AgentSpec("capture", capturing_graph([]))])
    async with client_for(r) as client:
        for split in ("dev", "heldout"):
            done = await client.post("/runs/wait", headers=LEO, json={
                "agent_id": "capture", "input": {"n": 1}, "metadata": {**EVAL, "eval_split": split}})
            assert done.json()["run"]["status"] == "success"
    assert traces.HELDOUT_TRACES[: len(traces.TRACES)] != traces.TRACES  # a sibling, never a child
    looked = [json.loads(i.value["content"]) for i in await r.store.asearch(traces.TRACES, limit=100)]
    apart = [json.loads(i.value["content"]) for i in await r.store.asearch(traces.HELDOUT_TRACES, limit=100)]
    assert [t["metadata"]["eval_split"] for t in looked] == ["dev"]
    assert [t["metadata"]["eval_split"] for t in apart] == ["heldout"]
    assert traces.namespace({"metadata": {"eval_split": "dev"}}) == traces.TRACES
    assert traces.namespace({}) == traces.TRACES


async def test_a_platform_run_is_tagged_with_its_platform_and_an_agent_with_its_version():
    launched = []
    source = Versions()
    r = Registry([AgentSpec("echo", capturing_graph([]))], source=source)

    async def launch(run, spec, graph_input, config, after=(), options=None):
        launched.append(config)
        run.status = "success"

    r.runs._execute = launch
    run = await r.runs.start({"agent_id": "researcher@1", "input": say("hi")}, PLATFORM)
    await r.runs.wait(run.run_id)
    [config] = launched
    assert config["tags"] == ["tenant:acme", "caller:platform", "agent:researcher", "platform:resume"]
    assert config["metadata"]["aps_platform"] == "resume"
    assert config["metadata"]["aps_agent"] == "researcher"
    assert config["metadata"]["aps_agent_version"] == "researcher@1"
    assert config["metadata"]["aps_revision"] == "unknown"                  # LANGSMITH_REVISION_ID isn't set
    # a caller's tags stay, once each, ahead of the server's
    again = await r.runs.start({"agent_id": "researcher", "input": say("hi"),
                                "config": {"tags": ["mine", "agent:researcher", 7]}}, PLATFORM)
    await r.runs.wait(again.run_id)
    assert launched[-1]["tags"] == ["mine", "agent:researcher", "tenant:acme", "caller:platform", "platform:resume"]
    assert launched[-1]["metadata"]["aps_agent_version"] == "researcher@2"


async def test_the_policy_recorder_is_in_no_metadata_and_no_checkpoint():
    seen = []
    r = Registry([AgentSpec("capture", capturing_graph(seen))])
    async with client_for(r) as client:
        tid = (await client.post("/threads", json={}, headers=LEO)).json()["thread_id"]
        done = await client.post("/runs/wait", json={"thread_id": tid, "agent_id": "capture", "input": {"n": 1}},
                                 headers=LEO)
        assert done.json()["run"]["status"] == "success"
    [config] = seen
    assert isinstance(config["configurable"]["policy"].recorder, P.Recorder)   # an object, never a primitive
    assert not [v for v in config["metadata"].values() if isinstance(v, P.Recorder | P.RunPolicy)]
    snapshot = await r.agents.specs["capture"].graph.aget_state({"configurable": {"thread_id": tid}})
    assert snapshot.metadata["aps_agent"] == "capture"                           # the labels are in the checkpoint
    assert "policy" not in json.dumps(snapshot.metadata, default=str) and "Recorder" not in str(snapshot.metadata)


# ---- model calls and their cost ----


async def test_every_model_call_is_timed_and_priced_in_the_trace():
    r = Registry([AgentSpec("planner", metered_graph())], prices=PRICES)
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "planner", "input": say("plan the week")}, headers=LEO)
        assert done.json()["run"]["status"] == "success"
    [trace] = (await kept(r)).values()
    judge, first, second = trace["calls"]                                # in the order they started
    assert judge["model"] == "nemotron-3.5-lightning" and first["model"] == second["model"] == "nemotron-3-super"
    assert (judge["input_tokens"], judge["output_tokens"], judge["total_tokens"]) == (40, 5, 45)
    assert (judge["cache_read"], judge["reasoning"], judge["error"]) == (0, 3, None)
    assert (first["input_tokens"], first["output_tokens"], first["cache_read"], first["reasoning"]) == (100, 20, 64, 12)
    for call in trace["calls"]:
        assert call["latency_s"] >= 0.0 and datetime.fromisoformat(call["started_at"]).tzinfo is not None
        assert set(call) == {"model", "started_at", "latency_s", "input_tokens", "output_tokens", "total_tokens",
                             "cache_read", "reasoning", "error"}
    assert [c["started_at"] for c in trace["calls"]] == sorted(c["started_at"] for c in trace["calls"])
    # two super calls: (100 - 64) * 1.0 + 64 * 0.25 input, 20 * 4.0 output, per million tokens; lightning has no price
    assert trace["cost"] == {"usd": 0.000264, "by_model": {"nemotron-3-super": 0.000264},
                             "unpriced": ["nemotron-3.5-lightning"]}
    assert isinstance(trace["duration_s"], float) and trace["duration_s"] >= 0.0
    assert datetime.fromisoformat(trace["ended_at"]) >= datetime.fromisoformat(trace["started_at"])


async def test_without_prices_a_trace_has_calls_and_no_cost():
    r = Registry([AgentSpec("planner", metered_graph())])
    async with client_for(r) as client:
        await client.post("/runs/wait", json={"agent_id": "planner", "input": say("plan the week")}, headers=LEO)
    [trace] = (await kept(r)).values()
    assert len(trace["calls"]) == 3 and trace["cost"] is None


class Refusing(BaseChatModel):
    model_name: str = "nemotron-3-super"

    @property
    def _llm_type(self):
        return "refusing"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        raise ConnectionError("the model's server is down")


async def test_a_model_call_that_fails_is_a_call_with_its_error():
    refusing = Refusing()

    async def answer(state):
        try:
            await refusing.ainvoke("hello")
        except ConnectionError:
            pass
        return {"n": 1}

    builder = StateGraph(Count)
    builder.add_node("answer", answer)
    builder.add_edge(START, "answer")
    r = Registry([AgentSpec("flaky", builder.compile())], prices=PRICES)
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "flaky", "input": {"n": 0}}, headers=LEO)
        assert done.json()["run"]["status"] == "success"
    [trace] = (await kept(r)).values()
    [call] = trace["calls"]
    assert call["model"] == "nemotron-3-super"                              # the model it asked for (`ls_model_name`)
    assert call["error"] == "ConnectionError: the model's server is down"
    assert call["input_tokens"] is None and call["latency_s"] >= 0.0
    assert trace["cost"] == {"usd": 0.0, "by_model": {"nemotron-3-super": 0.0}, "unpriced": []}   # it cost nothing


def test_prices_are_checked_and_a_call_is_priced_by_its_tokens():
    assert calls.prices(None) == calls.prices("") == calls.prices("  ") == {}
    assert calls.prices('{"m": {"input": 1, "output": 2.5}}') == {"m": {"input": 1.0, "output": 2.5}}
    for bad in ("[1]", '{"m": 3}', '{"m": {"input": 1}}', '{"m": {"input": 1, "output": 2, "cache": 3}}',
                '{"m": {"input": "1", "output": 2}}', '{"m": {"input": -1, "output": 2}}',
                '{"m": {"input": true, "output": 2}}', '{"m": {"input": NaN, "output": 2}}', "{"):
        with pytest.raises((ValueError, TypeError)):
            calls.prices(bad)
    call = {"model": "m", "input_tokens": 1_000_000, "output_tokens": 500_000, "cache_read": 400_000}
    assert calls.dollars(call, {"input": 2.0, "output": 4.0}) == 4.0                      # cache hits as input
    assert calls.dollars(call, {"input": 2.0, "output": 4.0, "cache_read": 0.5}) == 3.4   # 0.6 * 2 + 0.4 * 0.5 + 2
    assert calls.dollars({"model": "m"}, {"input": 2.0, "output": 4.0}) == 0.0            # a call with no tokens
    assert calls.cost([], {}) is None
    assert calls.cost([call, {**call, "model": None}], {"m": {"input": 2.0, "output": 4.0}}) == {
        "usd": 4.0, "by_model": {"m": 4.0}, "unpriced": ["unknown"]}


# ---- a person's decisions ----


async def test_an_answer_says_when_it_was_asked_and_which_run_asked_even_after_a_restart():
    store, saver = InMemoryStore(), InMemorySaver()

    def process():
        return Registry([AgentSpec("mailer", mailer_agent())], tools=[ToolSpec("send_email", effect="outward")],
                        store=store, checkpointer=saver)

    first = process()
    async with client_for(first) as client:
        tid = await started(client, "mailer", say("restart the cache"), LEO)
    [asking] = first.runs.records.values()
    assert asking.status == "interrupted" and asking.asked_at is not None
    assert (await store.aget(("aps", "runs", asking.subject.tenant_id), asking.run_id)).value["asked_at"] == asking.asked_at
    await asyncio.sleep(0.05)
    second = process()                                                      # a new process: the records are the store's
    await second.load()
    async with client_for(second) as client:
        done = await resume(client, tid, {"decisions": [{"type": "approve"}]}, LEO)
        assert done.json()["run"]["status"] == "success"
    [trace] = [t for t in (await kept(second)).values() if t["answers"]]
    [answer] = trace["answers"]
    assert answer["asked_run_id"] == asking.run_id and answer["asked_at"] == asking.asked_at
    assert answer["answered_at"] == second.runs.records[trace["run_id"]].created_at
    assert answer["wait_s"] >= 0.04
    assert answer["wait_s"] == traces.seconds_between(answer["asked_at"], answer["answered_at"])


def test_an_answer_the_registry_cannot_place_has_no_times():
    [answer] = traces.answers([({"action_requests": [{"name": "send_email", "args": {}}]},
                                {"decisions": [{"type": "approve"}]})], answered_at="2026-11-30T10:00:00+00:00")
    assert (answer["asked_at"], answer["wait_s"], answer["asked_run_id"]) == (None, None, None)
    assert answer["answered_at"] == "2026-11-30T10:00:00+00:00"
    [other] = traces.answers([("what?", "yes")], asked_at="2026-11-30T10:00:00+00:00",
                             answered_at="2026-11-30T10:00:42.5+00:00", asked_run_id="r1")
    assert other == {"asked": "what?", "answer": "yes", "asked_at": "2026-11-30T10:00:00+00:00",
                     "answered_at": "2026-11-30T10:00:42.5+00:00", "wait_s": 42.5, "asked_run_id": "r1"}


async def answered_run(r, decision):
    """A run on `r` (a mailer) that stops for a person and is answered with `decision`: the asking run and the
    resuming one."""
    async with client_for(r) as client:
        tid = await started(client, "mailer", say("restart the cache"), LEO)
        done = await resume(client, tid, {"decisions": [decision]}, LEO)
        assert done.json()["run"]["status"] == "success"
    asking, answering = sorted(r.runs.records.values(), key=lambda run: run.created_at)
    await asyncio.gather(*r.runs.background)
    return asking, answering


def mailer_registry():
    return Registry([AgentSpec("mailer", mailer_agent())], tools=[ToolSpec("send_email", effect="outward")])


async def test_a_decision_is_posted_to_langsmith_on_the_run_that_asked(monkeypatch):
    monkeypatch.setenv("LANGSMITH_API_KEY", "lsv2_test")
    monkeypatch.setenv("LANGSMITH_TRACING", "true")
    posted = []
    r = mailer_registry()
    r.runs.feedback = lambda answers, run_id: posted.append((answers, run_id, threading.current_thread()))
    asking, answering = await answered_run(r, {"type": "reject", "message": "not today"})
    [(answers, run_id, thread)] = posted
    assert run_id == answering.run_id and answers[0]["asked_run_id"] == asking.run_id
    assert answers[0]["tool"] == "send_email" and answers[0]["decision"]["type"] == "reject"
    assert thread is not threading.main_thread()                            # off the event loop


async def test_feedback_is_one_per_decision_on_the_asking_runs_trace():
    class LangSmith:
        def __init__(self):
            self.sent = []

        def create_feedback(self, **kwargs):
            self.sent.append(kwargs)

    smith = LangSmith()
    two = [{"tool": "send_email", "decision": {"type": "approve"}, "asked_run_id": "run-1"},
           {"tool": "kubectl", "decision": {"type": "edit", "edited_action": {}}, "asked_run_id": None},
           {"asked": "what?", "answer": "yes", "asked_run_id": "run-1"}]       # not a decision: nothing to post
    assert feedback.post(two, "run-2", langsmith=smith) == 2
    assert [(f["run_id"], f["key"], f["value"], f["score"], f["comment"]) for f in smith.sent] == [
        ("run-1", "human_decision", "approve", 1.0, "send_email"), ("run-2", "human_decision", "edit", 0.0, "kubectl")]


def test_feedback_that_fails_is_logged_and_never_raised(caplog):
    class Forbidden:
        def create_feedback(self, **kwargs):
            raise PermissionError("403: Organization does not have an active plan")

    answers = [{"tool": "send_email", "decision": {"type": "approve"}}] * 2
    assert feedback.post(answers, "run-1", langsmith=Forbidden()) == 0
    assert "2 of 2 decisions not posted to LangSmith" in caplog.text and "403" in caplog.text


def test_feedback_is_on_with_a_key_and_tracing_and_off_with_aps_feedback_0():
    on = {"LANGSMITH_API_KEY": "k", "LANGSMITH_TRACING": "true"}
    assert feedback.enabled(on) and feedback.enabled({"LANGSMITH_API_KEY": "k", "LANGCHAIN_TRACING_V2": "True"})
    assert not feedback.enabled({}) and not feedback.enabled({"LANGSMITH_TRACING": "true"})
    assert not feedback.enabled({"LANGSMITH_API_KEY": "k"}) and not feedback.enabled({**on, "LANGSMITH_TRACING": "false"})
    assert not feedback.enabled({**on, "APS_FEEDBACK": "0"}) and feedback.enabled({**on, "APS_FEEDBACK": "1"})


async def test_no_feedback_without_langsmith_or_when_turned_off(monkeypatch):
    posted = []
    r = mailer_registry()
    r.runs.feedback = lambda answers, run_id: posted.append(run_id)
    await answered_run(r, {"type": "approve"})
    assert posted == []                                                     # no key, no tracing
    monkeypatch.setenv("LANGSMITH_API_KEY", "lsv2_test")
    monkeypatch.setenv("LANGSMITH_TRACING", "true")
    monkeypatch.setenv("APS_FEEDBACK", "0")
    again = mailer_registry()
    again.runs.feedback = lambda answers, run_id: posted.append(run_id)
    await answered_run(again, {"type": "approve"})
    assert posted == []


async def test_a_langsmith_that_fails_or_is_slow_never_fails_or_delays_a_run(monkeypatch, caplog):
    monkeypatch.setenv("LANGSMITH_API_KEY", "lsv2_test")
    monkeypatch.setenv("LANGSMITH_TRACING", "true")
    r = mailer_registry()

    def forbidden(answers, run_id):
        raise PermissionError("403: Organization does not have an active plan")

    r.runs.feedback = forbidden
    _, answering = await answered_run(r, {"type": "approve"})
    assert answering.status == "success" and "could not post its decisions to LangSmith" in caplog.text
    assert [t["status"] for t in (await kept(r)).values() if t["answers"]] == ["success"]   # its trace is kept

    release, entered = threading.Event(), threading.Event()

    def slow(answers, run_id):
        entered.set()
        release.wait(5)

    slow_r = mailer_registry()
    slow_r.runs.feedback = slow
    async with client_for(slow_r) as client:
        tid = await started(client, "mailer", say("restart the cache"), LEO)
        began = time.perf_counter()
        done = await resume(client, tid, {"decisions": [{"type": "approve"}]}, LEO)
        assert done.json()["run"]["status"] == "success" and time.perf_counter() - began < 4
    assert await asyncio.to_thread(entered.wait, 5)                          # posting has begun, and the run is over
    release.set()
    await asyncio.gather(*slow_r.runs.background)


# ---- what the policy decided ----


def checking_registry(policy=None, **settings):
    return Registry([AgentSpec("checker", checking_graph()), AgentSpec("showcase", checking_graph())],
                    policy=policy or P.Policy(RULES), **settings)


async def test_a_traces_policy_counts_every_check_and_lists_the_decisions_a_rule_made():
    r = checking_registry()
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "checker", "input": {"decisions": []}}, headers=LEO)
        assert done.json()["values"]["decisions"] == ["ask", "deny", "allow"]
    [trace] = (await kept(r)).values()
    # agent.run (allowed by default), then the run's own checks: a command that asks, a url that is denied, one allowed
    assert trace["policy"]["counts"] == {"allow": 2, "ask": 1, "deny": 1}
    asked, denied = trace["policy"]["decisions"]
    assert (asked["action"], asked["resource"], asked["effect"], asked["rules"]) == (
        "command.run", {"type": "Command", "name": "kubectl"}, "ask", ["scale-needs-a-person"])
    assert (denied["action"], denied["resource"], denied["effect"], denied["rules"]) == (
        "web.fetch", {"type": "Url", "name": "x.svc.cluster.local"}, "deny", ["no-cluster-urls"])
    assert all(datetime.fromisoformat(d["at"]) for d in (asked, denied))
    assert set(asked) == {"action", "resource", "effect", "rules", "at"}     # never who, never the command line
    assert "leo@example.com" not in json.dumps(trace) and "replicas" not in json.dumps(trace["policy"])


async def test_an_allow_a_rule_made_is_a_decision_and_a_resume_records_its_ask_answer_check():
    rules = RULES + '\n@id("leo-answers")\npermit (principal, action == Action::"ask.answer", resource);\n'
    r = Registry([AgentSpec("mailer", mailer_agent())], tools=[ToolSpec("send_email", effect="outward")],
                 policy=P.Policy(rules))
    _, answering = await answered_run(r, {"type": "approve"})
    first, second = sorted((await kept(r)).values(), key=lambda t: t["started_at"])
    assert first["policy"] == {"counts": {"allow": 1, "ask": 0, "deny": 0}, "decisions": []}   # agent.run, by default
    assert second["policy"]["counts"] == {"allow": 2, "ask": 0, "deny": 0}                       # agent.run, ask.answer
    [answer] = second["policy"]["decisions"]
    assert (answer["action"], answer["resource"], answer["effect"]) == (
        "ask.answer", {"type": "Ask", "name": "mailer"}, "allow")
    assert sorted(answer["rules"]) == ["allow-by-default", "leo-answers"]
    [logged] = decided(r).values()
    assert logged["action"] == "ask.answer" and logged["run_id"] == answering.run_id
    assert logged["who"] == 'Person::"leo@example.com"' and logged["acting_for"] is None


async def test_the_decision_log_keeps_who_what_and_which_run_out_of_every_tenants_reach():
    r = checking_registry()
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "checker", "input": {"decisions": []}}, headers=LEO)
        run = r.runs.records[done.json()["run"]["run_id"]]
        found = decided(r)
        listed = await client.post("/store/items/search", json={"namespace_prefix": ["aps", "decisions"]}, headers=LEO)
        assert listed.json() == {"items": []}
    assert len(found) == 2
    for key, record in found.items():
        assert key.startswith(f"/{record['at'][:10]}/") and isinstance(record["ts"], float)
        assert (record["run_id"], record["thread_id"], record["tenant"]) == (run.run_id, run.thread_id, "default")
        assert record["who"] == 'Agent::"checker"' and record["acting_for"] == 'Person::"leo@example.com"'
        assert set(record) == {"who", "acting_for", "action", "resource", "effect", "rules", "run_id", "thread_id",
                               "tenant", "at", "ts"}
    by_action = {record["action"]: record for record in found.values()}
    assert by_action["command.run"]["effect"] == "ask" and by_action["command.run"]["rules"] == ["scale-needs-a-person"]
    assert by_action["web.fetch"]["resource"] == {"type": "Url", "name": "x.svc.cluster.local"}


async def test_a_start_the_policy_refuses_is_in_the_decision_log_with_no_run():
    r = checking_registry()
    async with client_for(r) as client:
        refused = await client.post("/runs/wait", json={"agent_id": "checker", "input": {"decisions": []}})
        assert refused.status_code == 403 and refused.json()["code"] == "policy_deny"
    [record] = decided(r).values()
    assert (record["who"], record["action"], record["effect"]) == ('Caller::"anonymous"', "agent.run", "deny")
    assert record["resource"] == {"type": "Agent", "name": "checker"} and record["rules"] == ["visitors-run-the-showcase-only"]
    assert (record["run_id"], record["tenant"]) == (None, "public")


async def test_the_decision_log_can_be_off_and_never_fails_a_run(caplog):
    off = checking_registry(decisions_kept=False)
    async with client_for(off) as client:
        await client.post("/runs/wait", json={"agent_id": "checker", "input": {"decisions": []}}, headers=LEO)
    assert decided(off) == {} and (await kept(off))

    class Broken:
        async def abatch(self, ops):
            raise OSError("the store is gone")

        async def asearch(self, *args, **kwargs):
            raise OSError("the store is gone")

    r = checking_registry()
    r.runs.decision_log.store = Broken()
    async with client_for(r) as client:
        done = await client.post("/runs/wait", json={"agent_id": "checker", "input": {"decisions": []}}, headers=LEO)
        assert done.json()["run"]["status"] == "success"
    assert "could not keep 2 policy decisions" in caplog.text and (await kept(r))          # the trace is there


async def test_decisions_are_kept_only_as_long_as_the_retention_says_and_looked_for_once_a_day():
    store = InMemoryStore()
    log = decisions.Log(store, days=30)
    now = datetime.now(UTC)

    def made(days_ago):
        return {"who": "Person::x", "acting_for": None, "action": "agent.run", "resource": {"type": "Agent", "name": "a"},
                "effect": "deny", "rules": ["r"], "at": (now - timedelta(days=days_ago)).isoformat()}

    def days_ago():
        return sorted(round((now - datetime.fromisoformat(i.value["at"])).days) for i in store.search(decisions.DECISIONS, limit=100))

    await log.add([made(45), made(31), made(10), made(1)], run_id="r1", thread_id="t1", tenant="acme")
    assert days_ago() == [1, 10]                                         # the first write of the day pruned
    await log.add([made(40)], run_id="r2", thread_id="t2", tenant="acme")
    assert days_ago() == [1, 10, 40]                                     # not again today: it costs nothing
    await log.prune(at=(now + timedelta(days=1)).timestamp())
    assert days_ago() == [1, 10]                                         # tomorrow it does
    forever = decisions.Log(store, days=0)
    await forever.add([made(900)])
    assert days_ago() == [1, 10, 900] and forever.pruned is None
    assert decisions.days_from(None) == decisions.DEFAULT_DAYS and decisions.days_from("7") == 7
    assert decisions.days_from("0") == 0
    for bad in ("-1", "soon"):
        with pytest.raises(ValueError):
            decisions.days_from(bad)


async def test_an_event_a_rule_refuses_is_in_the_decision_log_too():
    rules = '@id("no-quiet")\nforbid (principal, action == Action::"event.publish", resource);\n'
    r = Registry([AgentSpec("echo", capturing_graph([]))], policy=P.Policy(rules))
    caller = Caller("platform", "platform:quantlay", "acme", "platform:quantlay", "Platform")
    recorder = P.Recorder()
    recorder.checked(r.policy, caller.entity, "event.publish", P.event("quantlay", "game.ready", "acme"))
    await r.runs.log_decisions(recorder, caller)       # as `POST /events` does, before it answers 403
    [record] = decided(r).values()
    assert (record["who"], record["action"], record["effect"], record["rules"]) == (
        'Platform::"quantlay"', "event.publish", "deny", ["no-quiet"])
    assert record["resource"] == {"type": "Event", "name": "quantlay.game.ready"}
    assert (record["run_id"], record["thread_id"], record["tenant"]) == (None, None, "acme")


def test_a_recorder_counts_everything_and_keeps_a_bounded_list_of_decisions():
    policy = P.Policy('@id("no")\nforbid (principal, action == Action::"web.fetch", resource);\n')
    run = P.RunPolicy(policy, P.agent("a"), P.person("leo@example.com"), P.Recorder())
    run.recorder.KEPT = 3
    for _ in range(5):
        assert run.web("https://example.com/secret?x=1").effect == "deny"
    assert run.command("ls").effect == "allow"
    view = run.recorder.view()
    assert view["counts"] == {"allow": 1, "ask": 0, "deny": 5} and len(view["decisions"]) == 3
    assert view["decisions"][0]["resource"] == {"type": "Url", "name": "example.com"}
    assert len(run.recorder.unlogged()) == 3 and run.recorder.unlogged() == []     # each is handed over once
    plain = P.RunPolicy(policy, P.agent("a"), P.person("leo@example.com"))          # no recorder: as before
    assert plain.web("https://example.com").effect == "deny" and plain.recorder is None
    assert P.Decision("allow", ("allow-by-default",)).default and not P.Decision("allow", ("mine",)).default
    assert not P.Decision("deny").default and P.Decision("allow").default


def test_a_registry_keeps_decisions_for_ninety_days_and_has_no_prices_by_default():
    r = Registry([AgentSpec("echo", capturing_graph([]))])
    assert r.runs.decision_log.days == decisions.DEFAULT_DAYS == 90 and r.runs.prices == {}
