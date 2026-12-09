import json
from typing import TypedDict

import httpx
import pytest
from langgraph.graph import START, StateGraph

from ap_server import policy as P
from ap_server.main import create_app
from ap_server.policy import Policy, RunPolicy
from ap_server.registry import AgentSpec, Registry

RULES = """
@id("scale-needs-a-person")
@decision("ask")
forbid (principal, action == Action::"command.run", resource)
  when { resource.program == "kubectl" && context.line like "* scale *" };

@id("no-cluster-urls")
forbid (principal, action == Action::"web.fetch", resource)
  when { resource.host like "*.svc.cluster.local" };

@id("outward-asks-on-platform-runs")
@decision("ask")
forbid (principal is Agent, action == Action::"tool.call", resource)
  when { resource.effect == "outward" && context.acting_for like "Platform::*" };

@id("visitors-run-the-showcase-only")
forbid (principal is Caller, action == Action::"agent.run", resource)
  unless { resource.id == "showcase" };

@id("asks-are-answered-by-their-person")
forbid (principal, action == Action::"ask.answer", resource)
  unless { resource has acting_for && resource.acting_for == principal };

@id("operators-answer-mutations")
forbid (principal, action == Action::"ask.answer", resource)
  when { resource.effects.contains("mutate") }
  unless { principal is Person && ["leo@example.com"].contains(principal.email) };
"""


def test_allow_by_default_and_rules_that_ask_or_deny():
    policy = Policy(RULES)
    builder = RunPolicy(policy, P.agent("ops-builder"), P.person("Leo@Example.com"))
    assert builder.command("kubectl scale deploy/x --replicas=0").effect == "ask"
    assert builder.command("kubectl scale deploy/x --replicas=0").rules == (
        "scale-needs-a-person",
    )
    assert builder.command("ls -la /workspace").effect == "allow"
    assert builder.command("/usr/bin/kubectl get pods").effect == "allow"
    assert (
        builder.web(
            "http://quantlay-ops.quantlay-ops.svc.cluster.local:8710/work"
        ).effect
        == "deny"
    )
    assert builder.web("https://docs.langchain.com/oss/python").effect == "allow"
    assert (
        builder.tool("mcp.mail.send", {"to": "x"}, effect="outward").effect == "allow"
    )  # the person's own run
    for_platform = RunPolicy(policy, P.agent("ops-builder"), P.platform("quantlay"))
    assert (
        for_platform.tool("mcp.mail.send", {"to": "x"}, effect="outward").effect
        == "ask"
    )
    assert policy.check(
        P.person("leo@example.com"), "agent.run", P.agent("ops-builder")
    ).allowed


def test_deny_by_default_allows_only_what_a_rule_permits():
    policy = Policy(
        'permit (principal, action == Action::"web.fetch", resource) when { resource.host == "example.com" };',
        default="deny",
    )
    a = RunPolicy(policy, P.agent("x"), P.person("leo@example.com"))
    assert a.web("https://example.com/a").allowed and a.command("ls").effect == "deny"


def test_an_ask_and_its_answer_as_the_policy_reads_them():
    policy = Policy(RULES)
    leo, ana = P.person("leo@example.com"), P.person("ana@example.com")
    scale = P.ask(
        "ops-builder",
        tools=["kubectl.scale", "mail.send"],
        effects=["mutate", "outward", "mutate"],
        thread_id="t1",
        acting_for=leo,
    )
    assert scale.uid == 'Ask::"t1"' and scale.attrs["effects"] == ["mutate", "outward"]
    answer = P.answer(
        {
            "i1": {
                "decisions": [
                    {"type": "approve"},
                    {"type": "edit", "edited_action": {"args": {"n": 1.5, "x": None}}},
                ]
            }
        }
    )
    assert answer["decisions"] == ["approve", "edit"]
    assert json.loads(answer["resume"])["i1"]["decisions"][1]["edited_action"][
        "args"
    ] == {"n": 1.5, "x": None}
    assert P.answer({"decisions": [{"type": "reject"}]})["decisions"] == ["reject"]
    assert P.answer("yes") == {"decisions": [], "resume": '"yes"'}
    # The answer reaches Cedar as text, so its nulls and decimals don't fail the check.
    allowed = policy.check(leo, "ask.answer", scale, answer)
    assert allowed.allowed and allowed.errors == ()
    assert set(policy.check(ana, "ask.answer", scale, answer).rules) == {
        "asks-are-answered-by-their-person",
        "operators-answer-mutations",
    }
    for_ana = P.ask("ops-builder", effects=["mutate"], thread_id="t2", acting_for=ana)
    assert policy.check(ana, "ask.answer", for_ana, answer).rules == (
        "operators-answer-mutations",
    )
    for_ana = P.ask("ops-builder", effects=["read"], thread_id="t2", acting_for=ana)
    assert policy.check(ana, "ask.answer", for_ana, answer).allowed
    # Whom a run acts for is kept in the process: after a restart, the first rule refuses everyone.
    forgotten = P.ask("ops-builder", thread_id="t3")
    assert policy.check(leo, "ask.answer", forgotten).effect == "deny"


def test_commands_and_urls_are_read_into_attributes():
    c = P.command("'/usr/local/bin/python' -m pytest -q", cwd="/workspace")
    assert c.attrs["program"] == "python" and c.attrs["words"][1:] == [
        "-m",
        "pytest",
        "-q",
    ]
    u = P.url("https://Docs.LangChain.com:8443/x?y=1")
    assert (u.attrs["host"], u.attrs["port"], u.attrs["path"]) == (
        "docs.langchain.com",
        8443,
        "/x",
    )


class State(TypedDict):
    decisions: list


def checking_graph():
    """A graph whose one step asks the run's policy, as a tool would before it acts."""

    def step(state, config):
        policy = config["configurable"]["policy"]
        return {
            "decisions": [
                policy.command("kubectl scale deploy/x --replicas=0").effect,
                policy.web("http://x.svc.cluster.local").effect,
                policy.web("https://example.com").effect,
            ]
        }

    builder = StateGraph(State)
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    return builder.compile()


@pytest.mark.anyio
async def test_a_runs_tools_see_the_policy_and_runs_are_checked():
    registry = Registry(
        [
            AgentSpec("checker", checking_graph()),
            AgentSpec("showcase", checking_graph()),
        ],
        policy=Policy(RULES),
    )
    app = create_app(registry, public_url="http://test")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        signed_in = {"Cf-Access-Authenticated-User-Email": "leo@example.com"}
        done = (
            await client.post(
                "/runs/wait",
                json={"agent_id": "checker", "input": {"decisions": []}},
                headers=signed_in,
            )
        ).json()
        assert done["values"]["decisions"] == ["ask", "deny", "allow"]
        refused = await client.post(
            "/runs/wait", json={"agent_id": "checker", "input": {"decisions": []}}
        )
        assert refused.status_code == 403 and refused.json()["code"] == "policy_deny"
        assert "visitors-run-the-showcase-only" in refused.json()["message"]
        assert registry.threads.records == {}  # a refused run leaves nothing behind
        allowed = await client.post(
            "/runs/wait", json={"agent_id": "showcase", "input": {"decisions": []}}
        )
        assert allowed.status_code == 200
