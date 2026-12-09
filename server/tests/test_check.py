"""`python -m ap_server --check`: a deployment's settings parsed and everything they name loaded, without starting the
server, so a pipeline holds a setting until the image it names is there."""

import json
import os

from ap_server import check

ECHO = "ap_server.echo:echo_graph"


def source(store):
    """An agent source, as far as the check goes: something to call with the server's store."""
    return store


def levels(found, setting):
    return [f["level"] for f in found if f["setting"] == setting]


def errors(found):
    return [f"{f['setting']}: {f['what']}" for f in found if f["level"] == "error"]


def test_a_deployment_this_image_starts_with_passes(tmp_path):
    policy = tmp_path / "policy.cedar"
    policy.write_text('@id("everyone") permit (principal, action, resource);\n')
    env = {
        "APS_AGENTS": json.dumps([{"agent_id": "echo", "graph": ECHO, "metadata": {"tenants": ["estate"]}}]),
        "APS_SCHEDULES": json.dumps([{"agent_id": "echo", "every_minutes": 1, "tenant_id": "estate"}]),
        "APS_SUBSCRIPTIONS": json.dumps([{"agent_id": "echo", "pattern": "github.push", "tenant_id": "estate"}]),
        "APS_NATS_URL": "nats://nats:4222",
        "APS_WEBHOOKS": json.dumps({"github": {"tenant": "estate", "secret_env": "APS_WEBHOOK_GITHUB_SECRET"}}),
        "APS_ANY_TENANT": json.dumps(["platform:schedule"]),
        "APS_POLICY": str(policy),
    }
    found = check.check(env, secrets=["APS_WEBHOOK_GITHUB_SECRET", "APS_PLATFORM_KEYS"])
    assert found.passed, errors(found)
    assert levels(found, "APS_AGENTS") == ["ok"]
    assert levels(found, "APS_PLATFORM_KEYS") == ["note"]  # a secret holds it: not parsed here
    assert levels(found, "APS_WEBHOOKS") == ["ok"]          # its secret counts as set
    assert levels(found, "APS_POLICY") == ["ok"]


def test_a_graph_this_image_lacks_fails_and_says_which():
    env = {
        "APS_AGENTS": json.dumps([{"agent_id": "board-dispatch", "graph": "harness_not_here.board_dispatch:graph"}]),
        "APS_SCHEDULES": json.dumps([{"agent_id": "board-dispatch", "every_minutes": 1}]),
    }
    found = check.check(env)
    assert not found.passed
    (agents,) = [e for e in errors(found) if e.startswith("APS_AGENTS")]
    assert "board-dispatch" in agents and "No module named 'harness_not_here'" in agents
    # nothing serves the agent its schedule names
    assert any(e.startswith("APS_SCHEDULES: board-dispatch") for e in errors(found))


def test_agents_the_source_serves_are_noted_not_failed():
    env = {
        "APS_AGENT_SOURCE": "test_check:source",
        "APS_SCHEDULES": json.dumps([{"agent_id": "harness-engineer", "every_minutes": 360}]),
    }
    found = check.check(env)
    assert found.passed, errors(found)
    assert levels(found, "APS_AGENT_SOURCE") == ["ok"]
    assert "note" in levels(found, "APS_SCHEDULES")
    missing = check.check({"APS_AGENT_SOURCE": "test_check:no_such_source"})
    assert levels(missing, "APS_AGENT_SOURCE") == ["error"]


def test_each_malformed_setting_is_its_own_error():
    env = {
        "APS_SCHEDULES": "[{",
        "APS_SUBSCRIPTIONS": json.dumps({"agent_id": "echo"}),
        "APS_ANY_TENANT": "nobody",
        "APS_STORE_INDEX": "test_check_missing:index",
        "APS_POLICY": "/no/such/policy.cedar",
    }
    found = check.check(env)
    failed = {f["setting"] for f in found if f["level"] == "error"}
    assert {"APS_SCHEDULES", "APS_SUBSCRIPTIONS", "APS_STORE_INDEX", "APS_POLICY"} <= failed
    assert "APS_TENANTS, APS_ANY_TENANT, APS_PLATFORM_KEYS" in failed


def test_a_webhook_secret_the_check_cannot_see():
    env = {"APS_WEBHOOKS": json.dumps({"github": {"tenant": "estate", "secret_env": "APS_WEBHOOK_GITHUB_SECRET"}})}
    assert levels(check.check(env), "APS_WEBHOOKS") == ["error"]   # the server would stop: no secret
    unlisted = check.check(env, unlisted=True)                      # it may be in a secret the check can't list
    assert unlisted.passed and levels(unlisted, "APS_WEBHOOKS") == ["note", "ok"]


def test_main_reads_the_deployment_and_exits_1_when_it_would_not_start(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(os, "environ", {"LANGSMITH_REVISION_ID": "2cc74c2834ab90"})
    deployment = tmp_path / "deployment.json"
    deployment.write_text(json.dumps({
        "env": {"APS_AGENTS": json.dumps([{"agent_id": "gone", "graph": "harness_not_here.gone:graph"}])},
        "secrets": ["APS_TOKEN_SECRET"],
    }))
    assert check.main(str(deployment)) == 1
    out = capsys.readouterr().out
    assert "error APS_AGENTS" in out and "agent-harness 2cc74c2834ab" in out
    report = json.loads(out.rsplit("AP_CHECK ", 1)[1])
    assert report["ok"] is False
    assert os.environ["APS_TOKEN_SECRET"] == check.HELD   # set before anything it names is imported

    deployment.write_text(json.dumps({"env": {"APS_AGENTS": json.dumps([{"agent_id": "echo", "graph": ECHO}])}}))
    assert check.main(str(deployment)) == 0


def test_model_prices_and_the_decision_log_retention_are_checked():
    prices = json.dumps({"nemotron-3-super": {"input": 0.12, "output": 0.6, "cache_read": 0.03}})
    found = check.check({"APS_MODEL_PRICES": prices, "APS_DECISION_LOG_DAYS": "30"})
    assert found.passed, errors(found)
    assert levels(found, "APS_MODEL_PRICES") == ["ok"] and levels(found, "APS_DECISION_LOG_DAYS") == ["ok"]
    unset = check.check({})
    assert unset.passed and levels(unset, "APS_MODEL_PRICES") == ["ok"]    # no prices: traces have no cost
    for bad in ("[1]", "{", json.dumps({"m": {"input": 1}}), json.dumps({"m": {"input": "x", "output": 1}}),
                json.dumps({"m": {"input": -1, "output": 1}}), json.dumps({"m": {"input": 1, "output": 1, "cash": 1}})):
        failed = check.check({"APS_MODEL_PRICES": bad})
        assert not failed.passed and levels(failed, "APS_MODEL_PRICES") == ["error"], bad
    assert levels(check.check({"APS_DECISION_LOG_DAYS": "-1"}), "APS_DECISION_LOG_DAYS") == ["error"]
    assert levels(check.check({"APS_DECISION_LOG_DAYS": "soon"}), "APS_DECISION_LOG_DAYS") == ["error"]
    # held in a secret, the prices are not parsed here
    held = check.check({}, secrets=["APS_MODEL_PRICES"])
    assert held.passed and "note" in levels(held, "APS_MODEL_PRICES")
