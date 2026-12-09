"""`python -m ap_server --check`: whether this server, as built, starts with a deployment's settings, without starting it.

A deployment couples two things that change apart: the server's image (this package, and the harness's code under it)
and the settings it starts with. A setting can name what only a newer image has (an `APS_AGENTS` graph, the agent
source, the store's index), and a newer image can need a setting the deployment doesn't give yet; either way the
server stops when it starts. The check goes as far as starting does before it connects to anything: it parses every
setting the server reads and loads everything they name, and reports each, so a pipeline can hold one half of a change
until the other half is there (quantlay-infra's ci/deploy_check.py runs it inside the image a change would deploy).

    python -m ap_server --check [--env deployment.json]

`--env` names a JSON file of the deployment's settings, laid over this process's environment:

    {"env": {"APS_AGENTS": "[...]", ...}, "secrets": ["APS_PLATFORM_KEYS", ...], "unlisted": false}

A setting a secret holds is named in `secrets`, not given: it counts as set, and isn't parsed. `unlisted` says some of
the deployment's secrets couldn't be listed, so a setting missing here may still be set where it runs.

It prints a line per finding (`ok`, `error`, or `note`, the setting, what), then `AP_CHECK <json>`, and exits 1 when
the server would not start with these settings, or names something this image doesn't have.
"""

import importlib
import importlib.metadata
import json
import os
import sys

from . import calls, decisions, events, schedules, webhooks
from .identity import Identities
from .policy import Policy

HELD = "<held in a secret>"
JSON_SETTINGS = ("APS_AGENTS", "APS_TOOLS", "APS_TENANTS", "APS_ANY_TENANT", "APS_PLATFORM_KEYS", "APS_SCHEDULES",
                 "APS_WEBHOOKS", "APS_SUBSCRIPTIONS", "APS_MODEL_PRICES")


class Findings(list):
    def add(self, level, setting, what):
        self.append({"level": level, "setting": setting, "what": what})

    def ok(self, setting, what):
        self.add("ok", setting, what)

    def error(self, setting, what):
        self.add("error", setting, what)

    def note(self, setting, what):
        self.add("note", setting, what)

    @property
    def passed(self):
        return not any(f["level"] == "error" for f in self)


def _why(exc):
    return f"{type(exc).__name__}: {exc}"[:400]


def _resolve(reference):
    module, _, attribute = reference.partition(":")
    if not module or not attribute:
        raise ValueError(f"{reference!r} is not package.module:attribute")
    return getattr(importlib.import_module(module), attribute)


def settings(env, secrets=()):
    """The settings to check: `env` with each setting a secret holds counted as set (`HELD`), less the JSON settings
    a secret holds, which can't be parsed here."""
    given = {k: v for k, v in env.items() if k not in secrets}
    return {**given, **{name: HELD for name in secrets if name not in JSON_SETTINGS}}


def check(env, secrets=(), *, unlisted=False):
    """Every setting the server reads when it starts, parsed, and everything they name, loaded: the findings."""
    from .__main__ import agents_from, index_from, load, tools_from

    found, secrets = Findings(), set(secrets)
    env = settings(env, secrets)
    for name in sorted(secrets & set(JSON_SETTINGS)):
        found.note(name, "held in a secret: not checked here")

    revision = env.get("LANGSMITH_REVISION_ID") or "unknown"
    try:
        version = importlib.metadata.version("ap-server")
    except importlib.metadata.PackageNotFoundError:
        version = "unknown"
    found.note("image", f"ap-server {version} on agent-harness {revision[:12]}")

    default_tenant = env.get("APS_DEFAULT_TENANT") or "default"
    try:
        identities = Identities.from_env(env)
        default_tenant = identities.default_tenant
        found.ok("APS_TENANTS, APS_ANY_TENANT, APS_PLATFORM_KEYS",
                 f"{len(identities.tenants)} tenant rules, {len(identities.any_tenant)} callers in any tenant")
    except Exception as exc:  # noqa: BLE001 - each finding says what failed, and the check goes on
        found.error("APS_TENANTS, APS_ANY_TENANT, APS_PLATFORM_KEYS", _why(exc))

    served = set()
    try:
        configured = json.loads(env.get("APS_AGENTS") or "[]")
        if not isinstance(configured, list):
            raise TypeError("APS_AGENTS is a JSON list of agents")
    except Exception as exc:  # noqa: BLE001
        found.error("APS_AGENTS", _why(exc))
        configured = []
    loaded = True
    for entry in configured:
        agent_id, graph = (entry.get("agent_id"), entry.get("graph")) if isinstance(entry, dict) else (None, None)
        if not agent_id or not graph:
            found.error("APS_AGENTS", f"{entry!r}: an agent has agent_id and graph")
            loaded = False
            continue
        try:
            load(graph)
            served.add(agent_id)
            found.ok("APS_AGENTS", f"{agent_id}: {graph}")
        except Exception as exc:  # noqa: BLE001
            found.error("APS_AGENTS", f"{agent_id}: {graph}: {_why(exc)}")
            loaded = False
    if loaded:
        try:
            served |= {spec.agent_id for spec in agents_from(env)}
        except Exception as exc:  # noqa: BLE001
            found.error("APS_AGENTS", _why(exc))

    source = env.get("APS_AGENT_SOURCE")
    if source:
        try:
            if not callable(_resolve(source)):
                raise TypeError("not callable")
            found.ok("APS_AGENT_SOURCE", f"{source} (its agents are read from the store when the server starts)")
        except Exception as exc:  # noqa: BLE001
            found.error("APS_AGENT_SOURCE", f"{source}: {_why(exc)}")

    if env.get("APS_STORE_INDEX"):
        try:
            index_from(env)
            found.ok("APS_STORE_INDEX", env["APS_STORE_INDEX"])
        except Exception as exc:  # noqa: BLE001
            found.error("APS_STORE_INDEX", f"{env['APS_STORE_INDEX']}: {_why(exc)}")

    if env.get("APS_POLICY"):
        try:
            Policy.from_file(env["APS_POLICY"])
            found.ok("APS_POLICY", env["APS_POLICY"])
        except Exception as exc:  # noqa: BLE001
            found.error("APS_POLICY", f"{env['APS_POLICY']}: {_why(exc)}")

    try:
        found.ok("APS_TOOLS", f"{len(tools_from(env))} tools")
    except Exception as exc:  # noqa: BLE001
        found.error("APS_TOOLS", _why(exc))

    def named(setting, agent_ids):
        for agent_id in sorted(set(agent_ids) - served):
            if source:
                found.note(setting, f"{agent_id}: served by the agent source (not checked here)")
            else:
                found.error(setting, f"{agent_id}: no agent of that name (APS_AGENTS, and no APS_AGENT_SOURCE)")

    try:
        scheduled = schedules.Schedule.many(env.get("APS_SCHEDULES"), default_tenant)
        found.ok("APS_SCHEDULES", f"{len(scheduled)} schedules")
        named("APS_SCHEDULES", (s.agent_id for s in scheduled))
    except Exception as exc:  # noqa: BLE001
        found.error("APS_SCHEDULES", _why(exc))

    bus = None
    try:
        bus = events.Config.from_env(env)
        found.ok("APS_NATS_URL", "events on" if bus else "no events")
    except Exception as exc:  # noqa: BLE001
        found.error("APS_NATS_URL", _why(exc))

    hooks = env
    try:
        raw = json.loads(env.get("APS_WEBHOOKS") or "{}")
        missing = [spec["secret_env"] for spec in raw.values()
                   if isinstance(spec, dict) and spec.get("secret_env") and not env.get(spec["secret_env"])]
        if unlisted and missing:
            for name in missing:
                found.note("APS_WEBHOOKS", f"{name} isn't set here; it may be in a secret the check couldn't list")
            hooks = {**env, **{name: HELD for name in missing}}
    except Exception:  # noqa: BLE001, S110 - webhooks.from_env says what is wrong with it, below
        pass
    try:
        found.ok("APS_WEBHOOKS", f"{len(webhooks.from_env(hooks))} webhook sources")
    except Exception as exc:  # noqa: BLE001
        found.error("APS_WEBHOOKS", _why(exc))

    try:
        from .queue import event_runs
        capped = event_runs(env.get("APS_QUEUE_EVENT_RUNS"))
        found.ok("APS_QUEUE_EVENT_RUNS", ", ".join(f"{model}: {runs}" for model, runs in capped.items()) or "no cap")
    except Exception as exc:  # noqa: BLE001
        found.error("APS_QUEUE_EVENT_RUNS", _why(exc))

    try:
        priced = calls.prices(env.get("APS_MODEL_PRICES"))
        found.ok("APS_MODEL_PRICES", f"{len(priced)} models priced" if priced else "no prices: traces have no cost")
    except Exception as exc:  # noqa: BLE001
        found.error("APS_MODEL_PRICES", _why(exc))

    try:
        days = decisions.days_from(env.get("APS_DECISION_LOG_DAYS"))
        found.ok("APS_DECISION_LOG_DAYS", f"{days} days" if days else "for ever")
    except Exception as exc:  # noqa: BLE001
        found.error("APS_DECISION_LOG_DAYS", _why(exc))

    try:
        subscriptions = events.declared(env.get("APS_SUBSCRIPTIONS"), default_tenant)
        found.ok("APS_SUBSCRIPTIONS", f"{len(subscriptions)} subscriptions")
        if subscriptions and bus is None:
            found.note("APS_SUBSCRIPTIONS", "no events without APS_NATS_URL: they never start a run")
        named("APS_SUBSCRIPTIONS", (s["agent_id"] for s in subscriptions))
    except Exception as exc:  # noqa: BLE001
        found.error("APS_SUBSCRIPTIONS", _why(exc))
    return found


def report(found, out=None):
    out = out or sys.stdout
    width = max((len(f["setting"]) for f in found), default=0)
    for f in found:
        print(f"{f['level']:<5} {f['setting']:<{width}}  {f['what']}", file=out)
    print("AP_CHECK " + json.dumps({"ok": found.passed, "findings": found}), file=out)


def main(path=None):
    """The check over this process's environment and the deployment's settings in `path`: the exit status."""
    deployment = {}
    if path:
        with open(path, encoding="utf-8") as f:
            deployment = json.load(f)
    secrets = list(deployment.get("secrets") or ())
    given = {str(k): str(v) for k, v in (deployment.get("env") or {}).items() if v is not None}
    # Into the environment too, before anything they name is imported: a module may read its settings when it loads.
    os.environ.update(settings(given, secrets))
    found = check(dict(os.environ), secrets, unlisted=bool(deployment.get("unlisted")))
    report(found)
    return 0 if found.passed else 1
