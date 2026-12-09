"""The policy: one check for everything an agent or a person may do, answered allow, ask or deny.

A request is `(subject, action, resource, context)`, the shape of OpenID AuthZEN 1.0, and Cedar decides it
(cedarpy, in the process). The policy allows by default (owner's decision, 2026-10-07). A rule only exists
because someone wrote it. A `forbid` rule denies; tagged `@decision("ask")`, it asks a person instead.

    @id("scale-needs-a-person")
    @decision("ask")
    forbid (principal, action == Action::"command.run", resource)
      when { resource.program == "kubectl" && context.line like "* scale *" };

    @id("no-cluster-urls")
    forbid (principal, action == Action::"web.fetch", resource)
      when { resource.host like "*.svc.cluster.local" };

The actions: `agent.run` (the server checks it before a run), `ask.answer` (before a resume answers what a
paused run asks), `event.publish` (before a platform's event goes out: `POST /events`), and `tool.call`,
`command.run`, `web.fetch` (an agent's tools check them during a run, through the `RunPolicy` in its config). Each
resource is described by its own helper (`agent`, `ask`, `event`, `tool`, `command`, `url`), so rules read the same
attributes wherever they apply.

Anyone may answer an ask until a rule says otherwise. The ask is the resource (`ask`: its agent, tools, their
effects, and for whom the run acts) and the answer the context (`answer`: `context.decisions`, `context.resume`).
Only the person the run acts for may answer, say, or only operators when a call would mutate:

    @id("asks-are-answered-by-their-person")
    forbid (principal, action == Action::"ask.answer", resource)
      unless { resource has acting_for && resource.acting_for == principal };

    @id("operators-answer-mutations")
    forbid (principal, action == Action::"ask.answer", resource)
      when { resource.effects.contains("mutate") }
      unless { principal is Person && ["ops@example.com"].contains(principal.email) };

Cedar skips a rule whose condition fails to evaluate (an attribute the resource doesn't have), so a rule
guards its attributes with `has`; `Decision.errors` reports what was skipped.

A run keeps what its checks decided (`Recorder`): how many of each answer, and each decision the default didn't
make. They go into the run's trace and the server's decision log (`traces.py`, `decisions.py`).
"""

import json
import shlex
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from urllib.parse import urlsplit

import cedarpy

DEFAULT_RULE = "allow-by-default"
ALLOW_BY_DEFAULT = f'@id("{DEFAULT_RULE}")\npermit (principal, action, resource);\n'


@dataclass(frozen=True)
class Entity:
    """A Cedar entity: `Kind::"id"` and its attributes (strings, numbers, booleans, lists of them)."""

    kind: str
    id: str
    attrs: dict = field(default_factory=dict)

    @property
    def uid(self):
        return f"{self.kind}::{json.dumps(self.id)}"

    def as_cedar(self):
        return {
            "uid": {"type": self.kind, "id": self.id},
            "attrs": self.attrs,
            "parents": [],
        }


@dataclass(frozen=True)
class Decision:
    effect: str  # allow | ask | deny
    rules: tuple = ()  # the @id of each rule that decided it
    errors: tuple = ()

    @property
    def allowed(self):
        return self.effect == "allow"

    @property
    def default(self):
        """Whether the policy's default alone decided it: an allow no rule of anyone's made."""
        return self.effect == "allow" and set(self.rules) <= {DEFAULT_RULE}


# ---- subjects and resources ----


def person(email):
    return Entity("Person", email.lower(), {"email": email.lower()})


def platform(platform_id):
    return Entity("Platform", platform_id)


def agent(agent_id, **attrs):
    return Entity("Agent", agent_id, {"id": agent_id, **attrs})


def event(source, kind, tenant):
    """An event a platform publishes: `Event::"<source>.<kind>"`, with its source, kind and tenant."""
    return Entity("Event", f"{source}.{kind}", {"source": source, "kind": kind, "tenant": tenant})


def tool(name, *, effect="read", egress=(), **attrs):
    return Entity(
        "Tool", name, {"name": name, "effect": effect, "egress": list(egress), **attrs}
    )


def command(line, *, cwd=""):
    """A shell command: its program (the first word), its words, the whole line."""
    try:
        words = shlex.split(line)
    except ValueError:
        words = line.split()
    program = words[0].rsplit("/", 1)[-1] if words else ""
    return Entity(
        "Command", line, {"program": program, "words": words, "line": line, "cwd": cwd}
    )


def ask(agent_id, *, tools=(), effects=(), thread_id="", acting_for=None):
    """What a paused run asks a person (its interrupts): the agent asking, the tools its calls name and their
    effects, and for whom the run acts (`acting_for`, the entity, so a rule can compare it with the principal)."""
    attrs = {
        "agent": agent_id,
        "tools": list(tools),
        "effects": sorted(set(effects)),
        "thread": thread_id,
    }
    if acting_for is not None:
        attrs["acting_for"] = {
            "__entity": {"type": acting_for.kind, "id": acting_for.id}
        }
    return Entity("Ask", thread_id, attrs)


def answer(resume):
    """An `ask.answer` check's context: the decisions a resume carries (`approve`, `edit`, `reject`, `respond`:
    LangChain's `{"decisions": [...]}`, alone or by interrupt id), and the whole answer as JSON text, since Cedar
    has no nulls or decimals."""
    answers = (
        resume.values()
        if isinstance(resume, dict) and "decisions" not in resume
        else [resume]
    )
    return {
        "decisions": [
            str(d.get("type"))
            for a in answers
            if isinstance(a, dict) and isinstance(a.get("decisions"), list)
            for d in a["decisions"]
            if isinstance(d, dict)
        ],
        "resume": json.dumps(resume, sort_keys=True, default=str),
    }


def url(address):
    parts = urlsplit(address)
    return Entity(
        "Url",
        address,
        {
            "url": address,
            "scheme": parts.scheme,
            "host": (parts.hostname or "").lower(),
            "port": parts.port or {"https": 443, "http": 80}.get(parts.scheme, 0),
            "path": parts.path or "/",
        },
    )


def entities(*found):
    """The request's entities for Cedar, one per uid: an agent starting its own kind (a team member like its
    leader) is both the principal and the resource, and Cedar refuses a uid twice. Their attributes merge."""
    merged = {}
    for entity in found:
        if entity.uid in merged:
            merged[entity.uid]["attrs"] = {**merged[entity.uid]["attrs"], **entity.attrs}
        else:
            merged[entity.uid] = entity.as_cedar()
    return list(merged.values())


class Policy:
    """A Cedar policy set, allowing by default unless `default="deny"`."""

    def __init__(self, text="", *, default="allow"):
        if default not in ("allow", "deny"):
            raise ValueError('default is "allow" or "deny"')
        self.text = (ALLOW_BY_DEFAULT if default == "allow" else "") + text
        self.policies = cedarpy.PolicySet.from_str(self.text)
        statics = json.loads(cedarpy.policies_to_json_str(self.text))["staticPolicies"]
        self.asks = {
            pid
            for pid, p in statics.items()
            if p.get("annotations", {}).get("decision") == "ask"
        }
        self.names = {
            pid: p.get("annotations", {}).get("id", pid) for pid, p in statics.items()
        }

    @classmethod
    def from_file(cls, path, *, default="allow"):
        with open(path, encoding="utf-8") as f:
            return cls(f.read(), default=default)

    def check(self, subject, action, resource, context=None):
        request = {
            "principal": subject.uid,
            "action": f"Action::{json.dumps(action)}",
            "resource": resource.uid,
            "context": context or {},
        }
        result = cedarpy.is_authorized(
            request, self.policies, entities(subject, resource)
        )
        reasons = tuple(result.diagnostics.reasons)
        errors = tuple(str(e) for e in result.diagnostics.errors)
        rules = tuple(self.names.get(r, r) for r in reasons)
        if result.allowed:
            return Decision("allow", rules, errors)
        if reasons and all(r in self.asks for r in reasons):
            return Decision("ask", rules, errors)
        return Decision("deny", rules, errors)


# What names a resource in a decision's record: the attribute each kind has for it (else its id).
NAMES = {"Tool": "name", "Command": "program", "Url": "host", "Agent": "id", "Ask": "agent"}


def resource_name(resource):
    """A resource as a record names it: a tool's name, a command's program, a url's host, an agent's id, the agent an
    ask is of. Never the command's line or a url's path: those can hold what a person typed."""
    return str(resource.attrs.get(NAMES.get(resource.kind, ""), resource.id))


class Recorder:
    """What one run's policy checks decided: how many of each answer, and every decision that wasn't the default
    allow (`Decision.default`), as the trace and the decision log read them. A run's tools check from worker threads
    as well as the loop, so adding takes a lock. Past `KEPT` decisions it only counts."""

    KEPT = 1000
    PRIVATE = ("who", "acting_for")  # in the decision log, never in a trace

    def __init__(self):
        self.counts = {"allow": 0, "ask": 0, "deny": 0}
        self.decisions = []
        self.logged = 0  # how many of `decisions` the decision log has
        self._lock = threading.Lock()

    def add(self, subject, action, resource, decision, acting_for=None):
        with self._lock:
            self.counts[decision.effect] += 1
            if decision.default or len(self.decisions) >= self.KEPT:
                return
            self.decisions.append(
                {
                    "who": subject.uid,
                    "acting_for": acting_for.uid if acting_for is not None else None,
                    "action": action,
                    "resource": {"type": resource.kind, "name": resource_name(resource)},
                    "effect": decision.effect,
                    "rules": list(decision.rules),
                    "at": datetime.now(UTC).isoformat(),
                }
            )

    def checked(self, policy, subject, action, resource, context=None, acting_for=None):
        """`policy.check(...)`, recorded."""
        decision = policy.check(subject, action, resource, context)
        self.add(subject, action, resource, decision, acting_for)
        return decision

    def view(self):
        """What a trace keeps: the counts, and the decisions without who made them (a trace never says which person)."""
        with self._lock:
            return {
                "counts": dict(self.counts),
                "decisions": [{k: v for k, v in d.items() if k not in self.PRIVATE} for d in self.decisions],
            }

    def unlogged(self):
        """The decisions the decision log doesn't have yet, whole; they count as logged from now."""
        with self._lock:
            fresh, self.logged = self.decisions[self.logged :], len(self.decisions)
            return fresh


@dataclass(frozen=True)
class RunPolicy:
    """The policy as one run's tools see it: the agent acting, for whom. The server puts it in the run's config
    (`configurable["policy"]`), so a tool asks before it acts: `config["configurable"]["policy"].command(line)`.
    Its `recorder`, when it has one, keeps each check for the run's trace and the decision log. It is inside this
    object, so it is no string, number or boolean of the config that LangChain would copy into metadata."""

    policy: Policy
    agent: Entity
    acting_for: Entity
    recorder: Recorder | None = None

    def _check(self, action, resource, context=None):
        context = {"acting_for": self.acting_for.uid, **(context or {})}
        if self.recorder is None:
            return self.policy.check(self.agent, action, resource, context)
        return self.recorder.checked(self.policy, self.agent, action, resource, context, self.acting_for)

    def tool(self, name, args=None, **attrs):
        return self._check(
            "tool.call",
            tool(name, **attrs),
            {"args": json.dumps(args or {}, sort_keys=True)},
        )

    def command(self, line, cwd=""):
        return self._check("command.run", command(line, cwd=cwd), {"line": line})

    def web(self, address):
        return self._check("web.fetch", url(address))
