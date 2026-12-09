"""Who is calling, and in which tenant.

Every request resolves to a `Caller` before it reaches the registry, and nothing reaches a thread, a run or the
store without one. A caller is always inside one tenant, and acts for someone: whose threads and memory it uses.

| Caller | How the server knows | `identity` | `acting_for` |
|---|---|---|---|
| a person | Cloudflare Access: its signed `Cf-Access-Jwt-Assertion` when `APS_CF_ACCESS_TEAM` and `APS_CF_ACCESS_AUD` are set; otherwise the `Cf-Access-Authenticated-User-Email` the console's proxy sets | the email | the email |
| a platform | `Authorization: Bearer <key>`, a key `APS_PLATFORM_KEYS` lists by its SHA-256 | `platform:<id>` | `platform:<id>`, or `<id>/<visitor>` with `X-Visitor-Id` |
| an agent | `Authorization: Bearer aps1.…`, the run token the server gave the run that is calling | `agent:<agent_id>` | whoever that run acts for |
| no one | none of the above | `anonymous` | `anonymous`, in the `public` tenant |

A person's tenant comes from `APS_TENANTS` (`{"alice@example.com": "acme", "@example.com": "acme"}`: an address,
or a whole domain), else `APS_DEFAULT_TENANT` (`default`). A platform key names its own tenant.

**Acting in another tenant.** `APS_ANY_TENANT` lists whom a caller may act for and act in any tenant: a person's
email, `platform:<id>`, or `platform:schedule` for the server's schedules (`schedules.py`). A caller acting for one
of them, the person themselves or a run acting for them with its token, may name another tenant with an `X-Tenant`
header, and the request is made in that tenant: the estate's owner reaching every platform's agents, say. Anyone
else naming a tenant other than their own is refused (403 `tenant_forbidden`). A visitor never acts anywhere but
its platform's tenant.

**Run tokens.** Each run gets a token (`Identities.mint`) carrying its tenant, whom it acts for and its agent,
signed with `APS_TOKEN_SECRET` (HMAC-SHA256) and valid for `APS_TOKEN_TTL` seconds (12 hours). The run's agent
sends it when it calls this server back, as a team leader starting its members does, so the members act for the
same person in the same tenant. Without `APS_TOKEN_SECRET` the server signs with a key of its own that a restart
replaces, so tokens outlive neither the process nor a second replica. The token reaches the run as a `RunToken`,
an object rather than a string: LangGraph copies a run's string config values into every checkpoint's metadata,
and the token stays out of them, and out of logs (`repr` hides it).

A `Caller` is also LangGraph's authenticated user (its `BaseUser`): the server puts it in a run's config as
`langgraph_auth_user`, and LangGraph shows it to the graph as `runtime.server_info.user`, with `identity`,
`display_name`, `permissions` and `is_authenticated`, and this server's `tenant_id`, `acting_for` and `kind`.
"""

import base64
import dataclasses
import hashlib
import hmac
import json
import re
import secrets
import time
from dataclasses import dataclass

from .policy import Entity
from .registry import Problem

PUBLIC = "public"  # the tenant of callers the server can't name
ANONYMOUS = "anonymous"
TOKEN_PREFIX = "aps1."
TENANT = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
VISITOR = re.compile(r"[A-Za-z0-9._-]{1,128}")
RESERVED_TENANTS = {
    "aps"
}  # the server keeps its own records under ("aps", ...) in the store
USER_FIELDS = (
    "identity",
    "display_name",
    "permissions",
    "is_authenticated",
    "tenant_id",
    "acting_for",
    "kind",
)


def tenant_id(value, where="tenant"):
    """A tenant id: lowercase letters, digits and hyphens, since it is the first label of every store namespace."""
    if (
        not isinstance(value, str)
        or not TENANT.fullmatch(value)
        or value in RESERVED_TENANTS
    ):
        raise ValueError(
            f"{where}: a tenant is 1 to 63 lowercase letters, digits and hyphens, and not 'aps'"
        )
    return value


@dataclass(frozen=True)
class Caller:
    """Who is calling: `kind` (person, platform, agent or anonymous), `identity`, the tenant, and whom it acts for
    (`acting_for`, whose Cedar type is `acting_type`)."""

    kind: str
    identity: str
    tenant_id: str
    acting_for: str
    acting_type: str = "Person"
    display_name: str = ""
    permissions: tuple = ()
    agent_id: str = ""  # an agent caller's agent

    @property
    def is_authenticated(self):
        return self.kind != ANONYMOUS

    @property
    def entity(self) -> Entity:
        """The caller as the policy's principal."""
        attrs = {
            "identity": self.identity,
            "tenant_id": self.tenant_id,
            "acting_for": self.acting_for,
        }
        if self.kind == "person":
            return Entity("Person", self.identity, {"email": self.identity, **attrs})
        if self.kind == "platform":
            return Entity("Platform", self.identity.removeprefix("platform:"), attrs)
        if self.kind == "agent":
            return Entity("Agent", self.agent_id, {"id": self.agent_id, **attrs})
        return Entity("Caller", ANONYMOUS, attrs)

    @property
    def on_behalf(self) -> Entity:
        """Whom the caller acts for, as the policy sees them: the person a run acts for answers what it asks."""
        if self.acting_for == self.identity and self.kind != "agent":
            return self.entity
        attrs = {"tenant_id": self.tenant_id}
        if self.acting_type == "Person":
            attrs["email"] = self.acting_for
        if self.acting_type == "Platform":
            return Entity("Platform", self.acting_for.removeprefix("platform:"), attrs)
        return Entity(self.acting_type, self.acting_for, attrs)

    @property
    def id(self):
        """The principal's id, for messages (`alice@example.com may not run researcher`)."""
        return self.entity.id

    # LangGraph's `BaseUser`: a user reads by attribute and by key.
    def __getitem__(self, key):
        if key not in USER_FIELDS:
            raise KeyError(key)
        return getattr(self, key)

    def __contains__(self, key):
        return key in USER_FIELDS

    def __iter__(self):
        return iter(USER_FIELDS)

    def get(self, key, default=None):
        return self[key] if key in USER_FIELDS else default

    def as_dict(self):
        return {
            "kind": self.kind,
            "identity": self.identity,
            "tenant_id": self.tenant_id,
            "acting_for": self.acting_for,
            "acting_type": self.acting_type,
            "display_name": self.display_name,
            "permissions": list(self.permissions),
            "agent_id": self.agent_id,
        }

    @classmethod
    def from_dict(cls, value):
        return cls(**{**value, "permissions": tuple(value.get("permissions") or ())})


def anonymous():
    return Caller(ANONYMOUS, ANONYMOUS, PUBLIC, ANONYMOUS, "Caller")


class RunToken:
    """A run's token, as its config carries it: not a string, so LangGraph keeps it out of checkpoint metadata,
    and its `repr` hides it. `value` is the token."""

    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value

    def __repr__(self):
        return "RunToken(…)"

    __str__ = __repr__


def _b64(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _unb64(text):
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


class CloudflareAccess:
    """Verifies Cloudflare Access's `Cf-Access-Jwt-Assertion`: RS256, signed by the team's keys, for this
    application's audience tag."""

    def __init__(self, team, audience):
        import jwt

        domain = team if "." in team else f"{team}.cloudflareaccess.com"
        self.issuer, self.audience = f"https://{domain}", audience
        self.keys = jwt.PyJWKClient(f"{self.issuer}/cdn-cgi/access/certs")

    def email(self, assertion):
        import jwt

        try:
            key = self.keys.get_signing_key_from_jwt(assertion).key
            claims = jwt.decode(
                assertion,
                key,
                algorithms=["RS256"],
                audience=self.audience,
                issuer=self.issuer,
            )
        except jwt.PyJWTError as exc:
            raise Problem(
                401, "bad_access_token", "the Cloudflare Access assertion is not valid"
            ) from exc
        if not isinstance(claims.get("email"), str) or not claims["email"]:
            raise Problem(
                401,
                "bad_access_token",
                "the Cloudflare Access assertion names no email",
            )
        return claims["email"]


class Identities:
    """How the server tells who is calling (module docstring), and the run tokens it signs."""

    def __init__(
        self,
        *,
        secret=None,
        ttl=12 * 3600,
        tenants=None,
        default_tenant="default",
        platforms=None,
        access=None,
        any_tenant=(),
    ):
        self.secret = secret.encode() if isinstance(secret, str) else secret
        self.secret = self.secret or secrets.token_bytes(32)
        self.ttl, self.access = int(ttl), access
        self.default_tenant = tenant_id(default_tenant, "APS_DEFAULT_TENANT")
        self.tenants = {
            k.lower(): tenant_id(v, f"APS_TENANTS[{k}]")
            for k, v in (tenants or {}).items()
        }
        self.platforms = {}
        for digest, entry in (platforms or {}).items():
            if not re.fullmatch(r"[0-9a-f]{64}", digest) or not entry.get(
                "platform_id"
            ):
                raise ValueError(
                    "APS_PLATFORM_KEYS maps a key's SHA-256 (hex) to its platform_id and tenant_id"
                )
            self.platforms[digest] = {
                "platform_id": str(entry["platform_id"]),
                "tenant_id": tenant_id(
                    entry.get("tenant_id", self.default_tenant),
                    f"APS_PLATFORM_KEYS[{entry['platform_id']}]",
                ),
            }
        if not isinstance(any_tenant, (list, tuple, set, frozenset)) or any(
            not isinstance(who, str) or not who.strip() for who in any_tenant
        ):
            raise ValueError(
                "APS_ANY_TENANT lists whom a caller may act for in any tenant: emails and platform:<id>"
            )
        self.any_tenant = frozenset(
            who.strip().lower() if "@" in who else who.strip() for who in any_tenant
        )

    @classmethod
    def from_env(cls, env):
        team, audience = env.get("APS_CF_ACCESS_TEAM"), env.get("APS_CF_ACCESS_AUD")
        return cls(
            secret=env.get("APS_TOKEN_SECRET") or None,
            ttl=int(env.get("APS_TOKEN_TTL") or 12 * 3600),
            tenants=json.loads(env.get("APS_TENANTS") or "{}"),
            default_tenant=env.get("APS_DEFAULT_TENANT") or "default",
            platforms=json.loads(env.get("APS_PLATFORM_KEYS") or "{}"),
            access=CloudflareAccess(team, audience) if team and audience else None,
            any_tenant=json.loads(env.get("APS_ANY_TENANT") or "[]"),
        )

    def tenant_of(self, email):
        email = email.lower()
        return self.tenants.get(
            email,
            self.tenants.get("@" + email.rpartition("@")[2], self.default_tenant),
        )

    def person(self, email, display_name=""):
        email = email.strip().lower()
        return Caller(
            "person", email, self.tenant_of(email), email, "Person", display_name
        )

    def acts_anywhere(self, caller):
        """Whether `caller` may act in any tenant: it acts for someone `APS_ANY_TENANT` lists, as that person or
        platform, or as a run acting for them."""
        return (
            caller.is_authenticated
            and caller.acting_type in ("Person", "Platform")
            and caller.acting_for in self.any_tenant
        )

    def resolve(self, headers):
        """The caller a request's headers name (module docstring), in the tenant its `X-Tenant` names when it may
        act there. A token or key that doesn't check out is a 401, never a quiet fall back to anonymous."""
        found = {k.lower(): v for k, v in dict(headers).items()}
        caller = self._named(found)
        wanted = (found.get("x-tenant") or "").strip()
        if not wanted or wanted == caller.tenant_id:
            return caller
        try:
            tenant_id(wanted, "X-Tenant")
        except ValueError as exc:
            raise Problem(422, "bad_tenant", str(exc)) from exc
        if not self.acts_anywhere(caller):
            raise Problem(
                403,
                "tenant_forbidden",
                f"{caller.id} acts in its own tenant ({caller.tenant_id}), not {wanted}",
            )
        return dataclasses.replace(caller, tenant_id=wanted)

    def _named(self, found):
        """The caller the (lowercased) headers name, in its own tenant."""
        scheme, _, credential = (found.get("authorization") or "").partition(" ")
        if scheme.lower() == "bearer" and credential.strip():
            credential = credential.strip()
            if credential.startswith(TOKEN_PREFIX):
                return self.verify(credential)
            return self.platform(credential, found.get("x-visitor-id"))
        if self.access is not None:
            assertion = found.get("cf-access-jwt-assertion")
            return (
                self.person(self.access.email(assertion)) if assertion else anonymous()
            )
        email = found.get("cf-access-authenticated-user-email")
        return self.person(email) if email and email.strip() else anonymous()

    def platform(self, key, visitor=None):
        entry = self.platforms.get(hashlib.sha256(key.encode()).hexdigest())
        if entry is None:
            raise Problem(
                401, "bad_key", "the bearer credential is not a key this server knows"
            )
        identity = "platform:" + entry["platform_id"]
        if visitor is None:
            return Caller(
                "platform", identity, entry["tenant_id"], identity, "Platform"
            )
        if not VISITOR.fullmatch(visitor):
            raise Problem(
                422,
                "bad_visitor",
                "X-Visitor-Id is 1 to 128 letters, digits, dots, hyphens and underscores",
            )
        return Caller(
            "platform",
            identity,
            entry["tenant_id"],
            f"{entry['platform_id']}/{visitor}",
            "Visitor",
        )

    def mint(self, caller, agent_id):
        """A token for a run of `agent_id` started by `caller`: the run's agent acts for whom the caller acts for,
        in the caller's tenant."""
        payload = {
            "tenant_id": caller.tenant_id,
            "acting_for": caller.acting_for,
            "acting_type": caller.acting_type,
            "agent_id": agent_id,
            "display_name": caller.display_name,
            "exp": int(time.time()) + self.ttl,
        }
        body = _b64(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode())
        return RunToken(f"{TOKEN_PREFIX}{body}.{self._sign(body)}")

    def _sign(self, body):
        return _b64(
            hmac.new(
                self.secret, (TOKEN_PREFIX + body).encode(), hashlib.sha256
            ).digest()
        )

    def verify(self, token):
        """The agent caller a run token names, or a 401."""
        body, _, signature = token.removeprefix(TOKEN_PREFIX).partition(".")
        if not body or not hmac.compare_digest(signature, self._sign(body)):
            raise Problem(
                401, "bad_token", "the run token is not one this server signed"
            )
        try:
            payload = json.loads(_unb64(body))
        except ValueError as exc:
            raise Problem(401, "bad_token", "the run token is malformed") from exc
        if int(payload.get("exp", 0)) < time.time():
            raise Problem(401, "token_expired", "the run token has expired")
        agent = str(payload["agent_id"]).partition("@")[0]
        return Caller(
            "agent",
            f"agent:{agent}",
            payload["tenant_id"],
            payload["acting_for"],
            payload.get("acting_type", "Person"),
            payload.get("display_name", ""),
            agent_id=agent,
        )
