"""Tenancy: every caller is in a tenant, threads and runs belong to whom they were made for, runs are told who
they run for, an agent calling back with its run's token acts for the same person, and the records outlive the
process."""

import hashlib
import time
from types import SimpleNamespace
from typing import Annotated, TypedDict

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from langchain_core.messages import AIMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.config import get_config
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.runtime import Runtime
from langgraph.store.memory import InMemoryStore

from ap_server.echo import echo_graph
from ap_server.identity import CloudflareAccess, Identities, RunToken
from ap_server.main import create_app
from ap_server.registry import AgentSpec, Problem, Registry
from ap_server.schedules import Schedule

pytestmark = pytest.mark.anyio

ALICE = {"Cf-Access-Authenticated-User-Email": "alice@acme.test"}
AMY = {"Cf-Access-Authenticated-User-Email": "amy@acme.test"}
OSCAR = {"Cf-Access-Authenticated-User-Email": "oscar@other.test"}
KEY = "resume-platform-key"
SEEN, TOKENS = {}, {}


def identities(**kwargs):
    return Identities(
        secret="test-secret",
        tenants={"@acme.test": "acme", "@other.test": "other"},
        platforms={
            hashlib.sha256(KEY.encode()).hexdigest(): {
                "platform_id": "resume",
                "tenant_id": "acme",
            }
        },
        **kwargs,
    )


class Messages(TypedDict):
    messages: Annotated[list, add_messages]


def seeing_graph():
    """Notes what LangGraph tells the run about the server (`runtime.server_info`), and keeps its token aside."""

    def see(state, runtime: Runtime):
        info, configurable = runtime.server_info, get_config()["configurable"]
        SEEN[configurable["thread_id"]] = {
            "assistant_id": info.assistant_id,
            "graph_id": info.graph_id,
            "identity": info.user.identity,
            "tenant_id": info.user["tenant_id"],
            "acting_for": info.user.acting_for,
            "kind": info.user.kind,
            "is_authenticated": info.user.is_authenticated,
        }
        TOKENS[configurable["thread_id"]] = configurable["aps_run_token"]
        return {"messages": [AIMessage(content="seen")]}

    builder = StateGraph(Messages)
    builder.add_node("see", see)
    builder.add_edge(START, "see")
    return builder.compile()


def agents():
    return [
        AgentSpec("echo", echo_graph(), description="Answers with what it was told."),
        AgentSpec("seeing", seeing_graph(), description="Notes its server_info."),
    ]


def say(text):
    return {"messages": [{"role": "user", "content": text}]}


@pytest.fixture
def registry():
    return Registry(agents(), identities=identities())


@pytest.fixture
async def client(registry):
    app = create_app(registry, public_url="http://test")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


async def ran(client, headers, agent_id="echo", text="hi", metadata=None):
    """A new thread of the caller's, with one finished run on it: (thread id, run id)."""
    tid = (
        await client.post(
            "/threads", json={"metadata": metadata or {}}, headers=headers
        )
    ).json()["thread_id"]
    done = await client.post(
        "/runs/wait",
        json={"thread_id": tid, "agent_id": agent_id, "input": say(text)},
        headers=headers,
    )
    assert done.status_code == 200, done.text
    return tid, done.json()["run"]["run_id"]


def bearer(token):
    return {
        "Authorization": "Bearer "
        + (token.value if isinstance(token, RunToken) else token)
    }


def test_each_kind_of_caller_is_in_a_tenant():
    ids = identities()
    alice = ids.resolve(ALICE)
    assert (alice.kind, alice.identity, alice.tenant_id, alice.acting_for) == (
        "person",
        "alice@acme.test",
        "acme",
        "alice@acme.test",
    )
    assert (
        ids.resolve(
            {"Cf-Access-Authenticated-User-Email": "x@elsewhere.test"}
        ).tenant_id
        == "default"
    )
    nobody = ids.resolve({})
    assert (nobody.kind, nobody.tenant_id, nobody.is_authenticated) == (
        "anonymous",
        "public",
        False,
    )
    platform = ids.resolve(bearer(KEY))
    assert (
        platform.kind,
        platform.identity,
        platform.tenant_id,
        platform.acting_for,
    ) == (
        "platform",
        "platform:resume",
        "acme",
        "platform:resume",
    )
    visitor = ids.resolve({**bearer(KEY), "X-Visitor-Id": "v-42"})
    assert (visitor.acting_for, visitor.on_behalf.uid) == (
        "resume/v-42",
        'Visitor::"resume/v-42"',
    )
    agent = ids.resolve(bearer(ids.mint(alice, "researcher@3")))
    assert (agent.kind, agent.identity, agent.tenant_id, agent.acting_for) == (
        "agent",
        "agent:researcher",
        "acme",
        "alice@acme.test",
    )
    assert (
        agent.on_behalf.uid == alice.entity.uid
        and agent.entity.uid == 'Agent::"researcher"'
    )
    # LangGraph's BaseUser: by attribute and by key.
    assert alice["identity"] == alice.identity and "tenant_id" in alice


@pytest.mark.parametrize(
    "headers, code",
    [
        (bearer("not-a-key"), "bad_key"),
        (bearer("aps1.e30.forged"), "bad_token"),
        ({**bearer(KEY), "X-Visitor-Id": "a b"}, "bad_visitor"),
    ],
)
def test_a_credential_that_does_not_check_out_is_refused(headers, code):
    with pytest.raises(Problem) as refused:
        identities().resolve(headers)
    assert refused.value.code == code and refused.value.status in (401, 422)


def test_a_token_is_signed_and_expires():
    ids = identities()
    token = ids.mint(ids.resolve(ALICE), "echo").value
    body, _, signature = token.removeprefix("aps1.").partition(".")
    tampered = (
        "aps1."
        + body[:-2]
        + ("A" if body[-2] != "A" else "B")
        + body[-1]
        + "."
        + signature
    )
    with pytest.raises(Problem, match="not one this server signed"):
        ids.resolve(bearer(tampered))
    with pytest.raises(Problem, match="not one this server signed"):
        Identities(secret="another").resolve(bearer(token))
    stale = Identities(secret="test-secret", ttl=-1).mint(ids.resolve(ALICE), "echo")
    with pytest.raises(Problem, match="expired"):
        ids.resolve(bearer(stale))
    assert repr(ids.mint(ids.resolve(ALICE), "echo")) == "RunToken(…)"


def test_a_caller_acting_for_someone_listed_may_act_in_another_tenant():
    ids = identities(any_tenant=["Alice@Acme.test", "platform:schedule"])
    alice = ids.resolve({**ALICE, "X-Tenant": "other"})
    assert (alice.identity, alice.tenant_id, alice.acting_for) == (
        "alice@acme.test",
        "other",
        "alice@acme.test",
    )
    # Her runs act for her, so they may too; the server's schedules, when listed.
    run = ids.resolve(
        {**bearer(ids.mint(ids.resolve(ALICE), "estate-ops")), "X-Tenant": "other"}
    )
    assert (run.identity, run.tenant_id, run.acting_for) == (
        "agent:estate-ops",
        "other",
        "alice@acme.test",
    )
    scheduled = Schedule("board-dispatch", 1, "acme").caller
    dispatch = ids.resolve(
        {**bearer(ids.mint(scheduled, "board-dispatch")), "X-Tenant": "other"}
    )
    assert (dispatch.identity, dispatch.tenant_id) == ("agent:board-dispatch", "other")
    # Naming one's own tenant changes nothing, for anyone.
    assert ids.resolve({**AMY, "X-Tenant": "acme"}).tenant_id == "acme"
    # Anyone else stays in their own tenant: a person, a platform, its visitor, no one, a run acting for them.
    for headers in (
        AMY,
        bearer(KEY),
        {**bearer(KEY), "X-Visitor-Id": "v-1"},
        {},
        bearer(ids.mint(ids.resolve(AMY), "echo")),
    ):
        with pytest.raises(Problem) as refused:
            ids.resolve({**headers, "X-Tenant": "other"})
        assert (refused.value.status, refused.value.code) == (403, "tenant_forbidden")
    with pytest.raises(Problem) as refused:
        ids.resolve({**ALICE, "X-Tenant": "Not A Tenant"})
    assert (refused.value.status, refused.value.code) == (422, "bad_tenant")
    with pytest.raises(ValueError, match="APS_ANY_TENANT"):
        identities(any_tenant="alice@acme.test")


async def test_in_another_tenant_a_callers_threads_are_its_own_there():
    registry = Registry(agents(), identities=identities(any_tenant=["alice@acme.test"]))
    app = create_app(registry, public_url="http://test")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        there = {**ALICE, "X-Tenant": "other"}
        tid, _ = await ran(client, there)
        thread = (await client.get(f"/threads/{tid}", headers=there)).json()
        assert (thread["metadata"]["tenant_id"], thread["metadata"]["user_id"]) == (
            "other",
            "alice@acme.test",
        )
        assert (await client.get(f"/threads/{tid}", headers=ALICE)).status_code == 404
        assert (await client.get(f"/threads/{tid}", headers=OSCAR)).status_code == 404
        refused = await client.post(
            "/threads", json={}, headers={**OSCAR, "X-Tenant": "acme"}
        )
        assert refused.status_code == 403 and refused.json()["code"] == "tenant_forbidden"


def test_cloudflare_access_assertions_are_verified():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    access = CloudflareAccess("quantlay", "aud-tag")
    access.keys = SimpleNamespace(
        get_signing_key_from_jwt=lambda _: SimpleNamespace(key=key.public_key())
    )
    ids = identities(access=access)

    def signed(**claims):
        claims = {
            "aud": "aud-tag",
            "iss": "https://quantlay.cloudflareaccess.com",
            "exp": int(time.time()) + 60,
            "email": "Alice@Acme.test",
            **claims,
        }
        return {"Cf-Access-Jwt-Assertion": jwt.encode(claims, key, algorithm="RS256")}

    assert ids.resolve(signed()).identity == "alice@acme.test"
    with pytest.raises(Problem, match="not valid"):
        ids.resolve(signed(aud="someone-else"))
    with pytest.raises(Problem, match="not valid"):
        ids.resolve(signed(exp=int(time.time()) - 60))
    # Once assertions are checked, the email header alone names no one.
    assert ids.resolve(ALICE).kind == "anonymous"


async def test_a_thread_is_its_owners_on_every_route(client):
    tid, run_id = await ran(
        client, ALICE, metadata={"tenant_id": "other", "topic": "q3"}
    )
    thread = (await client.get(f"/threads/{tid}", headers=ALICE)).json()
    assert thread["metadata"] == {
        "topic": "q3",
        "tenant_id": "acme",
        "user_id": "alice@acme.test",
        "agent_id": "echo",
    }
    patched = await client.patch(
        f"/threads/{tid}",
        json={"metadata": {"user_id": "amy@acme.test"}},
        headers=ALICE,
    )
    assert patched.json()["metadata"]["user_id"] == "alice@acme.test"
    for someone in (AMY, OSCAR, {}):
        missing = [
            await client.get(f"/threads/{tid}", headers=someone),
            await client.get(f"/threads/{tid}/history", headers=someone),
            await client.patch(
                f"/threads/{tid}", json={"metadata": {"x": 1}}, headers=someone
            ),
            await client.post(f"/threads/{tid}/copy", headers=someone),
            await client.delete(f"/threads/{tid}", headers=someone),
            await client.post(
                "/runs/wait",
                json={"thread_id": tid, "agent_id": "echo", "input": say("mine now")},
                headers=someone,
            ),
            await client.post(
                f"/threads/{tid}/runs/wait",
                json={"assistant_id": "echo", "input": say("mine now")},
                headers=someone,
            ),
            await client.get(f"/threads/{tid}/runs", headers=someone),
            await client.get(f"/threads/{tid}/runs/{run_id}", headers=someone),
            await client.get(f"/runs/{run_id}", headers=someone),
            await client.get(f"/runs/{run_id}/wait", headers=someone),
            await client.get(f"/runs/{run_id}/stream", headers=someone),
            await client.post(f"/runs/{run_id}/cancel", headers=someone),
            await client.delete(f"/runs/{run_id}", headers=someone),
            await client.post(
                f"/threads/{tid}/commands",
                json={
                    "id": 1,
                    "method": "input.respond",
                    "params": {"namespace": [], "interruptId": "x", "response": "y"},
                },
                headers=someone,
            ),
        ]
        assert [r.status_code for r in missing] == [404] * len(missing)
        found = await client.post("/threads/search", json={}, headers=someone)
        assert tid not in [t["thread_id"] for t in found.json()]
        runs = await client.post("/runs/search", json={}, headers=someone)
        assert run_id not in [r["run_id"] for r in runs.json()]
    mine = await client.post(
        "/threads/search", json={"metadata": {"topic": "q3"}}, headers=ALICE
    )
    assert [t["thread_id"] for t in mine.json()] == [tid]
    assert (await client.get(f"/threads/{tid}", headers=ALICE)).json()["values"][
        "messages"
    ]


async def test_a_shared_thread_is_seen_across_its_tenant_and_no_further(client):
    tid, _ = await ran(client, ALICE, metadata={"visibility": "tenant"})
    assert (await client.get(f"/threads/{tid}", headers=AMY)).status_code == 200
    assert (await client.get(f"/threads/{tid}", headers=OSCAR)).status_code == 404
    # Amy's copy is Amy's.
    copied = (await client.post(f"/threads/{tid}/copy", headers=AMY)).json()
    assert copied["metadata"]["user_id"] == "amy@acme.test"
    assert [m["content"] for m in copied["messages"]] == ["hi", "echo: hi"]


async def test_a_run_is_told_who_it_runs_for(client, registry):
    tid = (await client.post("/threads", json={}, headers=ALICE)).json()["thread_id"]
    done = await client.post(
        f"/threads/{tid}/runs/wait",
        json={
            "assistant_id": "seeing",
            "input": say("who am I?"),
            # A body can't speak for the server: these are replaced by the server's own.
            "config": {
                "configurable": {
                    "assistant_id": "forged",
                    "langgraph_auth_user": {"identity": "amy@acme.test"},
                    "aps_run_token": "aps1.forged",
                }
            },
        },
        headers=ALICE,
    )
    assert done.status_code == 200, done.text
    assert SEEN[tid] == {
        "assistant_id": "seeing",
        "graph_id": "seeing",
        "identity": "alice@acme.test",
        "tenant_id": "acme",
        "acting_for": "alice@acme.test",
        "kind": "person",
        "is_authenticated": True,
    }
    assert isinstance(TOKENS[tid], RunToken)
    # The token is never kept with the thread's checkpoints.
    async for checkpoint in registry.checkpointer.alist(
        {"configurable": {"thread_id": tid}}
    ):
        assert (
            "aps1." not in repr(checkpoint.metadata)
            and "aps_run_token" not in checkpoint.metadata
        )


async def test_a_member_acts_for_the_person_its_leader_runs_for(client, registry):
    leader, _ = await ran(client, ALICE, agent_id="seeing")
    member = bearer(TOKENS[leader])
    tid, run_id = await ran(client, member, text="from the leader")
    thread = (await client.get(f"/threads/{tid}", headers=ALICE)).json()
    assert thread["metadata"]["tenant_id"] == "acme"
    assert thread["metadata"]["user_id"] == "alice@acme.test"
    assert registry.runs.get(run_id).subject.identity == "agent:seeing"
    assert (await client.get(f"/threads/{tid}", headers=AMY)).status_code == 404
    # A member of a member still acts for Alice.
    grandchild, _ = await ran(client, member, agent_id="seeing")
    assert SEEN[grandchild]["acting_for"] == "alice@acme.test"
    assert SEEN[grandchild]["identity"] == "agent:seeing"


async def test_a_platform_visitor_has_threads_of_its_own(client):
    visitor = {**bearer(KEY), "X-Visitor-Id": "v-1"}
    tid, _ = await ran(client, visitor)
    thread = (await client.get(f"/threads/{tid}", headers=visitor)).json()
    assert thread["metadata"]["user_id"] == "resume/v-1"
    other = {**bearer(KEY), "X-Visitor-Id": "v-2"}
    assert (await client.get(f"/threads/{tid}", headers=other)).status_code == 404
    assert (await client.get(f"/threads/{tid}", headers=bearer(KEY))).status_code == 404


async def test_the_store_stays_inside_the_tenant(client):
    # A store label has no dots, so an email is kept as a label with each dot as ~2E (the harness's label()).
    note = {
        "namespace": ["acme", "user", "alice@acme~2Etest"],
        "key": "prefs",
        "value": {"tone": "brief"},
    }
    assert (
        await client.put("/store/items", json=note, headers=ALICE)
    ).status_code == 204
    outside = await client.put(
        "/store/items", json={**note, "namespace": ["other", "x"]}, headers=ALICE
    )
    assert outside.status_code == 403 and outside.json()["code"] == "outside_tenant"
    params = [("namespace", n) for n in note["namespace"]] + [("key", "prefs")]
    assert (
        await client.get("/store/items", params=params, headers=AMY)
    ).status_code == 200
    assert (
        await client.get("/store/items", params=params, headers=OSCAR)
    ).status_code == 404
    found = await client.post(
        "/store/items/search", json={"namespace_prefix": ["acme"]}, headers=OSCAR
    )
    assert found.json() == {"items": []}
    everything = await client.post("/store/items/search", json={}, headers=OSCAR)
    assert everything.json() == {"items": []}
    # The server's own records ("aps", ...) are no one's to read.
    await ran(client, ALICE)
    spaces = (await client.post("/store/namespaces", json={}, headers=ALICE)).json()
    assert spaces == [["acme", "user", "alice@acme~2Etest"]]
    kept = await client.post(
        "/store/namespaces", json={"prefix": ["aps"]}, headers=ALICE
    )
    assert kept.json() == []


async def test_threads_and_runs_outlive_the_process():
    store, saver = InMemoryStore(), InMemorySaver()
    first = Registry(agents(), store=store, checkpointer=saver, identities=identities())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(first)), base_url="http://test"
    ) as client:
        tid, run_id = await ran(client, ALICE, metadata={"topic": "q3"})
        cut_short, cut_run = await ran(client, ALICE)
    # A run still going when the process stops.
    stopped = first.runs.get(cut_run)
    stopped.status = "running"
    await first.runs.save(stopped)
    first.threads.records[cut_short].status = "busy"
    await first.threads.save(first.threads.records[cut_short])

    second = Registry(
        agents(), store=store, checkpointer=saver, identities=identities()
    )
    await second.load()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(second)), base_url="http://test"
    ) as client:
        found = await client.post(
            "/threads/search", json={"metadata": {"topic": "q3"}}, headers=ALICE
        )
        [thread] = found.json()
        assert (
            thread["thread_id"] == tid
            and thread["metadata"]["user_id"] == "alice@acme.test"
        )
        assert [m["content"] for m in thread["messages"]] == ["hi", "echo: hi"]
        assert (await client.get(f"/threads/{tid}", headers=OSCAR)).status_code == 404
        run = (await client.get(f"/runs/{run_id}", headers=ALICE)).json()
        assert run["status"] == "success"
        # The run in flight when the process stopped goes on, as the same run (tests/test_restarts.py).
        await second.runs.wait(stopped.run_id)
        assert second.runs.get(stopped.run_id).status == "success"
        assert (await client.get(f"/threads/{cut_short}", headers=ALICE)).json()[
            "status"
        ] == "idle"
        # And the thread takes new runs.
        more = await client.post(
            "/runs/wait",
            json={"thread_id": tid, "input": say("again")},
            headers=ALICE,
        )
        assert more.json()["run"]["status"] == "success"
