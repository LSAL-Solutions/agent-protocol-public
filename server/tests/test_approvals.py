"""Approvals: a run that stops for a person shows what it asks, on threads, on its event stream and in A2A, and a
resume the policy allows (`ask.answer`) continues it."""

import json
import uuid
from typing import TypedDict

import httpx
import pytest
from conftest import conforms
from langchain.agents import create_agent
from langchain.agents.middleware import HumanInTheLoopMiddleware
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool
from langgraph.graph import START, StateGraph
from langgraph.types import interrupt

from ap_server.echo import echo_graph
from ap_server.main import create_app
from ap_server.policy import Policy
from ap_server.registry import AgentSpec, Registry, ToolSpec

pytestmark = pytest.mark.anyio

LEO = {"Cf-Access-Authenticated-User-Email": "leo@example.com"}
BOB = {"Cf-Access-Authenticated-User-Email": "bob@example.com"}


class State(TypedDict):
    answer: str


def asking_graph():
    """One step that asks a question and keeps the answer."""

    def ask(state):
        return {"answer": interrupt({"question": "deploy?"})}

    builder = StateGraph(State)
    builder.add_node("ask", ask)
    builder.add_edge(START, "ask")
    return builder.compile()


class Mailer(BaseChatModel):
    """Asks to email what it was told, then says it's done once the call has an answer."""

    @property
    def _llm_type(self):
        return "mailer"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        last = messages[-1]
        message = AIMessage(content="done")
        if isinstance(last, HumanMessage):
            call = {"to": "ops@example.com", "body": last.text}
            message = AIMessage(
                content="",
                tool_calls=[
                    {"id": f"c{len(messages)}", "name": "send_email", "args": call}
                ],
            )
        return ChatResult(generations=[ChatGeneration(message=message)])


sent = []


@tool
def send_email(to: str, body: str) -> str:
    """Send an email."""
    sent.append((to, body))
    return f"sent to {to}"


def mailer_agent(rule=True):
    """LangChain's agent with its human-in-the-loop middleware: every email waits for a person."""
    return create_agent(
        Mailer(),
        tools=[send_email],
        middleware=[HumanInTheLoopMiddleware(interrupt_on={"send_email": rule})],
    )


class Pair(TypedDict):
    first: str
    second: str


def pair_graph():
    """Two steps at once, each asking its own question: two interrupts wait together."""

    def first(state):
        return {"first": interrupt("first?")}

    def second(state):
        return {"second": interrupt("second?")}

    builder = StateGraph(Pair)
    builder.add_node("first", first)
    builder.add_node("second", second)
    builder.add_edge(START, "first")
    builder.add_edge(START, "second")
    return builder.compile()


@pytest.fixture(autouse=True)
def clear():
    sent.clear()


def serve(policy=None):
    registry = Registry(
        [
            AgentSpec("asker", asking_graph(), messages=False),
            AgentSpec("mailer", mailer_agent()),
            AgentSpec(
                "strict-mailer",
                mailer_agent({"allowed_decisions": ["approve", "reject"]}),
            ),
            AgentSpec("pair", pair_graph(), messages=False),
            AgentSpec("echo", echo_graph()),
        ],
        tools=[ToolSpec("send_email", effect="outward")],
        policy=policy,
    )
    app = create_app(registry, public_url="http://test")
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    )


@pytest.fixture
async def client():
    async with serve() as c:
        yield c


def say(text):
    return {"messages": [{"role": "user", "content": text}]}


def events(response):
    """A server-sent stream's events, as (event, data)."""
    found, event = [], None
    for line in response.text.splitlines():
        if line.startswith("event: "):
            event = line[len("event: ") :]
        elif line.startswith("data: "):
            found.append((event, json.loads(line[len("data: ") :])))
    return found


async def started(client, agent_id, graph_input, headers=None, metadata=None):
    """A new thread of the caller's with the agent's run on it, stopped for a person."""
    tid = (
        await client.post("/threads", json={"metadata": metadata or {}}, headers=headers)
    ).json()["thread_id"]
    done = await client.post(
        "/runs/wait",
        json={"thread_id": tid, "agent_id": agent_id, "input": graph_input},
        headers=headers,
    )
    assert done.json()["run"]["status"] == "interrupted", done.text
    return tid


async def resume(client, tid, value, headers=None):
    return await client.post(
        "/runs/wait",
        json={"thread_id": tid, "command": {"resume": value}},
        headers=headers,
    )


async def test_a_thread_shows_its_interrupt_and_a_resume_continues_it(client):
    tid = await started(client, "asker", {"answer": ""})
    thread = conforms(
        await client.get(f"/threads/{tid}"), "GET", "/threads/{thread_id}"
    ).json()
    assert thread["status"] == "interrupted"
    [(task_id, [asked])] = thread["interrupts"].items()
    assert asked["value"] == {"question": "deploy?"} and asked["id"]
    [state, *_] = conforms(
        await client.get(f"/threads/{tid}/history"),
        "GET",
        "/threads/{thread_id}/history",
    ).json()
    assert state["tasks"] == [{"id": task_id, "name": "ask", "interrupts": [asked]}]
    assert state["interrupts"] == [asked]
    done = conforms(await resume(client, tid, "yes"), "POST", "/runs/wait").json()
    assert done["run"]["status"] == "success" and done["values"] == {"answer": "yes"}
    thread = (await client.get(f"/threads/{tid}")).json()
    assert thread["status"] == "idle" and thread["interrupts"] == {}


async def test_an_agents_call_runs_once_a_person_approves_it(client):
    tid = await started(client, "mailer", say("ship it"))
    [[asked]] = (await client.get(f"/threads/{tid}")).json()["interrupts"].values()
    [request] = asked["value"]["action_requests"]
    assert request["name"] == "send_email"
    assert request["args"] == {"to": "ops@example.com", "body": "ship it"}
    assert asked["value"]["review_configs"][0]["action_name"] == "send_email"
    assert sent == []
    done = (await resume(client, tid, {"decisions": [{"type": "approve"}]})).json()
    assert done["run"]["status"] == "success"
    assert sent == [("ops@example.com", "ship it")]
    assert done["messages"][-1]["content"] == "done"


async def test_a_rejected_call_does_not_run(client):
    tid = await started(client, "mailer", say("ship it"))
    answer = {"decisions": [{"type": "reject", "message": "not today"}]}
    done = (await resume(client, tid, answer)).json()
    assert done["run"]["status"] == "success" and sent == []
    assert any("not today" in str(m["content"]) for m in done["messages"])


async def test_only_an_interrupted_thread_resumes(client):
    tid = (await client.post("/threads", json={})).json()["thread_id"]
    await client.post(
        "/runs/wait", json={"thread_id": tid, "agent_id": "echo", "input": say("hi")}
    )
    idle = conforms(await resume(client, tid, "yes"), "POST", "/runs/wait")
    assert idle.status_code == 409
    assert idle.json()["code"] == "thread_not_interrupted"
    assert "nothing to resume" in idle.json()["message"]
    nowhere = await client.post(
        "/runs/wait", json={"agent_id": "asker", "command": {"resume": "yes"}}
    )
    assert nowhere.status_code == 422 and nowhere.json()["code"] == "thread_required"
    both = await client.post(
        "/runs/wait",
        json={"thread_id": tid, "input": say("x"), "command": {"resume": "yes"}},
    )
    assert both.status_code == 422 and both.json()["code"] == "input_and_command"


async def test_a_streamed_run_asks_and_input_respond_answers(client):
    tid = (await client.post("/threads", json={})).json()["thread_id"]
    streamed = events(
        await client.post(
            "/runs/stream",
            json={"thread_id": tid, "agent_id": "asker", "input": {"answer": ""}},
        )
    )
    [requested] = [data for event, data in streamed if event == "input.requested"]
    assert requested["namespace"] == [] and requested["timestamp"] > 0
    assert requested["data"]["payload"] == {"question": "deploy?"}
    assert [e for e, _ in streamed][-2:] == ["input.requested", "end"]
    iid = requested["data"]["interruptId"]

    async def respond(params, n=1):
        return await client.post(
            f"/threads/{tid}/commands",
            json={"id": n, "method": "input.respond", "params": params},
        )

    wrong = await respond({"namespace": [], "interruptId": "nope", "response": "x"})
    assert wrong.status_code == 409
    assert {k: wrong.json()[k] for k in ("type", "id", "error")} == {
        "type": "error",
        "id": 1,
        "error": "no_such_interrupt",
    }
    answered = conforms(
        await respond({"namespace": [], "interruptId": iid, "response": "yes"}, 2),
        "POST",
        "/threads/{thread_id}/commands",
    ).json()
    assert answered["type"] == "success" and answered["id"] == 2
    done = (await client.get(f"/runs/{answered['result']['runId']}/wait")).json()
    assert done["run"]["status"] == "success" and done["values"] == {"answer": "yes"}
    again = await respond({"namespace": [], "interruptId": iid, "response": "y"}, 3)
    assert again.status_code == 409 and again.json()["error"] == "no_such_interrupt"
    replay = events(await client.get(f"/runs/{answered['result']['runId']}/stream"))
    assert "input.requested" not in [e for e, _ in replay]


async def test_input_respond_answers_several_and_the_rest_is_not_served_yet(client):
    tid = await started(client, "mailer", say("ship it"))
    [[asked]] = (await client.get(f"/threads/{tid}")).json()["interrupts"].values()
    answered = (
        await client.post(
            f"/threads/{tid}/commands",
            json={
                "id": 1,
                "method": "input.respond",
                "params": {
                    "responses": [
                        {
                            "namespace": [],
                            "interruptId": asked["id"],
                            "response": {"decisions": [{"type": "approve"}]},
                        }
                    ]
                },
            },
        )
    ).json()
    done = (await client.get(f"/runs/{answered['result']['runId']}/wait")).json()
    assert done["run"]["status"] == "success"
    assert sent == [("ops@example.com", "ship it")]
    other = await client.post(
        f"/threads/{tid}/commands", json={"id": 2, "method": "state.get"}
    )
    assert other.status_code == 501 and other.json()["code"] == "not_implemented"
    missing = await client.post(
        f"/threads/{uuid.uuid4()}/commands",
        json={"id": 3, "method": "input.respond", "params": {}},
    )
    assert conforms(missing, "POST", "/threads/{thread_id}/commands").status_code == 404


async def test_an_answer_that_does_not_fit_the_ask_is_refused_before_the_run(client):
    tid = await started(client, "mailer", say("ship it"))
    [[asked]] = (await client.get(f"/threads/{tid}")).json()["interrupts"].values()
    edit = {"type": "edit", "edited_action": {"name": "send_email"}}
    for answer, words in [
        ("yes", 'the answer is {"decisions": [...]}'),
        ({"decisions": []}, "one decision per action request: 1 asked, 0 answered"),
        (
            {"decisions": [{"type": "maybe"}]},
            "the type is one of approve, edit, reject, respond",
        ),
        (
            {"decisions": [edit]},
            "an edit has edited_action, with the tool's name and its args",
        ),
        ({"decisions": [{"type": "respond"}]}, "a response has a message"),
        (
            {"decisions": [{"type": "reject", "message": 7}]},
            "a rejection's message is text",
        ),
    ]:
        refused = conforms(await resume(client, tid, answer), "POST", "/runs/wait")
        assert refused.status_code == 422, refused.text
        assert refused.json()["code"] == "invalid_decision"
        assert asked["id"] in refused.json()["message"]
        assert words in refused.json()["message"]
    thread = (await client.get(f"/threads/{tid}")).json()
    assert thread["status"] == "interrupted" and sent == []
    runs = (await client.get(f"/threads/{tid}/runs")).json()
    assert len(runs) == 1  # the refused answers started no run
    answer = {"decisions": [{"type": "respond", "message": "sent it by hand"}]}
    done = (await resume(client, tid, answer)).json()
    assert done["run"]["status"] == "success" and sent == []
    assert any(m["content"] == "sent it by hand" for m in done["messages"])


async def test_only_the_decisions_an_ask_allows_answer_it(client):
    tid = await started(client, "strict-mailer", say("ship it"))
    [[asked]] = (await client.get(f"/threads/{tid}")).json()["interrupts"].values()
    assert asked["value"]["review_configs"][0]["allowed_decisions"] == [
        "approve",
        "reject",
    ]
    edit = {
        "type": "edit",
        "edited_action": {
            "name": "send_email",
            "args": {"to": "x@example.com", "body": "y"},
        },
    }
    refused = await resume(client, tid, {"decisions": [edit]})
    assert refused.status_code == 422
    assert (
        "decision 1 (send_email): the type is one of approve, reject"
        in refused.json()["message"]
    )
    # By id, as input.respond and A2A answer: the same check, in each protocol's words.
    streamed = await client.post(
        f"/threads/{tid}/commands",
        json={
            "id": 1,
            "method": "input.respond",
            "params": {"interruptId": asked["id"], "response": {"decisions": [edit]}},
        },
    )
    assert streamed.status_code == 422
    assert streamed.json()["error"] == "invalid_argument"
    assert "approve, reject" in streamed.json()["message"]
    assert sent == []
    done = (
        await resume(client, tid, {asked["id"]: {"decisions": [{"type": "approve"}]}})
    ).json()
    assert done["run"]["status"] == "success"
    assert sent == [("ops@example.com", "ship it")]


async def test_several_interrupts_are_answered_by_id(client):
    tid = await started(client, "pair", {"first": "", "second": ""})
    thread = (await client.get(f"/threads/{tid}")).json()
    ids = {
        asked["value"]: asked["id"]
        for found in thread["interrupts"].values()
        for asked in found
    }
    assert set(ids) == {"first?", "second?"}
    alone = await resume(client, tid, "yes")
    assert alone.status_code == 422
    assert alone.json()["code"] == "interrupt_id_required"
    assert "answer each by its id" in alone.json()["message"]
    stale = await resume(client, tid, {"0" * 32: "yes"})
    assert stale.status_code == 409 and stale.json()["code"] == "no_such_interrupt"
    answers = {ids["first?"]: "one", ids["second?"]: "two"}
    done = (await resume(client, tid, answers)).json()
    assert done["run"]["status"] == "success"
    assert done["values"] == {"first": "one", "second": "two"}


def a2a(parts, *, context_id=None, task_id=None, **metadata):
    m = {"messageId": str(uuid.uuid4()), "role": "ROLE_USER", "parts": parts}
    m |= {"contextId": context_id} if context_id else {}
    m |= {"taskId": task_id} if task_id else {}
    m |= {"metadata": metadata} if metadata else {}
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "SendMessage",
        "params": {"message": m},
    }


async def send(client, body, headers=None):
    r = await client.post(
        "/a2a", json=body, headers={"A2A-Version": "1.0", **(headers or {})}
    )
    assert r.status_code == 200, r.text
    return r.json()["result"]["task"]


async def test_a2a_input_required_carries_the_ask_and_a_data_part_answers_it(client):
    task = await send(client, a2a([{"text": "ship it"}], agent_id="mailer"))
    assert task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    [data] = [p["data"] for p in task["status"]["message"]["parts"] if "data" in p]
    [asked] = data["interrupts"]
    assert asked["id"] and asked["value"]["action_requests"][0]["name"] == "send_email"
    assert asked["value"]["review_configs"][0]["action_name"] == "send_email"
    assert sent == []
    answer = {"decisions": [{"type": "approve"}]}
    done = await send(
        client,
        a2a([{"data": answer}], context_id=task["contextId"], task_id=task["id"]),
    )
    assert done["id"] == task["id"]
    assert done["status"]["state"] == "TASK_STATE_COMPLETED"
    assert done["artifacts"][0]["parts"] == [{"text": "done"}]
    assert sent == [("ops@example.com", "ship it")]
    thread = (await client.get(f"/threads/{task['contextId']}")).json()
    assert thread["status"] == "idle" and thread["interrupts"] == {}


async def test_a2a_resume_takes_any_answer_and_fails_without_an_interrupt(client):
    task = await send(client, a2a([{"text": "go"}], agent_id="asker"))
    assert task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    done = await send(
        client,
        a2a(
            [{"data": {"resume": "yes"}}],
            context_id=task["contextId"],
            task_id=task["id"],
        ),
    )
    assert done["status"]["state"] == "TASK_STATE_COMPLETED"
    thread = (await client.get(f"/threads/{task['contextId']}")).json()
    assert thread["values"] == {"answer": "yes"}
    late = await send(
        client, a2a([{"data": {"resume": "again"}}], context_id=task["contextId"])
    )
    assert late["status"]["state"] == "TASK_STATE_FAILED"
    assert "nothing to resume" in late["status"]["message"]["parts"][0]["text"]


async def test_a2a_fails_an_answer_that_does_not_fit_and_takes_the_next(client):
    task = await send(client, a2a([{"text": "ship it"}], agent_id="strict-mailer"))
    context, task_id = task["contextId"], task["id"]
    respond = {"decisions": [{"type": "respond", "message": "done"}]}
    failed = await send(
        client, a2a([{"data": respond}], context_id=context, task_id=task_id)
    )
    assert failed["status"]["state"] == "TASK_STATE_FAILED"
    [reason] = failed["status"]["message"]["parts"]
    assert "the type is one of approve, reject" in reason["text"]
    thread = (await client.get(f"/threads/{context}")).json()
    assert thread["status"] == "interrupted" and sent == []
    reject = {"decisions": [{"type": "reject", "message": "not today"}]}
    done = await send(client, a2a([{"data": reject}], context_id=context))
    assert done["status"]["state"] == "TASK_STATE_COMPLETED" and sent == []


RULES = """
@id("asks-are-answered-by-their-person")
forbid (principal, action == Action::"ask.answer", resource)
  unless { resource has acting_for && resource.acting_for == principal };

@id("outward-calls-are-not-edited")
forbid (principal, action == Action::"ask.answer", resource)
  when { resource.effects.contains("outward") && context.decisions.contains("edit") };
"""


async def test_ask_answer_is_the_policys_on_every_protocol():
    async with serve(Policy(RULES)) as client:
        # Leo shares the thread with his tenant, so Bob sees it: the policy, not ownership, refuses his answer.
        shared = {"visibility": "tenant"}
        tid = await started(client, "mailer", say("ship it"), LEO, shared)
        approve = {"decisions": [{"type": "approve"}]}
        refused = await resume(client, tid, approve, BOB)
        assert refused.status_code == 403 and refused.json()["code"] == "policy_deny"
        assert "asks-are-answered-by-their-person" in refused.json()["message"]
        assert "bob@example.com" in refused.json()["message"]
        [[asked]] = (
            (await client.get(f"/threads/{tid}", headers=BOB)).json()["interrupts"].values()
        )
        streamed = await client.post(
            f"/threads/{tid}/commands",
            json={
                "id": 4,
                "method": "input.respond",
                "params": {
                    "namespace": [],
                    "interruptId": asked["id"],
                    "response": approve,
                },
            },
            headers=BOB,
        )
        assert streamed.status_code == 403
        assert streamed.json()["error"] == "permission_denied"
        assert "asks-are-answered-by-their-person" in streamed.json()["message"]
        edit = {
            "type": "edit",
            "edited_action": {
                "name": "send_email",
                "args": {"to": "x@example.com", "body": "y"},
            },
        }
        edited = await resume(client, tid, {"decisions": [edit]}, LEO)
        assert edited.status_code == 403
        assert "outward-calls-are-not-edited" in edited.json()["message"]
        thread = (await client.get(f"/threads/{tid}", headers=LEO)).json()
        assert sent == [] and thread["status"] == "interrupted"
        allowed = await resume(client, tid, approve, LEO)
        assert allowed.status_code == 200
        assert allowed.json()["run"]["status"] == "success"
        assert sent == [("ops@example.com", "ship it")]

        # A2A: Bob isn't the person the run acts for, so his answer fails the task once Leo shares the context.
        task = await send(client, a2a([{"text": "ship it"}], agent_id="mailer"), LEO)
        context, task_id = task["contextId"], task["id"]
        await client.patch(
            f"/threads/{context}", json={"metadata": shared}, headers=LEO
        )
        failed = await send(
            client, a2a([{"data": approve}], context_id=context, task_id=task_id), BOB
        )
        assert failed["status"]["state"] == "TASK_STATE_FAILED"
        [reason] = failed["status"]["message"]["parts"]
        assert "asks-are-answered-by-their-person" in reason["text"]
        done = await send(client, a2a([{"data": approve}], context_id=context), LEO)
        assert done["status"]["state"] == "TASK_STATE_COMPLETED"
        assert len(sent) == 2
