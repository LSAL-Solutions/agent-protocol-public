"""The LangGraph SDK's runs on a thread, with the SDK itself: each route, the multitask strategies and the
statuses, and Deep Agents leading a member agent served here through its async subagents."""

import asyncio
import json
import threading
import time
from contextlib import asynccontextmanager
from typing import Annotated, TypedDict

import anyio
import httpx
import pytest
import uvicorn
from conftest import conforms
from deepagents import AsyncSubAgent, create_deep_agent
from langchain.agents import create_agent
from langchain_core.language_models import BaseChatModel
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.runtime import Runtime
from langgraph.types import interrupt
from langgraph_sdk import get_client
from langgraph_sdk.client import LangGraphClient
from langgraph_sdk.errors import (
    ConflictError,
    NotFoundError,
    PermissionDeniedError,
    UnprocessableEntityError,
)

from ap_server.identity import anonymous
from ap_server.main import create_app
from ap_server.policy import Policy
from ap_server.registry import AgentSpec, Registry

pytestmark = pytest.mark.anyio

LEO = {"Cf-Access-Authenticated-User-Email": "leo@example.com"}
BOB = {"Cf-Access-Authenticated-User-Email": "bob@example.com"}


def say(text):
    return {"messages": [{"role": "user", "content": text}]}


class Gate:
    """What `held` runs wait on, until a test opens it: a run in flight for as long as a test needs one."""

    event = None


class Messages(TypedDict):
    messages: Annotated[list, add_messages]


def held_graph():
    """Answers each message; one that says "hold" waits for the gate first."""

    async def work(state):
        last = state["messages"][-1]
        if "hold" in last.content:
            await Gate.event.wait()
        return {"messages": [AIMessage(content=f"done: {last.content}")]}

    builder = StateGraph(Messages)
    builder.add_node("work", work)
    builder.add_edge(START, "work")
    return builder.compile()


class Answer(TypedDict):
    answer: str


def asking_graph():
    def ask(state):
        return {"answer": interrupt({"question": "deploy?"})}

    builder = StateGraph(Answer)
    builder.add_node("ask", ask)
    builder.add_edge(START, "ask")
    return builder.compile()


def broken_graph():
    def fail(state):
        raise RuntimeError("the barn is locked")

    builder = StateGraph(Messages)
    builder.add_node("fail", fail)
    builder.add_edge(START, "fail")
    return builder.compile()


@pytest.fixture(autouse=True)
def gate():
    Gate.event = asyncio.Event()
    return Gate.event


class Who(TypedDict):
    name: str


def greeting_graph():
    def greet(state, runtime: Runtime[Who]):
        return {"messages": [AIMessage(content=f"hello {runtime.context['name']}")]}

    builder = StateGraph(Messages, context_schema=Who)
    builder.add_node("greet", greet)
    builder.add_edge(START, "greet")
    return builder.compile()


def agents():
    return [
        AgentSpec("held", held_graph()),
        AgentSpec("greeter", greeting_graph()),
        AgentSpec("asker", asking_graph(), messages=False),
        AgentSpec("broken", broken_graph()),
    ]


@pytest.fixture
def registry():
    return Registry(agents())


def sdk_on(app):
    """The SDK's own client, on the app: `get_client` takes no transport, so the client is built around one."""
    return LangGraphClient(
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        )
    )


@pytest.fixture
async def sdk(app):
    async with sdk_on(app) as c:
        yield c


async def until(sdk, thread_id, run_id, *statuses):
    """The run once its status is among `statuses`; a `dict` among them is the caller's headers."""
    headers = next((s for s in statuses if isinstance(s, dict)), None)
    statuses = [s for s in statuses if not isinstance(s, dict)]
    for _ in range(1000):
        run = await sdk.runs.get(thread_id, run_id, headers=headers)
        if run["status"] in statuses:
            return run
        await asyncio.sleep(0.01)
    raise AssertionError(f"run {run_id} is {run['status']}, not {statuses}")


async def said(sdk, thread_id, text):
    """Once the thread's latest message is `text`: a run's input is on the thread before a test cancels it."""
    for _ in range(1000):
        messages = (await sdk.threads.get(thread_id))["values"].get("messages") or []
        if messages and messages[-1]["content"] == text:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"thread {thread_id} never said {text!r}")


async def test_the_sdk_starts_checks_and_lists_runs_on_a_thread(sdk, client, gate):
    # threads.create sends what LangGraph Platform takes: all of it is accepted (ttl and supersteps not applied).
    thread = await sdk.threads.create(
        metadata={"team": "barn"},
        if_exists="do_nothing",
        graph_id="held",
        ttl=30,
        supersteps=[{"updates": [{"values": {"messages": []}, "as_node": "work"}]}],
    )
    tid = thread["thread_id"]
    assert thread["metadata"] == {
        "team": "barn",
        "graph_id": "held",
        "tenant_id": "public",
        "user_id": "anonymous",
    }
    created = []
    run = await sdk.runs.create(
        tid,
        "held",
        input=say("hold the count"),
        metadata={"asked_by": "leader"},
        on_run_created=created.append,
    )
    assert set(run) == {
        "run_id",
        "thread_id",
        "assistant_id",
        "created_at",
        "updated_at",
        "status",
        "metadata",
        "kwargs",
        "multitask_strategy",
    }
    assert run["thread_id"] == tid and run["assistant_id"] == "held"
    assert run["status"] == "pending" and run["multitask_strategy"] == "enqueue"
    assert run["metadata"] == {"asked_by": "leader"}
    assert run["kwargs"] == {"input": say("hold the count"), "stream_mode": ["values"]}
    assert created == [{"run_id": run["run_id"], "thread_id": tid}]

    rid = run["run_id"]
    assert (await until(sdk, tid, rid, "running"))["status"] == "running"
    # Agent Protocol's statuses have no `running`: the same run is `pending` on its routes.
    spec = conforms(await client.get(f"/runs/{rid}"), "GET", "/runs/{run_id}")
    assert spec.json()["status"] == "pending"
    found = await client.post("/runs/search", json={"status": "pending"})
    assert [r["run_id"] for r in found.json()] == [rid]
    assert (await sdk.threads.get(tid))["status"] == "busy"

    gate.set()
    done = await until(sdk, tid, rid, "success")
    assert done["updated_at"] >= done["created_at"] and "error" not in done
    # What Deep Agents reads once a run succeeds: the last message's content.
    values = (await sdk.threads.get(tid))["values"]
    assert values["messages"][-1]["content"] == "done: hold the count"
    assert values["messages"][-1]["type"] == "ai"

    second = await sdk.runs.create(tid, "held", input=say("again"))
    await until(sdk, tid, second["run_id"], "success")
    listed = await sdk.runs.list(tid)
    assert [r["run_id"] for r in listed] == [second["run_id"], rid]
    assert [r["run_id"] for r in await sdk.runs.list(tid, limit=1, offset=1)] == [rid]
    assert await sdk.runs.list(tid, status="error") == []

    with pytest.raises(NotFoundError):
        await sdk.runs.get((await sdk.threads.create())["thread_id"], rid)
    with pytest.raises(NotFoundError):
        await sdk.runs.create(tid, "nobody", input=say("hi"))


async def test_wait_and_stream_start_a_run_and_answer_it(sdk, gate):
    gate.set()
    tid = (await sdk.threads.create())["thread_id"]
    values = await sdk.runs.wait(tid, "held@2", input=say("count"))
    assert values["messages"][-1]["content"] == "done: count"
    [run] = await sdk.runs.list(tid)
    # A version is the registry's agent ids' to resolve: the agent before the `@` ran, the whole id is kept.
    assert run["assistant_id"] == "held@2" and run["metadata"] == {
        "assistant_id": "held@2"
    }

    parts = [
        p
        async for p in sdk.runs.stream(
            tid, "held", input=say("stream"), stream_mode=["values", "messages-tuple"]
        )
    ]
    events = [p.event for p in parts]
    assert events[0] == "metadata" and events[-1] == "end"
    assert {"values", "messages"} <= set(events)
    streamed = parts[0].data["run_id"]
    assert (await sdk.runs.get(tid, streamed))["status"] == "success"
    last = [p.data for p in parts if p.event == "values"][-1]
    assert last["messages"][-1]["content"] == "done: stream"

    fresh = "33333333-3333-4333-8333-333333333333"
    # wait reads its answer as it would reconnect to it, so the SDK raises httpx's error, not its own.
    with pytest.raises(httpx.HTTPStatusError, match="thread_not_found"):
        await sdk.runs.wait(fresh, "held", input=say("hi"))
    made = await sdk.runs.wait(fresh, "held", input=say("hi"), if_not_exists="create")
    assert made["messages"][-1]["content"] == "done: hi"


async def test_a_paused_run_is_interrupted_and_a_resume_continues_it(sdk):
    tid = (await sdk.threads.create())["thread_id"]
    paused = await sdk.runs.wait(tid, "asker", input={})
    [asked] = paused["__interrupt__"]
    assert asked["value"] == {"question": "deploy?"}
    [run] = await sdk.runs.list(tid)
    assert run["status"] == "interrupted"
    assert (await sdk.threads.get(tid))["status"] == "interrupted"
    done = await sdk.runs.wait(tid, "asker", command={"resume": "yes"})
    assert done == {"answer": "yes"}
    assert (await sdk.runs.list(tid))[0]["status"] == "success"


async def test_a_failed_run_says_why(sdk):
    tid = (await sdk.threads.create())["thread_id"]
    with pytest.raises(Exception, match="RuntimeError: the barn is locked"):
        await sdk.runs.wait(tid, "broken", input=say("open"))
    [run] = await sdk.runs.list(tid)
    assert run["status"] == "error"
    assert run["error"] == "RuntimeError: the barn is locked"


async def test_multitask_reject_interrupt_rollback_and_enqueue(sdk, gate):
    tid = (await sdk.threads.create())["thread_id"]
    first = await sdk.runs.create(tid, "held", input=say("hold one"))
    await until(sdk, tid, first["run_id"], "running")
    await said(sdk, tid, "hold one")

    # reject: the thread's run goes on.
    with pytest.raises(ConflictError, match="has a run in progress"):
        await sdk.runs.create(
            tid, "held", input=say("two"), multitask_strategy="reject"
        )
    assert (await sdk.runs.get(tid, first["run_id"]))["status"] == "running"

    # interrupt: the run in flight is cancelled, and the new one starts once it has stopped.
    second = await sdk.runs.create(
        tid, "held", input=say("two"), multitask_strategy="interrupt"
    )
    assert second["multitask_strategy"] == "interrupt"
    await until(sdk, tid, second["run_id"], "success")
    assert (await sdk.runs.get(tid, first["run_id"]))["status"] == "interrupted"

    # rollback is the same here.
    third = await sdk.runs.create(tid, "held", input=say("hold three"))
    await until(sdk, tid, third["run_id"], "running")
    await said(sdk, tid, "hold three")
    fourth = await sdk.runs.create(
        tid, "held", input=say("four"), multitask_strategy="rollback"
    )
    await until(sdk, tid, fourth["run_id"], "success")
    assert (await sdk.runs.get(tid, third["run_id"]))["status"] == "interrupted"
    messages = (await sdk.threads.get(tid))["values"]["messages"]
    assert [m["content"] for m in messages] == [
        "hold one",
        "two",
        "done: two",
        "hold three",
        "four",
        "done: four",
    ]

    # enqueue, the default as on LangGraph Platform: the new run waits, pending, for the one in flight to end.
    fifth = await sdk.runs.create(tid, "held", input=say("hold five"))
    await until(sdk, tid, fifth["run_id"], "running")
    sixth = await sdk.runs.create(tid, "held", input=say("six"))
    assert sixth["multitask_strategy"] == "enqueue"
    await asyncio.sleep(0.05)
    assert (await sdk.runs.get(tid, sixth["run_id"]))["status"] == "pending"
    gate.set()
    ended = await until(sdk, tid, sixth["run_id"], "success")
    assert (await sdk.runs.get(tid, fifth["run_id"]))["status"] == "success"
    assert (
        ended["updated_at"] >= (await sdk.runs.get(tid, fifth["run_id"]))["updated_at"]
    )
    messages = (await sdk.threads.get(tid))["values"]["messages"]
    assert [m["content"] for m in messages][-4:] == [
        "hold five",
        "done: hold five",
        "six",
        "done: six",
    ]
    assert (await sdk.threads.get(tid))["status"] == "idle"

    with pytest.raises(UnprocessableEntityError, match="multitask_strategy is among"):
        await sdk.runs.create(tid, "held", input=say("x"), multitask_strategy="later")


async def test_run_options_reach_the_graph(sdk, registry):
    # interrupt_before: the run pauses before the node, and a run without input goes on from there.
    tid = (await sdk.threads.create())["thread_id"]
    paused = await sdk.runs.wait(
        tid, "held", input=say("one"), interrupt_before=["work"]
    )
    assert [m["content"] for m in paused["messages"]] == ["one"]
    assert (await sdk.runs.list(tid))[0]["status"] == "interrupted"
    done = await sdk.runs.wait(tid, "held", input=None, durability="exit")
    assert [m["content"] for m in done["messages"]] == ["one", "done: one"]

    # context: the graph's runtime context.
    greeted = (await sdk.threads.create())["thread_id"]
    out = await sdk.runs.wait(
        greeted, "greeter", input=say("hi"), context={"name": "Ada"}
    )
    assert out["messages"][-1]["content"] == "hello Ada"

    # checkpoint_id: the run starts from that checkpoint, not from the thread's latest.
    await sdk.runs.wait(tid, "held", input=say("two"))
    graph = (await registry.agents.get("held")).graph
    async for state in graph.aget_state_history({"configurable": {"thread_id": tid}}):
        said_so_far = [m.content for m in state.values.get("messages", ())]
        if said_so_far == ["one", "done: one"] and not state.next:
            after_one = state.config["configurable"]["checkpoint_id"]
            break
    forked = await sdk.runs.wait(
        tid, "held", input=say("three"), checkpoint_id=after_one
    )
    assert [m["content"] for m in forked["messages"]] == [
        "one",
        "done: one",
        "three",
        "done: three",
    ]


async def test_cancel_stops_a_run_and_says_so(sdk, registry):
    tid = (await sdk.threads.create())["thread_id"]
    run = await sdk.runs.create(tid, "held", input=say("hold on"))
    # Cancelled at once, before its graph may have started: it still ends, interrupted.
    assert await sdk.runs.cancel(tid, run["run_id"]) is None
    await until(sdk, tid, run["run_id"], "interrupted")
    assert registry.runs.in_flight(tid) == []

    again = await sdk.runs.create(tid, "held", input=say("hold again"))
    await said(sdk, tid, "hold again")
    stopped = await sdk.runs.cancel(tid, again["run_id"], wait=True)
    assert [m["content"] for m in stopped["messages"]][-1] == "hold again"
    assert (await sdk.runs.get(tid, again["run_id"]))["status"] == "interrupted"

    other = (await sdk.threads.create())["thread_id"]
    with pytest.raises(NotFoundError):
        await sdk.runs.cancel(other, again["run_id"])


async def test_a_run_cancelled_before_its_first_step_still_ends(registry):
    """Cancelled before its task has taken a step, a run would never settle its status, and its thread would
    refuse every later run as busy."""
    thread = await registry.threads.create(caller=anonymous())
    body = {"thread_id": thread.thread_id, "agent_id": "held", "input": say("hi")}
    run = await registry.runs.start(body, anonymous())
    await registry.runs.cancel(run.run_id, wait=True)
    assert (
        run.status == "interrupted" and registry.runs.in_flight(thread.thread_id) == []
    )
    again = await registry.runs.start(body, anonymous())
    await registry.runs.wait(again.run_id)
    assert again.status == "success"


async def test_a_caller_who_may_not_run_the_agent_cannot_interrupt_its_run():
    rule = (
        '@id("bob-may-not-run-held")\n'
        'forbid (principal == Person::"bob@example.com", action == Action::"agent.run", '
        'resource == Agent::"held");\n'
    )
    registry = Registry(agents(), policy=Policy(rule))
    async with sdk_on(create_app(registry, public_url="http://test")) as sdk:
        # Leo's thread, shared with his tenant: Bob sees it, and the policy is what stops him.
        shared = {"visibility": "tenant"}
        tid = (await sdk.threads.create(metadata=shared, headers=LEO))["thread_id"]
        run = await sdk.runs.create(tid, "held", input=say("hold it"), headers=LEO)
        await until(sdk, tid, run["run_id"], "running", LEO)
        # The strategy applies once the checks pass: a refused caller leaves the thread's run going.
        with pytest.raises(PermissionDeniedError, match="bob-may-not-run-held"):
            await sdk.runs.create(
                tid,
                "held",
                input=say("stop it"),
                multitask_strategy="interrupt",
                headers=BOB,
            )
        assert (await sdk.runs.get(tid, run["run_id"], headers=LEO))[
            "status"
        ] == "running"
        assert len(await sdk.runs.list(tid, headers=LEO)) == 1
        await sdk.runs.cancel(tid, run["run_id"], wait=True, headers=LEO)


# ---- Deep Agents: a team leader starting, checking, updating and cancelling a member served here ----


class Counter(BaseChatModel):
    """The member's model: "Four sacks.", after a long count when its latest instruction says "slowly"."""

    @property
    def _llm_type(self):
        return "counter"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        message = AIMessage(content="Four sacks.")
        return ChatResult(generations=[ChatGeneration(message=message)])

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        told = [m for m in messages if isinstance(m, HumanMessage)]
        if told and "slowly" in told[-1].text:
            await asyncio.sleep(60)
        return self._generate(messages)


def member():
    return create_agent(Counter())


class Leader(GenericFakeChatModel):
    """The leader's model, scripted: each turn is the next message, with `{task}` standing for the task id the
    start tool last returned (the member's thread on the server), which no script can know beforehand."""

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        launched = [
            str(m.content).rsplit("task_id: ", 1)[-1]
            for m in messages
            if isinstance(m, ToolMessage)
            and str(m.content).startswith("Launched async subagent.")
        ]
        turn = super()._generate(messages, stop, run_manager, **kwargs)
        message = turn.generations[0].message
        filled = json.dumps(
            {"content": message.content, "tool_calls": message.tool_calls}
        ).replace("{task}", launched[-1] if launched else "")
        return ChatResult(
            generations=[ChatGeneration(message=AIMessage(**json.loads(filled)))]
        )


def call(name, **args):
    return AIMessage(
        content="",
        tool_calls=[
            {"id": f"{name}-{time.monotonic_ns()}", "name": name, "args": args}
        ],
    )


def start(description):
    return call("start_async_task", description=description, subagent_type="researcher")


def leader(url, turns):
    return create_deep_agent(
        model=Leader(messages=iter(turns)),
        subagents=[
            AsyncSubAgent(
                name="researcher",
                description="Counts what is in the barn.",
                graph_id="researcher",
                url=url,
            )
        ],
        checkpointer=InMemorySaver(),
    )


async def tell(team_leader, how, text):
    """One turn of the conversation with the leader, through Deep Agents' sync tools and SDK client (`invoke`,
    in a worker thread) or its async ones (`ainvoke`)."""
    state, config = say(text), {"configurable": {"thread_id": "leader"}}
    if how == "invoke":
        return await anyio.to_thread.run_sync(lambda: team_leader.invoke(state, config))
    return await team_leader.ainvoke(state, config)


def replied(state, tool):
    """What the leader's `tool` answered last."""
    return [
        m.content
        for m in state["messages"]
        if isinstance(m, ToolMessage) and m.name == tool
    ][-1]


@asynccontextmanager
async def served(registry):
    """The app on a free local port, in a thread, since Deep Agents' clients reach a server by its URL; and the
    SDK's client on it, for the test to look at the member's runs."""
    server = uvicorn.Server(
        uvicorn.Config(
            create_app(registry), host="127.0.0.1", port=0, log_level="warning"
        )
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        for _ in range(1000):
            if server.started:
                break
            await asyncio.sleep(0.01)
        assert server.started, "the server did not start"
        url = f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"
        async with get_client(url=url, api_key=None) as sdk:
            yield url, sdk
    finally:
        server.should_exit = True
        await anyio.to_thread.run_sync(thread.join, 10)


@pytest.mark.parametrize("how", ["invoke", "ainvoke"])
async def test_a_deep_agent_starts_a_member_here_and_checks_its_answer(how):
    registry = Registry([AgentSpec("researcher", member())])
    async with served(registry) as (url, sdk):
        team_leader = leader(
            url,
            [
                start("Count the sacks in the barn."),
                "Started {task}.",
                call("check_async_task", task_id="{task}"),
                "The researcher has counted them.",
            ],
        )
        first = await tell(team_leader, how, "How many sacks are in the barn?")
        [task] = first["async_tasks"].values()
        assert first["messages"][-1].content == f"Started {task['task_id']}."
        assert task["status"] == "running" and task["thread_id"] == task["task_id"]
        await until(sdk, task["thread_id"], task["run_id"], "success")

        second = await tell(team_leader, how, "Is it done?")
        checked = json.loads(replied(second, "check_async_task"))
        assert checked == {
            "status": "success",
            "thread_id": task["thread_id"],
            "result": "Four sacks.",
        }
        assert second["async_tasks"][task["task_id"]]["status"] == "success"
        member_thread = await sdk.threads.get(task["thread_id"])
        assert [
            (m["type"], m["content"]) for m in member_thread["values"]["messages"]
        ] == [
            ("human", "Count the sacks in the barn."),
            ("ai", "Four sacks."),
        ]


@pytest.mark.parametrize("how", ["invoke", "ainvoke"])
async def test_a_deep_agent_updates_and_cancels_its_members_tasks(how):
    registry = Registry([AgentSpec("researcher", member())])
    async with served(registry) as (url, sdk):
        team_leader = leader(
            url,
            [
                start("Count the sacks slowly."),
                "Started {task}.",
                call(
                    "update_async_task",
                    task_id="{task}",
                    message="Just give me the number.",
                ),
                "Told it to hurry.",
                call("check_async_task", task_id="{task}"),
                "Four.",
                start("Count the sacks slowly, once more."),
                call("cancel_async_task", task_id="{task}"),
                "Never mind.",
            ],
        )
        first = await tell(team_leader, how, "Count the sacks.")
        [task] = first["async_tasks"].values()
        tid = task["thread_id"]
        await until(sdk, tid, task["run_id"], "running")
        await said(sdk, tid, "Count the sacks slowly.")

        # update_async_task: a new run on the member's thread, interrupting the one in flight.
        second = await tell(team_leader, how, "Hurry up.")
        updated = second["async_tasks"][task["task_id"]]
        assert updated["run_id"] != task["run_id"]
        assert (
            replied(second, "update_async_task")
            == f"Updated async subagent. task_id: {tid}"
        )
        done = await until(sdk, tid, updated["run_id"], "success")
        assert done["multitask_strategy"] == "interrupt"
        assert (await sdk.runs.get(tid, task["run_id"]))["status"] == "interrupted"

        third = await tell(team_leader, how, "Well?")
        assert json.loads(replied(third, "check_async_task"))["result"] == "Four sacks."
        # The member saw the whole conversation, the update after the first instruction.
        member_thread = await sdk.threads.get(tid)
        assert [
            (m["type"], m["content"]) for m in member_thread["values"]["messages"]
        ] == [
            ("human", "Count the sacks slowly."),
            ("human", "Just give me the number."),
            ("ai", "Four sacks."),
        ]

        # cancel_async_task: the member's run stops.
        fourth = await tell(team_leader, how, "Count them again, actually no.")
        [again] = [t for t in fourth["async_tasks"].values() if t["task_id"] != tid]
        assert replied(fourth, "cancel_async_task") == (
            f"Cancelled async subagent task: {again['task_id']}"
        )
        assert again["status"] == "cancelled"
        stopped = await until(sdk, again["thread_id"], again["run_id"], "interrupted")
        assert stopped["status"] == "interrupted"
        assert registry.runs.in_flight(again["thread_id"]) == []


async def test_the_policy_decides_whether_a_leader_may_start_a_member():
    rule = (
        '@id("researchers-are-off")\n'
        'forbid (principal, action == Action::"agent.run", resource == Agent::"researcher");\n'
    )
    registry = Registry([AgentSpec("researcher", member())], policy=Policy(rule))
    async with served(registry) as (url, sdk):
        team_leader = leader(url, [start("Count the sacks."), "It was refused."])
        state = await tell(team_leader, "invoke", "How many sacks?")
        refused = replied(state, "start_async_task")
        assert refused.startswith("Failed to launch async subagent 'researcher': ")
        assert "anonymous may not run researcher (researchers-are-off)" in refused
        assert not state.get("async_tasks")
        # Deep Agents made the member's thread before it asked for the run: the thread is there, with no run.
        [thread] = registry.threads.records
        assert await sdk.runs.list(thread) == []
        assert (await sdk.threads.get(thread))["status"] == "idle"
