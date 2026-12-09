import uuid

import pytest

pytestmark = pytest.mark.anyio


def message(text, context_id=None, **metadata):
    m = {"messageId": str(uuid.uuid4()), "role": "ROLE_USER", "parts": [{"text": text}]}
    if context_id:
        m["contextId"] = context_id
    if metadata:
        m["metadata"] = metadata
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "SendMessage",
        "params": {"message": m},
    }


async def send(client, body):
    r = await client.post("/a2a", json=body, headers={"A2A-Version": "1.0"})
    assert r.status_code == 200, r.text
    return r.json()


async def test_the_card_names_each_agent_as_a_skill(client):
    card = (await client.get("/.well-known/agent-card.json")).json()
    assert card["supportedInterfaces"] == [
        {
            "url": "http://test/a2a",
            "protocolBinding": "JSONRPC",
            "protocolVersion": "1.0",
        }
    ]
    assert [s["id"] for s in card["skills"]] == ["echo"] and card["capabilities"][
        "streaming"
    ] is True


async def test_each_skill_names_the_tenants_its_agent_serves():
    from ap_server.a2a_server import agent_card
    from ap_server.registry import AgentSpec

    card = agent_card(
        [
            AgentSpec("desk", None, metadata={"tenants": ["readers", "readers", 7]}),
            AgentSpec(
                "ops",
                None,
                metadata={"tenants": ["internal"]},
                skills=({"id": "board", "name": "Board", "description": "Works the board."},),
            ),
            AgentSpec("echo", None, metadata={"tenants": "not a list"}),
        ],
        "http://test",
    )
    assert [(s.id, list(s.tags)) for s in card.skills] == [
        ("desk", ["agent", "tenant:readers"]),
        ("ops.board", ["agent", "ops", "tenant:internal"]),
        ("echo", ["agent"]),
    ]


async def test_a_message_runs_the_agent_and_its_reply_is_the_artifact(client):
    task = (await send(client, message("hello")))["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_COMPLETED"
    assert task["artifacts"][0]["parts"] == [{"text": "echo: hello"}]


async def test_a_context_is_a_thread_that_later_messages_continue(client):
    first = (await send(client, message("one")))["result"]["task"]
    second = (await send(client, message("two", first["contextId"])))["result"]["task"]
    assert second["contextId"] == first["contextId"]
    thread = (await client.get(f"/threads/{first['contextId']}")).json()
    assert [m["content"] for m in thread["messages"]] == [
        "one",
        "echo: one",
        "two",
        "echo: two",
    ]
    assert thread["metadata"] == {
        "a2a": True,
        "tenant_id": "public",
        "user_id": "anonymous",
        "agent_id": "echo",
    }


async def test_an_unknown_agent_fails_the_task(client):
    answer = await send(client, message("x", agent_id="nobody"))
    assert (
        answer.get("error")
        or answer["result"]["task"]["status"]["state"] == "TASK_STATE_FAILED"
    )


async def test_a_message_can_say_what_started_its_run(client, registry):
    tagged = message("work the card", run_metadata={"board": "dispatch", "card": 7, "nested": {"no": 1},
                                                    "a2a_task_id": "forged", "long": "x" * 300})
    task = (await send(client, tagged))["result"]["task"]
    [run] = [r for r in registry.runs.records.values() if r.metadata.get("a2a_task_id") == task["id"]]
    assert run.metadata == {"board": "dispatch", "card": 7, "a2a_task_id": task["id"]}
    plain = (await send(client, message("hello")))["result"]["task"]
    assert [r.metadata for r in registry.runs.records.values()
            if r.metadata.get("a2a_task_id") == plain["id"]] == [{"a2a_task_id": plain["id"]}]
