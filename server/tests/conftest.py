import json
from pathlib import Path

import httpx
import pytest
from jsonschema import Draft202012Validator
from referencing import Registry as SchemaRegistry
from referencing import Resource
from referencing.jsonschema import DRAFT202012

from ap_server.echo import echo_graph
from ap_server.main import create_app
from ap_server.registry import AgentSpec, Registry

# The spec is upstream's, at the repository's root: a sync of upstream that changes it is checked here.
SPEC = json.loads((Path(__file__).parents[2] / "openapi.json").read_text())
SCHEMAS = SchemaRegistry().with_resource(
    "urn:agent-protocol",
    Resource.from_contents(SPEC, default_specification=DRAFT202012),
)


def response_schema(method, path, status):
    """The spec's JSON schema for an operation's response, with its $refs resolved against the spec."""
    content = SPEC["paths"][path][method.lower()]["responses"][str(status)].get(
        "content", {}
    )
    schema = content.get("application/json", {}).get("schema")
    return (
        None
        if schema is None
        else json.loads(json.dumps(schema).replace('"#/', '"urn:agent-protocol#/'))
    )


def conforms(response, method, path):
    """Assert that `response` is what the spec says `method path` answers with its status."""
    schema = response_schema(method, path, response.status_code)
    if schema is not None:
        Draft202012Validator(schema, registry=SCHEMAS).validate(response.json())
    return response


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def registry():
    return Registry(
        [AgentSpec("echo", echo_graph(), description="Answers with what it was told.")]
    )


@pytest.fixture
def app(registry):
    return create_app(registry, public_url="http://test")


@pytest.fixture
async def client(app):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c
