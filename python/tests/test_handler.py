"""Tests for the authoring APIs of temporalio.nexusmcp.

Most tests check the JSON schemas that the tool decorators generate from the
operation types. The e2e tests run each kind of operation backing, such as
Workflows, Activities, and Updates.
"""

import asyncio
import enum
import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, NotRequired, cast

# The mcp package depends on jsonschema, which has no type stubs.
import jsonschema  # type: ignore[import-untyped]
import nexusrpc
import nexusrpc.handler
import pydantic
import pytest
from mcp.types import ToolAnnotations

# Pydantic needs the typing_extensions TypedDict on Python < 3.12.
from typing_extensions import TypedDict

from temporalio import nexus, nexusmcp, workflow
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.converter import DataConverter


@dataclass
class LookupInput:
    topic: str


@dataclass
class LookupOutput:
    number: int


@workflow.defn
class LookupWorkflow:
    @workflow.run
    async def run(self, input: LookupInput) -> LookupOutput:
        return LookupOutput(number=7)


@nexusrpc.service(name="lucky")
@nexusmcp.service
class LuckyService:
    """A service with a sync, a Workflow, and an unmarked operation."""

    lookup: nexusrpc.Operation[LookupInput, LookupOutput]
    ping: nexusrpc.Operation[None, str]
    hidden: nexusrpc.Operation[LookupInput, str]
    # The operation name differs from the attribute name.
    run_workflow: nexusrpc.Operation[LookupInput, LookupOutput] = nexusrpc.Operation(
        name="run-workflow"
    )


@nexusrpc.handler.service_handler(service=LuckyService)
@nexusmcp.service_handler
class LuckyHandler:
    """Handler for LuckyService."""

    @nexusmcp.tool(
        title="Look up a number",
        description="Look up a number now.",
        annotations=ToolAnnotations(read_only_hint=True),
        meta={"example.com/owner": "team"},
    )
    @nexusrpc.handler.sync_operation
    async def lookup(
        self, ctx: nexusrpc.handler.StartOperationContext, input: LookupInput
    ) -> LookupOutput:
        """This docstring is not used, because description is set."""
        return LookupOutput(number=7)

    @nexusmcp.tool()
    @nexusrpc.handler.sync_operation
    async def ping(
        self, ctx: nexusrpc.handler.StartOperationContext, input: None
    ) -> str:
        return "pong"

    @nexusrpc.handler.sync_operation
    async def hidden(
        self, ctx: nexusrpc.handler.StartOperationContext, input: LookupInput
    ) -> str:
        return input.topic

    @nexusmcp.tool()
    @nexus.workflow_run_operation(name="run-workflow")
    async def run_workflow(
        self, ctx: nexus.WorkflowRunOperationContext, input: LookupInput
    ) -> nexus.WorkflowHandle[LookupOutput]:
        """Run a Workflow."""
        return await ctx.start_workflow(LookupWorkflow.run, input, id=ctx.request_id)


async def _list_tools() -> dict[str, Any]:
    """Run the list_tools operation of LuckyHandler and return its result.

    It calls the operation method directly, so the tests need no Worker and no
    Temporal server.
    """
    # service_handler adds list_tools at run time, so the type checker does not
    # know the attribute. getattr avoids the type error. list_tools does not
    # read the context.
    list_tools = getattr(LuckyHandler(), "list_tools")  # noqa: B009
    manifest: dict[str, Any] = await list_tools(None, None)
    return manifest


def _tools_by_name(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {tool["name"]: tool for tool in manifest["tools"]}


def _tool_for(input_type: Any, output_type: Any) -> dict[str, Any]:
    """Return the tool definition of one operation with the given types.

    It builds a service and a handler with the public decorators, as an author
    does, and runs list_tools.
    """

    async def op(self: Any, ctx: Any, input: Any) -> Any:
        raise NotImplementedError

    op.__annotations__ = {
        "ctx": nexusrpc.handler.StartOperationContext,
        "input": input_type,
        "return": output_type,
    }
    service: type[Any] = type(
        "MatrixService",
        (),
        {"__annotations__": {"op": nexusrpc.Operation[input_type, output_type]}},
    )
    service = nexusrpc.service(name="matrix")(nexusmcp.service(service))
    handler: type[Any] = type(
        "MatrixHandler",
        (),
        {"op": nexusmcp.tool()(nexusrpc.handler.sync_operation(op))},
    )
    handler = nexusrpc.handler.service_handler(service=service)(
        nexusmcp.service_handler(handler)
    )
    list_tools = getattr(handler(), "list_tools")  # noqa: B009
    manifest: dict[str, Any] = asyncio.run(list_tools(None, None))
    [tool] = manifest["tools"]
    return tool


# Types for the schema matrix.


@dataclass
class Item:
    name: str


@dataclass
class Primitives:
    text: str
    count: int
    ratio: float
    flag: bool


class Model(pydantic.BaseModel):
    text: str
    count: int


class Typed(TypedDict):
    text: str
    count: NotRequired[int]


@dataclass
class Defaults:
    required: int
    with_default: str = "d"
    optional: int | None = None


@dataclass
class Containers:
    tags: list[str]
    items: list[Item]
    counts: dict[str, int]


@dataclass
class Nested:
    item: Item


@dataclass
class Pair:
    first: Item
    second: Item


@dataclass
class TreeNode:
    value: int
    children: list["TreeNode"] = field(default_factory=list)


class Color(enum.Enum):
    RED = "red"
    BLUE = "blue"


@dataclass
class Choices:
    size: Literal["s", "m"]
    color: Color


@dataclass
class UnionField:
    value: int | str


@dataclass
class Cat:
    kind: Literal["cat"]
    meows: bool


@dataclass
class Dog:
    kind: Literal["dog"]
    barks: bool


class Pet(pydantic.BaseModel):
    pet: Annotated[Cat | Dog, pydantic.Field(discriminator="kind")]


@dataclass
class Formats:
    when: datetime
    id: uuid.UUID


class Aliased(pydantic.BaseModel):
    text: str = pydantic.Field(alias="Text")


class Described(pydantic.BaseModel):
    text: str = pydantic.Field(description="The text to look up.")


class SerializedAlias(pydantic.BaseModel):
    count: int = pydantic.Field(serialization_alias="Count")

    # mypy does not support decorators above @property. Pydantic documents this
    # ignore for computed fields.
    @pydantic.computed_field  # type: ignore[prop-decorator]
    @property
    def doubled(self) -> int:
        return self.count * 2


_DEFAULT = DataConverter.default
_PYDANTIC = pydantic_data_converter

# Each case: the object type, the expected properties (a subset of each
# property schema), the expected required names, a sample value, and the
# converters that can encode the sample. The default converter does not
# support pydantic models or enums.
_OBJECT_CASES: list[Any] = [
    pytest.param(
        Primitives,
        {
            "text": {"type": "string"},
            "count": {"type": "integer"},
            "ratio": {"type": "number"},
            "flag": {"type": "boolean"},
        },
        ["count", "flag", "ratio", "text"],
        Primitives("a", 1, 0.5, True),
        [_DEFAULT, _PYDANTIC],
        id="dataclass-primitives",
    ),
    pytest.param(
        Model,
        {"text": {"type": "string"}, "count": {"type": "integer"}},
        ["count", "text"],
        Model(text="a", count=1),
        [_PYDANTIC],
        id="pydantic-model",
    ),
    pytest.param(
        Typed,
        {"text": {"type": "string"}, "count": {"type": "integer"}},
        ["text"],
        Typed(text="a"),
        [_DEFAULT, _PYDANTIC],
        id="typeddict",
    ),
    pytest.param(
        Defaults,
        {
            "required": {"type": "integer"},
            "with_default": {"type": "string", "default": "d"},
            "optional": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
        },
        ["required"],
        Defaults(1),
        [_DEFAULT, _PYDANTIC],
        id="defaults-and-optional",
    ),
    pytest.param(
        Containers,
        {
            "tags": {"type": "array", "items": {"type": "string"}},
            "items": {"type": "array", "items": {"$ref": "#/$defs/Item"}},
            "counts": {"type": "object", "additionalProperties": {"type": "integer"}},
        },
        ["counts", "items", "tags"],
        Containers(["a"], [Item("b")], {"c": 1}),
        [_DEFAULT, _PYDANTIC],
        id="containers",
    ),
    pytest.param(
        Nested,
        {"item": {"$ref": "#/$defs/Item"}},
        ["item"],
        Nested(Item("a")),
        [_DEFAULT, _PYDANTIC],
        id="nested-object",
    ),
    pytest.param(
        Pair,
        {"first": {"$ref": "#/$defs/Item"}, "second": {"$ref": "#/$defs/Item"}},
        ["first", "second"],
        Pair(Item("a"), Item("b")),
        [_DEFAULT, _PYDANTIC],
        id="shared-definition",
    ),
    pytest.param(
        TreeNode,
        {
            "value": {"type": "integer"},
            "children": {"type": "array", "items": {"$ref": "#/$defs/TreeNode"}},
        },
        ["value"],
        TreeNode(1, [TreeNode(2)]),
        [_DEFAULT, _PYDANTIC],
        id="recursive",
    ),
    pytest.param(
        Choices,
        {
            "size": {"enum": ["s", "m"], "type": "string"},
            "color": {"$ref": "#/$defs/Color"},
        },
        ["color", "size"],
        Choices("s", Color.RED),
        [_PYDANTIC],
        id="literal-and-enum",
    ),
    pytest.param(
        UnionField,
        {"value": {"anyOf": [{"type": "integer"}, {"type": "string"}]}},
        ["value"],
        UnionField("a"),
        [_DEFAULT, _PYDANTIC],
        id="union-field",
    ),
    pytest.param(
        Pet,
        {
            "pet": {
                "oneOf": [{"$ref": "#/$defs/Cat"}, {"$ref": "#/$defs/Dog"}],
                "discriminator": {
                    "propertyName": "kind",
                    "mapping": {"cat": "#/$defs/Cat", "dog": "#/$defs/Dog"},
                },
            }
        },
        ["pet"],
        Pet(pet=Dog("dog", True)),
        [_PYDANTIC],
        id="discriminated-union",
    ),
    pytest.param(
        Formats,
        {
            "when": {"type": "string", "format": "date-time"},
            "id": {"type": "string", "format": "uuid"},
        },
        ["id", "when"],
        Formats(datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), uuid.UUID(int=1)),
        [_DEFAULT, _PYDANTIC],
        id="formats",
    ),
    pytest.param(
        Aliased,
        {"Text": {"type": "string"}},
        ["Text"],
        Aliased(Text="a"),
        [_PYDANTIC],
        id="pydantic-alias",
    ),
    pytest.param(
        Described,
        {"text": {"type": "string", "description": "The text to look up."}},
        ["text"],
        Described(text="a"),
        [_PYDANTIC],
        id="field-description",
    ),
]


def _subset(actual: Any, expected: Any) -> bool:
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(
            key in actual and _subset(actual[key], value)
            for key, value in cast(dict[str, Any], expected).items()
        )
    return bool(actual == expected)


def _check_schema(
    schema: dict[str, Any], properties: dict[str, Any], required: list[str]
) -> None:
    assert schema["type"] == "object"
    assert "$ref" not in schema
    assert sorted(schema.get("required", [])) == required
    assert set(schema["properties"]) == set(properties)
    for name, expected in properties.items():
        assert _subset(schema["properties"][name], expected), name
    jsonschema.Draft202012Validator.check_schema(schema)


def _encode(converter: DataConverter, value: Any) -> Any:
    payload = converter.payload_converter.to_payloads([value])[0]
    return json.loads(payload.data)


def _decode(converter: DataConverter, data: Any, type_: Any) -> Any:
    payload = converter.payload_converter.to_payloads([data])[0]
    return converter.payload_converter.from_payloads([payload], [type_])[0]


@pytest.mark.parametrize(
    ("type_", "properties", "required", "sample", "converters"), _OBJECT_CASES
)
def test_object_type_schemas(
    type_: Any,
    properties: dict[str, Any],
    required: list[str],
    sample: Any,
    converters: list[DataConverter],
) -> None:
    """An object type gets the same schema as input and as output.

    A value that the data converter encodes must match the schema, and must
    decode back to the same value.
    """
    tool = _tool_for(type_, type_)
    for schema in (tool["inputSchema"], tool["outputSchema"]):
        _check_schema(schema, properties, required)
        for converter in converters:
            data = _encode(converter, sample)
            jsonschema.validate(data, schema)
            assert _decode(converter, data, type_) == sample


def test_schemas_follow_the_direction_of_the_data() -> None:
    """The input schema describes what pydantic reads.

    The output schema describes what pydantic writes: the serialization alias
    and the computed field.
    """
    tool = _tool_for(SerializedAlias, SerializedAlias)
    _check_schema(tool["inputSchema"], {"count": {"type": "integer"}}, ["count"])
    _check_schema(
        tool["outputSchema"],
        {"Count": {"type": "integer"}, "doubled": {"type": "integer"}},
        ["Count", "doubled"],
    )
    data = _encode(_PYDANTIC, SerializedAlias(count=1))
    assert data == {"Count": 1, "doubled": 2}
    jsonschema.validate(data, tool["outputSchema"])


def test_tool_without_input_has_empty_object_schema() -> None:
    tool = _tool_for(None, LookupOutput)
    assert tool["inputSchema"] == {"type": "object", "properties": {}}


@pytest.mark.parametrize(
    "input_type",
    [str, int, list[Item], Item | LookupInput, Item | None],
    ids=["str", "int", "list", "union", "optional"],
)
def test_non_object_input_types_are_rejected(input_type: Any) -> None:
    with pytest.raises(ValueError, match="object input type"):
        _tool_for(input_type, LookupOutput)


@pytest.mark.parametrize(
    "output_type",
    [str, int, list[Item], Item | None, Item | LookupOutput],
    ids=["str", "int", "list", "optional", "union"],
)
def test_non_object_output_types_have_no_schema(output_type: Any) -> None:
    # These outputs become text content.
    assert "outputSchema" not in _tool_for(LookupInput, output_type)


class _PayloadSerializer:
    """Decode the input like the Temporal Worker does, with a payload converter."""

    def __init__(self, converter: DataConverter, value: Any) -> None:
        self._converter = converter.payload_converter
        self._payload = self._converter.to_payloads([value])[0]

    async def serialize(self, value: Any) -> nexusrpc.Content:
        raise NotImplementedError

    async def deserialize(
        self, content: nexusrpc.Content, as_type: type[Any] | None = None
    ) -> Any:
        hints = None if as_type is None else [as_type]
        return self._converter.from_payloads([self._payload], hints)[0]


@pytest.mark.parametrize("converter", [DataConverter.default, pydantic_data_converter])
@pytest.mark.parametrize("arguments", [{}, None])
async def test_tool_without_input_accepts_empty_arguments(
    converter: DataConverter, arguments: dict[str, Any] | None
) -> None:
    # MCP callers send {} as the arguments of a tool without input.
    handler = nexusrpc.handler.Handler([LuckyHandler()])
    # ping does not read the task cancellation.
    ctx = nexusrpc.handler.StartOperationContext(
        service="lucky",
        operation="ping",
        headers={},
        request_id="r",
        task_cancellation=cast(Any, None),
    )
    input = nexusrpc.LazyValue(
        serializer=_PayloadSerializer(converter, arguments), headers={}
    )
    result = await handler.start_operation(ctx, input)
    assert result == nexusrpc.handler.StartOperationResultSync("pong")


def test_service_adds_list_tools_operation() -> None:
    definition = nexusrpc.get_service_definition(LuckyService)
    assert definition is not None
    list_tools = definition.operation_definitions["list_tools"]
    assert list_tools.input_type is type(None)


async def test_list_tools_lists_only_marked_operations() -> None:
    tools = _tools_by_name(await _list_tools())
    assert sorted(tools) == ["lookup", "ping", "run-workflow"]


async def test_tool_definition_fields() -> None:
    tools = _tools_by_name(await _list_tools())

    lookup = tools["lookup"]
    assert lookup["title"] == "Look up a number"
    assert lookup["description"] == "Look up a number now."
    assert lookup["annotations"] == {"readOnlyHint": True}
    assert lookup["_meta"] == {"example.com/owner": "team"}

    # Without a description, the tool uses the docstring.
    assert tools["run-workflow"]["description"] == "Run a Workflow."
    assert "description" not in tools["ping"]


def test_tool_keeps_the_temporal_operation_handler() -> None:
    # The service keeps the Temporal SDK handler, so the start and cancel stay
    # with the SDK.
    handler = nexusrpc.handler.Handler([LuckyHandler()])
    op = handler.service_handlers["lucky"].operation_handlers["run-workflow"]
    assert "WorkflowRunOperationHandler" in [c.__name__ for c in type(op).__mro__]


def test_service_must_be_below_nexusrpc_service() -> None:
    @nexusrpc.service(name="defined")
    class Defined:
        op: nexusrpc.Operation[LookupInput, str]

    with pytest.raises(TypeError, match="below @nexusrpc.service"):
        nexusmcp.service(Defined)


def test_service_rejects_reserved_operation_names() -> None:
    for name in ["list_tools", "get_input_requests", "provide_input"]:

        class Named:
            op = nexusrpc.Operation[None, str](name=name)

        annotated = type("Annotated", (), {"__annotations__": {name: Any}})
        for cls in (Named, annotated):
            with pytest.raises(TypeError, match=f"must not declare {name}"):
                nexusmcp.service(cls)


def test_tool_must_be_above_operation_decorator() -> None:
    async def plain(self: object, ctx: object, input: LookupInput) -> str:
        return ""

    with pytest.raises(TypeError, match="above a Nexus operation decorator"):
        nexusmcp.tool()(plain)


def test_tool_rejects_meta_that_is_not_json() -> None:
    with pytest.raises(TypeError, match="JSON-encodable"):
        nexusmcp.tool(meta={"value": object()})


def test_output_type_without_schema_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Opaque:
        pass

    class OpaqueOutput:
        @nexusmcp.tool()
        @nexusrpc.handler.sync_operation
        async def opaque(
            self, ctx: nexusrpc.handler.StartOperationContext, input: LookupInput
        ) -> Opaque:
            return Opaque()

    nexusmcp.service_handler(OpaqueOutput)
    assert "Tool 'opaque' has no output schema" in caplog.text


def test_service_handler_rejects_reserved_tool_names() -> None:
    for name in ["__temporal_op", "list_tools", "get_input_requests", "provide_input"]:

        class Reserved:
            @nexusmcp.tool()
            @nexusrpc.handler.sync_operation(name=name)
            async def op(
                self, ctx: nexusrpc.handler.StartOperationContext, input: LookupInput
            ) -> str:
                return ""

        with pytest.raises(ValueError, match="not reserved"):
            nexusmcp.service_handler(Reserved)


def test_service_handler_rejects_reserved_operation_names() -> None:
    for name in ["list_tools", "get_input_requests", "provide_input"]:

        class Reserved:
            @nexusrpc.handler.sync_operation(name=name)
            async def op(
                self, ctx: nexusrpc.handler.StartOperationContext, input: LookupInput
            ) -> str:
                return ""

        with pytest.raises(ValueError, match="is reserved"):
            nexusmcp.service_handler(Reserved)


def test_service_handler_warns_on_tool_name_outside_mcp_rules(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Spaced:
        @nexusmcp.tool()
        @nexusrpc.handler.sync_operation(name="bad name")
        async def op(
            self, ctx: nexusrpc.handler.StartOperationContext, input: LookupInput
        ) -> str:
            return ""

    nexusmcp.service_handler(Spaced)
    assert 'Tool name validation warning for "bad name"' in caplog.text


def test_service_handler_must_be_below_nexusrpc_service_handler() -> None:
    with pytest.raises(TypeError, match="below @nexusrpc.handler.service_handler"):
        nexusmcp.service_handler(LuckyHandler)


def test_service_handler_accepts_expose_marked() -> None:
    class Empty:
        pass

    decorated = nexusmcp.service_handler(expose="marked")(Empty)
    assert hasattr(decorated, "list_tools")
