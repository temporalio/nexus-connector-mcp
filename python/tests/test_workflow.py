"""Tests for temporalio.nexusmcp.workflow.NexusMCPClient."""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from mcp import types
from mcp.shared.exceptions import MCPError

import temporalio.workflow
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.nexusmcp.workflow import NexusMCPClient, NexusOperationConfig

# The _meta entry that the outbound proxy adds to an upstream tool result.
_MCP_FORMAT = {"io.temporal/resultFormat": "mcp"}

_TOOLS = {
    "tools": [
        {"name": "lookup", "inputSchema": {"type": "object"}},
        {"name": "slow", "inputSchema": {"type": "object"}},
    ]
}


class _FakeNexus:
    """Records operations and returns a result for each operation name.

    ``list_tools`` with a cursor returns the result for the cursor.
    """

    def __init__(self, results: dict[str, Any]) -> None:
        self.results = results
        self.calls: list[tuple[str, Any]] = []

    async def execute(self, operation: str, argument: Any, _config: Any) -> Any:
        self.calls.append((operation, argument))
        if operation == "list_tools" and argument is not None:
            operation = argument["cursor"]
        result = self.results[operation]
        if isinstance(result, BaseException):
            raise result
        return result


def _client(
    monkeypatch: pytest.MonkeyPatch, results: dict[str, Any]
) -> tuple[NexusMCPClient, _FakeNexus]:
    fake = _FakeNexus({"list_tools": _TOOLS, **results})
    client = NexusMCPClient(service="weather", endpoint="weather-endpoint")
    monkeypatch.setattr(client, "_execute", fake.execute)
    return client, fake


def test_requires_service_and_endpoint() -> None:
    for service, endpoint in [("", "endpoint"), ("service", " ")]:
        with pytest.raises(ValueError, match="required"):
            NexusMCPClient(service=service, endpoint=endpoint)


async def test_list_tools_returns_tool_definitions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, fake = _client(monkeypatch, {})
    tools = await client.list_tools()
    assert [tool.name for tool in tools] == ["lookup", "slow"]
    assert fake.calls == [("list_tools", None)]


@pytest.mark.parametrize(
    ("tools", "message"),
    [
        ({"tools": [{"name": "a", "inputSchema": {}}] * 2}, "more than once"),
        ({"tools": [{"name": "", "inputSchema": {}}]}, "without a name"),
        ({"tools": [{"name": " ", "inputSchema": {}}]}, "without a name"),
        ({"tools": [{"name": "list_tools", "inputSchema": {}}]}, "reserved tool name"),
        ({"tools": [{"name": 5}]}, "invalid tool list"),
        ([], "invalid tool list"),
    ],
)
async def test_list_tools_rejects_bad_lists(
    monkeypatch: pytest.MonkeyPatch, tools: Any, message: str
) -> None:
    client, fake = _client(monkeypatch, {})
    fake.results["list_tools"] = tools
    # A non-retryable ApplicationError fails the Workflow. Any other exception
    # would fail the Workflow task again on each retry.
    with pytest.raises(ApplicationError, match=message) as info:
        await client.list_tools()
    assert info.value.non_retryable


def _page(name: str, next_cursor: str | None = None) -> dict[str, Any]:
    page: dict[str, Any] = {"tools": [{"name": name, "inputSchema": {}}]}
    return page if next_cursor is None else {**page, "nextCursor": next_cursor}


async def test_list_tools_reads_all_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    # An empty string is a valid cursor.
    results = {"list_tools": _page("b", "p2"), "p2": _page("a", ""), "": _page("c")}
    client, fake = _client(monkeypatch, {**results, "c": "ok"})
    assert [tool.name for tool in await client.list_tools()] == ["b", "a", "c"]
    await client.call_tool("c")
    assert fake.calls == [
        ("list_tools", None),
        ("list_tools", {"cursor": "p2"}),
        ("list_tools", {"cursor": ""}),
        ("c", {}),
    ]


@pytest.mark.parametrize(
    ("second", "message"),
    [
        (_page("b", "p2"), "cursor 'p2' more than once"),
        (_page("a"), "more than once"),
    ],
)
async def test_list_tools_rejects_bad_pages(
    monkeypatch: pytest.MonkeyPatch, second: Any, message: str
) -> None:
    client, _ = _client(monkeypatch, {"list_tools": _page("a", "p2"), "p2": second})
    with pytest.raises(ApplicationError, match=message) as info:
        await client.list_tools()
    assert info.value.non_retryable


async def test_invalid_mcp_result_becomes_tool_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = _client(monkeypatch, {"lookup": {"content": 5, "_meta": _MCP_FORMAT}})
    result = await client.call_tool("lookup")
    assert result.is_error is True
    assert isinstance(result.content[0], types.TextContent)
    assert result.content[0].text.startswith("invalid operation result:")


async def test_binary_result_becomes_tool_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The default data converter decodes a binary/plain payload to bytes.
    payload = DataConverter.default.payload_converter.to_payloads([b"hi"])
    [value] = DataConverter.default.payload_converter.from_payloads(payload)
    client, _ = _client(monkeypatch, {"lookup": value})
    result = await client.call_tool("lookup")
    assert result.is_error is True
    assert isinstance(result.content[0], types.TextContent)
    assert result.content[0].text.startswith("invalid operation result:")


async def test_call_tool_calls_the_operation_of_the_same_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, fake = _client(monkeypatch, {"lookup": {"answer": 42}})
    result = await client.call_tool("lookup", {"q": "x"})
    assert result.structured_content == {"answer": 42}
    assert result.is_error is False
    assert isinstance(result.content[0], types.TextContent)
    assert '"answer": 42' in result.content[0].text

    # Only the first call lists the tools.
    await client.call_tool("lookup")
    assert fake.calls == [
        ("list_tools", None),
        ("lookup", {"q": "x"}),
        ("lookup", {}),
    ]


async def test_list_tools_caches_the_list(monkeypatch: pytest.MonkeyPatch) -> None:
    client, fake = _client(monkeypatch, {"lookup": "ok"})
    first = await client.list_tools()
    # A change to a returned tool does not change the cache.
    first[0].name = "changed"
    assert [tool.name for tool in await client.list_tools()] == ["lookup", "slow"]
    await client.call_tool("lookup")
    assert [name for name, _ in fake.calls] == ["list_tools", "lookup"]

    client.invalidate_tools_cache()
    await client.call_tool("lookup")
    await client.list_tools()
    assert [name for name, _ in fake.calls][2:] == ["list_tools", "lookup"]


async def test_list_tools_without_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeNexus({"list_tools": _TOOLS, "lookup": "ok"})
    client = NexusMCPClient(service="s", endpoint="e", cache_tools_list=False)
    monkeypatch.setattr(client, "_execute", fake.execute)
    await client.list_tools()
    await client.list_tools()
    # call_tool checks the name against the last list.
    await client.call_tool("lookup")
    assert [name for name, _ in fake.calls] == ["list_tools", "list_tools", "lookup"]


async def test_invalidate_during_list_tools_does_not_cache_the_older_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, fake = _client(monkeypatch, {})

    async def execute(operation: str, argument: Any, config: Any) -> Any:
        client.invalidate_tools_cache()
        return await fake.execute(operation, argument, config)

    monkeypatch.setattr(client, "_execute", execute)
    assert len(await client.list_tools()) == 2
    await client.list_tools()
    assert len(fake.calls) == 2


async def test_an_older_read_does_not_replace_a_newer_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, fake = _client(monkeypatch, {"lookup": "ok"})
    gate = asyncio.Event()

    async def execute(operation: str, argument: Any, config: Any) -> Any:
        if fake.calls:
            return await fake.execute(operation, argument, config)
        fake.calls.append((operation, argument))
        await gate.wait()
        return {"tools": []}

    monkeypatch.setattr(client, "_execute", execute)
    older = asyncio.create_task(client.list_tools())
    await asyncio.sleep(0)
    assert not (await client.call_tool("lookup")).is_error
    gate.set()
    assert await older == []
    assert [tool.name for tool in await client.list_tools()] == ["lookup", "slow"]


async def test_call_tool_does_not_run_an_operation_that_is_not_listed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, fake = _client(monkeypatch, {"internal": "secret"})
    await client.list_tools()
    result = await client.call_tool("internal")
    assert result.is_error is True
    assert isinstance(result.content[0], types.TextContent)
    assert result.content[0].text == "Unknown tool 'internal'"
    # The miss refreshes the list once. The operation does not run.
    assert fake.calls == [("list_tools", None)] * 2


async def test_call_tool_finds_a_tool_that_was_added_after_the_last_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, fake = _client(monkeypatch, {"late": "ok"})
    await client.list_tools()
    fake.results["list_tools"] = {
        "tools": [{"name": "late", "inputSchema": {"type": "object"}}]
    }
    result = await client.call_tool("late")
    assert result.is_error is False
    assert [name for name, _ in fake.calls] == ["list_tools", "list_tools", "late"]


async def test_failed_list_becomes_tool_error(monkeypatch: pytest.MonkeyPatch) -> None:
    client, fake = _client(monkeypatch, {"list_tools": ApplicationError("down")})
    result = await client.call_tool("lookup")
    assert result.is_error is True
    assert isinstance(result.content[0], types.TextContent)
    assert result.content[0].text == "down"
    assert fake.calls == [("list_tools", None)]


async def test_empty_and_reserved_names_raise_invalid_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, fake = _client(monkeypatch, {})
    for name in ["", " ", "list_tools", "__temporal_op"]:
        with pytest.raises(MCPError) as info:
            await client.call_tool(name)
        assert info.value.error.code == types.INVALID_PARAMS
    assert fake.calls == []


async def test_operation_failure_becomes_tool_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handler_failure = ApplicationError("handler error")
    handler_failure.__cause__ = ApplicationError("tool failed")
    failure = RuntimeError("nexus operation failed")
    failure.__cause__ = handler_failure
    client, _ = _client(monkeypatch, {"lookup": failure})
    result = await client.call_tool("lookup")
    assert result.is_error is True
    assert isinstance(result.content[0], types.TextContent)
    assert result.content[0].text == "tool failed"


async def test_cancellation_is_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    client, _ = _client(monkeypatch, {"slow": CancelledError("cancelled")})
    with pytest.raises(CancelledError):
        await client.call_tool("slow")


@pytest.mark.parametrize(
    ("value", "text", "structured"),
    [
        ("hello", "hello", None),
        (None, "", None),
        ([1, "b"], '[1, "b"]', None),
        ({"a": 1}, '{\n  "a": 1\n}', {"a": 1}),
    ],
)
async def test_result_mapping(
    monkeypatch: pytest.MonkeyPatch,
    value: Any,
    text: str,
    structured: dict[str, Any] | None,
) -> None:
    client, _ = _client(monkeypatch, {"lookup": value})
    result = await client.call_tool("lookup")
    assert isinstance(result.content[0], types.TextContent)
    assert result.content[0].text == text
    assert result.structured_content == structured


async def test_mcp_result_keeps_content_meta_and_error_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    upstream = {
        "content": [{"type": "image", "data": "", "mimeType": "image/png"}],
        "isError": True,
        "_meta": {"trace": "id", **_MCP_FORMAT},
    }
    client, _ = _client(monkeypatch, {"lookup": upstream})
    result = await client.call_tool("lookup")
    assert isinstance(result.content[0], types.ImageContent)
    assert result.is_error is True
    # call_tool removes the result format key. Other _meta keys stay.
    assert result.meta == {"trace": "id"}


async def test_mcp_result_without_other_meta_has_no_meta(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = _client(monkeypatch, {"lookup": {"content": [], "_meta": _MCP_FORMAT}})
    result = await client.call_tool("lookup")
    assert result.meta is None
    assert result.structured_content is None


async def test_result_without_format_key_is_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    value = {"content": [], "_meta": {"trace": "id"}}
    client, _ = _client(monkeypatch, {"lookup": value})
    result = await client.call_tool("lookup")
    assert result.structured_content == value


async def test_execute_uses_workflow_nexus_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created: list[dict[str, str]] = []
    executed: list[tuple[str, Any]] = []

    class _NexusClient:
        async def execute_operation(
            self, operation: str, argument: Any, **_options: Any
        ) -> Any:
            executed.append((operation, argument))
            return _TOOLS if operation == "list_tools" else "ok"

    def create_nexus_client(*, service: str, endpoint: str) -> _NexusClient:
        created.append({"service": service, "endpoint": endpoint})
        return _NexusClient()

    monkeypatch.setattr(temporalio.workflow, "create_nexus_client", create_nexus_client)
    client = NexusMCPClient(service="weather", endpoint="weather-endpoint")
    await client.list_tools()
    await client.call_tool("lookup", {"city": "Paris"})
    # The constructor creates the Nexus client once. Each call uses it.
    assert created == [{"service": "weather", "endpoint": "weather-endpoint"}]
    assert executed == [("list_tools", None), ("lookup", {"city": "Paris"})]


class _RecordingNexusClient:
    """Stands in for the Workflow Nexus client and records the options of each call."""

    def __init__(self) -> None:
        self.options: list[dict[str, Any]] = []

    async def execute_operation(
        self, operation: str, _argument: Any, **options: Any
    ) -> Any:
        self.options.append(options)
        return _TOOLS if operation == "list_tools" else "ok"


def _recording_client(
    monkeypatch: pytest.MonkeyPatch, config: NexusOperationConfig | None = None
) -> tuple[NexusMCPClient, _RecordingNexusClient]:
    nexus = _RecordingNexusClient()
    monkeypatch.setattr(
        temporalio.workflow, "create_nexus_client", lambda **_kwargs: nexus
    )
    client = NexusMCPClient(
        service="weather", endpoint="weather-endpoint", nexus_operation_config=config
    )
    return client, nexus


async def test_default_schedule_to_close_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, nexus = _recording_client(monkeypatch)
    await client.list_tools()
    await client.call_tool("lookup")
    default = {"schedule_to_close_timeout": timedelta(minutes=1)}
    assert nexus.options == [default, default]


async def test_start_to_close_timeout_turns_off_the_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = NexusOperationConfig(start_to_close_timeout=timedelta(minutes=5))
    client, nexus = _recording_client(monkeypatch, config)
    await client.call_tool("lookup")
    # call_tool lists the tools first, with the client options.
    assert nexus.options == [{"start_to_close_timeout": timedelta(minutes=5)}] * 2


async def test_call_config_overrides_client_config_by_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = NexusOperationConfig(
        schedule_to_close_timeout=timedelta(minutes=5),
        cancellation_type=temporalio.workflow.NexusOperationCancellationType.ABANDON,
    )
    client, nexus = _recording_client(monkeypatch, config)
    await client.list_tools(nexus_operation_config={"summary": "list"})
    await client.call_tool(
        "lookup",
        nexus_operation_config={
            "schedule_to_close_timeout": timedelta(minutes=10),
            "summary": "lookup",
        },
    )
    abandon = temporalio.workflow.NexusOperationCancellationType.ABANDON
    assert nexus.options == [
        {
            "schedule_to_close_timeout": timedelta(minutes=5),
            "cancellation_type": abandon,
            "summary": "list",
        },
        {
            "schedule_to_close_timeout": timedelta(minutes=10),
            "cancellation_type": abandon,
            "summary": "lookup",
        },
    ]


@pytest.mark.parametrize("key", ["headers", "output_type", "retry_policy"])
async def test_unknown_config_keys_raise(
    monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    config: Any = {key: None}
    with pytest.raises(ValueError, match=f"unknown Nexus operation config keys: {key}"):
        NexusMCPClient(
            service="weather",
            endpoint="weather-endpoint",
            nexus_operation_config=config,
        )
    client, nexus = _recording_client(monkeypatch)
    # call_tool raises before it starts the operation, so the error does not
    # become a tool error.
    with pytest.raises(ValueError, match="unknown"):
        await client.call_tool("lookup", nexus_operation_config=config)
    with pytest.raises(ValueError, match="unknown"):
        await client.list_tools(nexus_operation_config=config)
    assert nexus.options == []
