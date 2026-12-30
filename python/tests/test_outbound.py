"""Tests for temporalio.nexusmcp.outbound."""

import asyncio
import dataclasses
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import httpx2
import nexusrpc
import pytest
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server.mcpserver import MCPServer
from mcp.shared.exceptions import MCPError
from mcp.types import (
    CONNECTION_CLOSED,
    INTERNAL_ERROR,
    INVALID_PARAMS,
    CallToolResult,
    ImageContent,
    ListToolsResult,
    TextContent,
    Tool,
    ToolAnnotations,
)
from nexusrpc.handler._core import ServiceHandler  # pyright: ignore[reportPrivateUsage]

from temporalio.common import (
    ActivityIDConflictPolicy,
    ActivityIDReusePolicy,
    Priority,
    RawValue,
    RetryPolicy,
)
from temporalio.converter import DataConverter
from temporalio.exceptions import ActivityAlreadyStartedError, ApplicationError
from temporalio.nexus import TemporalOperationResult
from temporalio.nexusmcp.outbound import (  # pyright: ignore[reportPrivateUsage]
    FailureClassification,
    MCPProxyPlugin,
    Options,
    Upstream,
    _mcp_client,
    _nexus_handler,
    _tool_cache,
)
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import ActivityEnvironment


class FakeUpstream:
    """An MCP client double. tools/list returns two pages."""

    def __init__(self) -> None:
        self.tools = [
            Tool(
                name="a",
                input_schema={"type": "object"},
                output_schema={
                    "type": "object",
                    "properties": {"message": {"type": "string"}},
                },
                annotations=ToolAnnotations(destructive_hint=True),
                _meta={"source": "upstream"},
            ),
            Tool(name="b", input_schema={"type": "object"}),
        ]
        self.result = CallToolResult(content=[TextContent(type="text", text="ok")])
        self.error: BaseException | None = None
        self.calls: list[tuple[str, dict[str, Any] | None]] = []
        self.repeat_cursor = False
        self.second_cursor = "page-2"
        self.entered = 0
        # Holds tools/list until it is set.
        self.gate: asyncio.Event | None = None

    async def list_tools(
        self, *, cursor: str | None = None, cache_mode: str = "use"
    ) -> ListToolsResult:
        assert cache_mode == "bypass"
        if self.gate:
            await self.gate.wait()
        if self.error:
            raise self.error
        if self.repeat_cursor:
            return ListToolsResult(tools=[], next_cursor="page-2")
        if cursor is None:
            return ListToolsResult(tools=self.tools[:1], next_cursor=self.second_cursor)
        return ListToolsResult(tools=self.tools[1:])

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult:
        self.calls.append((name, arguments))
        if self.error:
            raise self.error
        return self.result


class _Session(AbstractAsyncContextManager[Client]):
    """Enters the fake upstream as an MCP client."""

    def __init__(self, fake: FakeUpstream) -> None:
        self.fake = fake

    async def __aenter__(self) -> Client:
        self.fake.entered += 1
        return cast(Client, cast(object, self.fake))

    async def __aexit__(self, *exc_info: object) -> None:
        return None


def factory(fake: FakeUpstream) -> Callable[[], AbstractAsyncContextManager[Client]]:
    return lambda: _Session(fake)


def setup_proxy(
    **options: Any,
) -> tuple[FakeUpstream, Upstream, MCPProxyPlugin]:
    fake = FakeUpstream()
    upstream = Upstream(service="weather", client_factory=factory(fake), **options)
    return fake, upstream, MCPProxyPlugin(options=Options(upstreams=[upstream]))


def tool_cache(plugin: MCPProxyPlugin) -> Any:
    return plugin._caches["weather"]  # pyright: ignore[reportPrivateUsage]


def operation_handler(plugin: MCPProxyPlugin, name: str) -> Any:
    handlers = cast(list[object], plugin.nexus_service_handlers)
    return ServiceHandler.from_user_instance(handlers[0]).get_operation_handler(name)


def context(operation: str = "a") -> nexusrpc.handler.StartOperationContext:
    return nexusrpc.handler.StartOperationContext(
        service="weather",
        operation=operation,
        request_id="r1",
        headers={},
        task_cancellation=MagicMock(),
    )


def info(operation: str = "a") -> SimpleNamespace:
    """Return a temporalio.nexus.Info double for a start of the operation."""
    return SimpleNamespace(
        endpoint="weather-endpoint",
        service="weather",
        operation=operation,
        request_id="r1",
    )


async def start_tool(
    plugin: MCPProxyPlugin, client: Any, value: object, name: str = "a"
) -> Any:
    """Start the operation for the tool name, as a Nexus Worker does.

    The SDK handler reads the operation name from temporalio.nexus.info(). The
    stub of info() returns the name.
    """
    with patch.object(_nexus_handler, "nexus_info", lambda: info(name)):
        return await operation_handler(plugin, name).start_operation(
            client, Input(value)
        )


async def list_tools(plugin: MCPProxyPlugin) -> list[dict[str, Any]]:
    """Run the list_tools operation of the plugin service and return the tools.

    It calls the operation handler directly, so the tests need no Worker and no
    Temporal server.
    """
    handler = operation_handler(plugin, "list_tools")
    result = await handler.start(context("list_tools"), None)
    # The result has only the tools. MCP SDKs reject an empty cacheScope.
    assert list(result.value) == ["tools"]
    return result.value["tools"]


class Input:
    """A LazyValue double. The dynamic handler consumes it as a RawValue."""

    def __init__(self, value: object) -> None:
        self.value = value

    async def consume(self, as_type: type | None = None) -> object:
        assert as_type is RawValue
        return RawValue(DataConverter.default.payload_converter.to_payload(self.value))


def nexus_client() -> tuple[Any, Any]:
    """Return a TemporalNexusClient double and its Activity handle."""
    # By default, no Activity has the ID of the call.
    handle = SimpleNamespace(
        result=AsyncMock(return_value="earlier result"),
        describe=AsyncMock(
            side_effect=RPCError("not found", RPCStatusCode.NOT_FOUND, b"")
        ),
    )
    client = SimpleNamespace(
        client=SimpleNamespace(
            get_activity_handle=MagicMock(return_value=handle),
            data_converter=DataConverter.default,
        ),
        start_activity=AsyncMock(
            return_value=TemporalOperationResult[Any].async_token("token")
        ),
    )
    return client, handle


@pytest.fixture(autouse=True)
def nexus_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "temporalio.nexusmcp.outbound._nexus_handler.nexus_info",
        info,
    )


def activity_env(**info: Any) -> ActivityEnvironment:
    env = ActivityEnvironment()
    now = datetime.now(UTC)
    env.info = dataclasses.replace(
        env.info, started_time=now, scheduled_time=now, **info
    )
    return env


def call_fn(plugin: MCPProxyPlugin) -> Callable[..., Awaitable[dict[str, Any]]]:
    activities = cast(list[Callable[..., Awaitable[dict[str, Any]]]], plugin.activities)
    return activities[0]


def call_tool_input(tool: str = "a", arguments: dict[str, Any] | None = None) -> Any:
    return _nexus_handler._CallToolInput(tool=tool, arguments=arguments or {})  # pyright: ignore[reportPrivateUsage]


# Configuration


def test_plugin_validates_options() -> None:
    fake = FakeUpstream()
    with pytest.raises(ValueError, match="at least one Upstream"):
        MCPProxyPlugin(options=Options(upstreams=[]))
    upstream = Upstream(service="weather", client_factory=factory(fake))
    with pytest.raises(ValueError, match="Duplicate Upstream service 'weather'"):
        MCPProxyPlugin(options=Options(upstreams=[upstream, upstream]))
    for service in ["", " ", "__temporal_x"]:
        with pytest.raises(ValueError, match="not reserved"):
            Upstream(service=service, client_factory=factory(fake))
    with pytest.raises(TypeError, match="callable"):
        Upstream(service="weather", client_factory=cast(Any, None))
    with pytest.raises(ValueError, match="not reserved"):
        Upstream(
            service="weather",
            client_factory=factory(fake),
            activity_options_overrides={"list_tools": {}},
        )
    with pytest.raises(ValueError, match="must not be negative"):
        Upstream(
            service="weather",
            client_factory=factory(fake),
            activity_options_overrides={
                "a": {"heartbeat_timeout": timedelta(seconds=-1)}
            },
        )

    plugin = MCPProxyPlugin(
        options=Options(
            upstreams=[
                upstream,
                Upstream(service="other", client_factory=factory(fake)),
            ]
        )
    )
    assert plugin.name() == "temporalio.nexusmcp.outbound.MCPProxyPlugin"
    assert len(cast(list[object], plugin.nexus_service_handlers)) == 2
    activities = cast(list[Any], plugin.activities)
    assert [fn.__temporal_activity_definition.name for fn in activities] == [
        "mcp-outbound.weather.call_upstream_tool",
        "mcp-outbound.other.call_upstream_tool",
    ]


@pytest.mark.parametrize(
    "key",
    [
        "id",
        "task_queue",
        "id_conflict_policy",
        "id_reuse_policy",
        "rpc_metadata",
        "rpc_timeout",
        "result_type",
    ],
)
def test_connector_owned_options_are_rejected(key: str) -> None:
    with pytest.raises(TypeError, match="the proxy sets"):
        Upstream(
            service="weather",
            client_factory=factory(FakeUpstream()),
            activity_options_overrides={"a": {key: None}},
        )


def test_overrides_are_copied() -> None:
    overrides: dict[str, dict[str, Any]] = {"a": {"summary": "first"}}
    _, upstream, _ = setup_proxy(activity_options_overrides=overrides)
    overrides["a"]["summary"] = "changed"
    assert upstream.activity_options_overrides["a"]["summary"] == "first"


def test_activity_options_defaults_and_overrides() -> None:
    _, upstream, _ = setup_proxy(
        activity_options_overrides={
            "a": {
                "start_to_close_timeout": timedelta(hours=1),
                "heartbeat_timeout": timedelta(seconds=30),
                "retry_policy": RetryPolicy(maximum_attempts=5),
                "priority": Priority(priority_key=2),
                "summary": "weather",
            }
        }
    )
    options_for = _nexus_handler._activity_options_for  # pyright: ignore[reportPrivateUsage]
    assert options_for(upstream, "b", None, "id") == {
        "start_to_close_timeout": timedelta(minutes=1),
        "retry_policy": RetryPolicy(maximum_attempts=1),
        "id": "id",
        "id_conflict_policy": ActivityIDConflictPolicy.USE_EXISTING,
        "id_reuse_policy": ActivityIDReusePolicy.REJECT_DUPLICATE,
    }
    options = options_for(upstream, "a", {"destructiveHint": True}, "id")
    assert options["start_to_close_timeout"] == timedelta(hours=1)
    assert options["heartbeat_timeout"] == timedelta(seconds=30)
    assert options["retry_policy"].maximum_attempts == 5
    assert options["priority"].priority_key == 2
    assert options["summary"] == "weather"


def test_none_override_uses_defaults() -> None:
    _, upstream, _ = setup_proxy(
        activity_options_overrides={
            "a": {
                "start_to_close_timeout": None,
                "retry_policy": None,
                "priority": None,
                "heartbeat_timeout": None,
            }
        }
    )
    assert upstream.activity_options_overrides["a"] == {}
    options = _nexus_handler._activity_options_for(  # pyright: ignore[reportPrivateUsage]
        upstream, "a", {"destructiveHint": True}, "id"
    )
    assert options["start_to_close_timeout"] == timedelta(minutes=1)
    assert options["retry_policy"].maximum_attempts == 1
    assert "priority" not in options
    assert "heartbeat_timeout" not in options


def test_zero_timeout_override_uses_default() -> None:
    _, upstream, _ = setup_proxy(
        activity_options_overrides={"a": {"start_to_close_timeout": timedelta(0)}}
    )
    options = _nexus_handler._activity_options_for(  # pyright: ignore[reportPrivateUsage]
        upstream, "a", None, "id"
    )
    assert options["start_to_close_timeout"] == timedelta(minutes=1)


@pytest.mark.parametrize(
    ("annotations", "attempts"),
    [
        (None, 1),
        ({}, 1),
        ({"destructiveHint": True}, 1),
        ({"destructiveHint": False}, 1),
        ({"readOnlyHint": True}, None),
        ({"idempotentHint": True}, None),
        ({"destructiveHint": True, "idempotentHint": True}, None),
    ],
)
def test_annotations_select_retry_policy(
    annotations: dict[str, Any] | None, attempts: int | None
) -> None:
    _, upstream, _ = setup_proxy()
    options = _nexus_handler._activity_options_for(upstream, "a", annotations, "id")  # pyright: ignore[reportPrivateUsage]
    policy = options.get("retry_policy")
    assert (policy.maximum_attempts if policy else None) == attempts


def test_activity_id() -> None:
    activity_id = _nexus_handler._activity_id  # pyright: ignore[reportPrivateUsage]
    assert activity_id("ep", "svc", "tool", "req") == "mcp-outbound-ep-svc-tool-req"
    long = activity_id("ep", "svc", "tool", "x" * 2000)
    assert len(long.encode()) <= 1000
    assert long.startswith("mcp-outbound-ep-svc-tool-x")
    assert long != activity_id("ep", "svc", "tool", "x" * 2001)
    multibyte = activity_id("ep", "svc", "tool", "é" * 600)
    assert len(multibyte.encode()) <= 1000
    multibyte.encode().decode()


# Discovery


async def test_list_tools_reads_all_pages_and_keeps_metadata() -> None:
    fake, _, plugin = setup_proxy()
    tools = await list_tools(plugin)
    assert [t["name"] for t in tools] == ["a", "b"]
    assert tools[0]["annotations"] == {"destructiveHint": True}
    assert tools[0]["_meta"] == {"source": "upstream"}
    assert tools[0]["outputSchema"]["type"] == "object"
    assert fake.entered == 1


async def test_list_tools_pages_run_one_discovery() -> None:
    fake, _, plugin = setup_proxy()
    for tool in fake.tools:
        tool.description = "x" * 300 * 1024
    handler = operation_handler(plugin, "list_tools")

    async def list_page(cursor: Any) -> dict[str, Any]:
        input = None if cursor is None else {"cursor": cursor}
        result: dict[str, Any] = (
            await handler.start(context("list_tools"), input)
        ).value
        return result

    # The cached list is empty, so the page runs a discovery.
    page = await list_page("a")
    assert [tool["name"] for tool in page["tools"]] == ["b"]
    assert "nextCursor" not in page
    assert fake.entered == 1

    page = await list_page(None)
    assert [tool["name"] for tool in page["tools"]] == ["a"]
    assert fake.entered == 2
    await list_page(page["nextCursor"])
    assert fake.entered == 2

    # An old list can differ from the list of the first page.
    tool_cache(plugin)._last_returned_at -= 2 * _tool_cache._MAX_PAGES_AGE
    await list_page(page["nextCursor"])
    assert fake.entered == 3

    for discoveries, cursor in enumerate(["missing", "", ["a"]], start=4):
        with pytest.raises(nexusrpc.HandlerError, match="invalid cursor") as err:
            await list_page(cursor)
        assert err.value.type == nexusrpc.HandlerErrorType.BAD_REQUEST
        assert fake.entered == discoveries


async def test_tool_cache_follows_changes_and_keeps_list_on_failure() -> None:
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    await c.refresh()
    fake.tools = [Tool(name="c", input_schema={"type": "object"})]
    tools = await c.list_tools()
    assert [t["name"] for t in tools] == ["c"]

    fake.error = OSError("private-token")
    tools = await c.list_tools()
    assert [t["name"] for t in tools] == ["c"]
    # The backoff skips the next discovery.
    entered = fake.entered
    await c.list_tools()
    assert fake.entered == entered
    assert (await c.find_tool("c"))["name"] == "c"
    # The backoff skips the refresh, so a tool that is not in the cache can be
    # new upstream. It is unavailable, not unknown.
    with pytest.raises(_tool_cache.ToolListUnavailableError):
        await c.find_tool("a")
    assert fake.entered == entered


@pytest.mark.parametrize(
    "tools",
    [
        [Tool(name="list_tools", input_schema={})],
        [Tool(name="__temporal_x", input_schema={})],
        [Tool(name="dup", input_schema={}), Tool(name="dup", input_schema={})],
    ],
)
async def test_tool_cache_rejects_bad_lists_and_keeps_previous(
    tools: list[Tool],
) -> None:
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    await c.refresh()
    previous = c.tools
    fake.tools = tools
    with pytest.raises(_mcp_client.InvalidToolListError):
        await c.refresh()
    assert c.tools is previous


@pytest.mark.parametrize(
    "tools",
    [
        [Tool(name="list_tools", input_schema={})],
        [Tool(name="__temporal_x", input_schema={})],
        [Tool(name="dup", input_schema={}), Tool(name="dup", input_schema={})],
    ],
)
async def test_list_tools_without_discovery_rejects_bad_lists(
    tools: list[Tool],
) -> None:
    fake, _, plugin = setup_proxy()
    fake.tools = tools
    await assert_invalid_tool_list(plugin)


async def test_list_tools_through_a_real_client_rejects_bad_lists(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The real MCP client raises an error from inside its context in an
    # exception group. The proxy must still see the invalid tool list.
    server = MCPServer("upstream")

    @server.tool(name="list_tools")
    def reserved() -> str:  # pyright: ignore[reportUnusedFunction]
        return ""

    upstream = Upstream(service="weather", client_factory=lambda: Client(server))
    plugin = MCPProxyPlugin(options=Options(upstreams=[upstream]))
    await assert_invalid_tool_list(plugin)
    assert "InvalidToolListError" in caplog.text


async def test_list_tools_follows_an_empty_cursor() -> None:
    fake, _, plugin = setup_proxy()
    fake.second_cursor = ""
    assert [tool["name"] for tool in await list_tools(plugin)] == ["a", "b"]


async def test_list_tools_without_discovery_rejects_a_repeated_cursor() -> None:
    fake, _, plugin = setup_proxy()
    fake.repeat_cursor = True
    await assert_invalid_tool_list(plugin)


async def assert_invalid_tool_list(plugin: MCPProxyPlugin) -> None:
    with pytest.raises(nexusrpc.HandlerError) as err:
        await list_tools(plugin)
    assert err.value.type == nexusrpc.HandlerErrorType.INTERNAL
    assert not err.value.retryable
    # The backoff skips the next discovery. The error stays the same.
    with pytest.raises(nexusrpc.HandlerError) as err:
        await list_tools(plugin)
    assert err.value.type == nexusrpc.HandlerErrorType.INTERNAL


async def test_list_tools_without_discovery_is_unavailable(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake, _, plugin = setup_proxy()
    fake.error = OSError("private-token")
    with pytest.raises(nexusrpc.HandlerError) as err:
        await list_tools(plugin)
    assert err.value.type == nexusrpc.HandlerErrorType.UNAVAILABLE
    assert err.value.retryable
    assert "private" not in str(err.value)
    assert err.value.__cause__ is None
    # The log has the error type and leaves out the error message.
    assert "OSError" in caplog.text
    assert "private" not in caplog.text


async def test_tool_cache_with_no_upstream_tools_is_discovered() -> None:
    fake, _, plugin = setup_proxy()
    fake.tools = []
    c = tool_cache(plugin)
    assert await c.list_tools() == []
    assert c.tools == {}
    with pytest.raises(_tool_cache.ToolNotFoundError):
        await c.find_tool("a")


async def test_tool_cache_without_discovery_is_unavailable() -> None:
    fake, _, plugin = setup_proxy()
    fake.error = OSError("offline")
    c = tool_cache(plugin)
    with pytest.raises(_tool_cache.ToolListUnavailableError):
        await c.list_tools()
    with pytest.raises(_tool_cache.ToolListUnavailableError):
        await c.find_tool("a")


async def test_tool_cache_backoff_doubles_and_resets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [1000.0]
    monkeypatch.setattr(
        "temporalio.nexusmcp.outbound._tool_cache.time.monotonic", lambda: now[0]
    )
    monkeypatch.setattr(
        "temporalio.nexusmcp.outbound._tool_cache.random.uniform",
        lambda low, high: high,
    )
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    fake.error = OSError("offline")
    for delay in [1, 2, 4, 8, 16, 32, 60, 60]:
        with pytest.raises(OSError):
            await c.refresh()
        assert c._backoff == delay
        await c.refresh()  # During the backoff: no discovery, no error.
        now[0] += delay
    fake.error = None
    await c.refresh()
    assert c._backoff == 0
    assert c.tools is not None


async def test_tool_cache_shares_one_discovery() -> None:
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    fake.gate = asyncio.Event()
    # The first caller starts the discovery and is cancelled. The discovery
    # continues for the other callers.
    first = asyncio.create_task(c.refresh())
    await asyncio.sleep(0)
    others = [asyncio.create_task(c.list_tools()) for _ in range(5)]
    late = asyncio.create_task(c.find_tool("late"))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    fake.gate.set()
    for tools in await asyncio.gather(*others):
        assert [t["name"] for t in tools] == ["a", "b"]
    # The discovery started before this call, so it cannot show that the tool is
    # unknown.
    with pytest.raises(_tool_cache.ToolListUnavailableError):
        await late
    assert fake.entered == 1
    with pytest.raises(_tool_cache.ToolNotFoundError):
        await c.find_tool("late")
    assert fake.entered == 2


async def test_tool_cache_discovery_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_tool_cache, "_DISCOVERY_TIMEOUT", 0.01)
    fake, _, plugin = setup_proxy()
    fake.gate = asyncio.Event()
    c = tool_cache(plugin)
    with pytest.raises(TimeoutError):
        await c.refresh()
    assert c._backoff == 1


async def test_find_tool_waits_for_a_slow_discovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A last list without the tool cannot answer the call.
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    await c.list_tools()
    monkeypatch.setattr(_tool_cache, "_DISCOVERY_WAIT", 0.01)
    fake.gate = asyncio.Event()
    call = asyncio.create_task(c.find_tool("removed"))
    await asyncio.sleep(0.05)
    assert not call.done()
    fake.gate.set()
    with pytest.raises(_tool_cache.ToolNotFoundError):
        await call


async def test_discovery_logs_a_failure_after_the_caller_stopped_waiting(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    fake.gate = asyncio.Event()
    fake.error = OSError("private")
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(c.list_tools(), 0.01)
    assert caplog.text == ""
    fake.gate.set()
    assert c._discovery is not None
    await asyncio.wait([c._discovery])
    assert "OSError" in caplog.text
    assert "private" not in caplog.text


async def test_list_tools_serves_the_last_list_when_discovery_is_slow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    await c.list_tools()
    monkeypatch.setattr(_tool_cache, "_DISCOVERY_WAIT", 0.01)
    fake.gate = asyncio.Event()
    fake.tools = fake.tools[:1]
    c._last_returned_at -= 2 * _tool_cache._MAX_PAGES_AGE
    assert c.recent_tools_with("a") is None
    for _ in range(2):
        assert [tool["name"] for tool in await c.list_tools()] == ["a", "b"]
        # The later pages of the listing do not wait again.
        assert c.recent_tools_with("a") is not None
    assert fake.entered == 2
    # The discovery continues, and its list replaces the last one.
    fake.gate.set()
    assert c._discovery is not None
    await c._discovery
    assert c.tools is not None
    assert list(c.tools) == ["a"]


def test_tool_cache_works_on_more_than_one_event_loop() -> None:
    fake, _, plugin = setup_proxy()
    c = tool_cache(plugin)
    fake.gate = asyncio.Event()

    async def leave_running() -> None:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(c.refresh(), 0.01)
        # Another event loop runs in another thread at the same time.
        fake.gate = None
        await asyncio.to_thread(asyncio.run, c.list_tools())

    asyncio.run(leave_running())
    assert fake.entered == 2


async def test_worker_starts_without_discovery() -> None:
    fake, _, plugin = setup_proxy()
    started = False

    async def run(_: Any) -> None:
        nonlocal started
        started = True

    await plugin.run_worker(cast(Any, None), run)
    assert started
    # The Worker starts without discovery, so it starts while an upstream is
    # down.
    assert fake.entered == 0


# Tool calls


async def test_new_start_uses_options_and_stable_identity() -> None:
    _, _, plugin = setup_proxy(
        activity_options_overrides={
            "a": {
                "priority": Priority(priority_key=2),
                "start_delay": timedelta(seconds=1),
            }
        }
    )
    await tool_cache(plugin).refresh()
    client, _ = nexus_client()
    await start_tool(plugin, client, {"x": 1})
    args, kwargs = client.start_activity.call_args
    assert args[0] is call_fn(plugin)
    assert args[1] == call_tool_input("a", {"x": 1})
    assert kwargs["id"] == "mcp-outbound-weather-endpoint-weather-a-r1"
    assert kwargs["id_conflict_policy"] == ActivityIDConflictPolicy.USE_EXISTING
    assert kwargs["id_reuse_policy"] == ActivityIDReusePolicy.REJECT_DUPLICATE
    assert kwargs["start_to_close_timeout"] == timedelta(minutes=1)
    assert kwargs["retry_policy"].maximum_attempts == 1  # destructiveHint
    assert kwargs["priority"].priority_key == 2
    assert kwargs["start_delay"] == timedelta(seconds=1)


async def test_unknown_tool_and_missing_discovery() -> None:
    fake, _, plugin = setup_proxy()
    client, _ = nexus_client()
    fake.error = OSError("offline")
    with pytest.raises(nexusrpc.HandlerError) as err:
        await start_tool(plugin, client, {})
    assert err.value.type == nexusrpc.HandlerErrorType.UNAVAILABLE

    # A tool call fills an empty cache. A tool that the upstream does not list
    # is not found.
    _, _, plugin = setup_proxy()
    with pytest.raises(nexusrpc.HandlerError) as err:
        await start_tool(plugin, client, {}, "missing")
    assert err.value.type == nexusrpc.HandlerErrorType.NOT_FOUND
    client.start_activity.assert_not_called()


async def test_removed_tool_reattaches_to_earlier_start() -> None:
    # The upstream does not list the tool, but the call has an Activity from
    # an earlier start. The retried start reattaches to it.
    _, _, plugin = setup_proxy()
    client, handle = nexus_client()
    handle.describe.side_effect = None
    result = await start_tool(plugin, client, {}, "removed")
    assert result == TemporalOperationResult[Any].async_token("token")
    assert client.start_activity.call_args.kwargs["id"].endswith("-removed-r1")

    # A failed check is retryable, because the tool can have an Activity.
    client, handle = nexus_client()
    handle.describe.side_effect = RPCError("down", RPCStatusCode.UNAVAILABLE, b"")
    with pytest.raises(nexusrpc.HandlerError) as err:
        await start_tool(plugin, client, {}, "removed")
    assert err.value.type == nexusrpc.HandlerErrorType.UNAVAILABLE
    client.start_activity.assert_not_called()


async def test_cache_hit_makes_no_upstream_call_and_miss_refreshes_once() -> None:
    fake, _, plugin = setup_proxy()
    await tool_cache(plugin).refresh()
    client, _ = nexus_client()
    await start_tool(plugin, client, {})
    assert fake.entered == 1

    # A tool that is new upstream is a cache miss, so the call refreshes once.
    fake.tools.append(Tool(name="c", input_schema={"type": "object"}))
    await start_tool(plugin, client, {}, "c")
    assert fake.entered == 2


async def test_new_tool_is_unavailable_until_discovery_recovers() -> None:
    server = MCPServer("upstream")

    @server.tool()
    def a() -> str:  # pyright: ignore[reportUnusedFunction]
        return "a"

    connection = {"offline": False}

    def client_factory() -> Client:
        if connection["offline"]:
            raise OSError("offline")
        return Client(server)

    upstream = Upstream(service="weather", client_factory=client_factory)
    plugin = MCPProxyPlugin(options=Options(upstreams=[upstream]))
    client, _ = nexus_client()
    await start_tool(plugin, client, {})

    # The upstream adds a tool while discovery fails. The first call refreshes
    # and fails. The second call is in the backoff, so it skips the refresh.
    # Neither call can tell the new tool from an unknown one.
    @server.tool()
    def b() -> str:  # pyright: ignore[reportUnusedFunction]
        return "b"

    connection["offline"] = True
    for _ in range(2):
        with pytest.raises(nexusrpc.HandlerError) as err:
            await start_tool(plugin, client, {}, "b")
        assert err.value.type == nexusrpc.HandlerErrorType.UNAVAILABLE
        assert err.value.retryable

    # Discovery recovers after the backoff. The new tool starts, and a tool
    # that the fresh list does not have is not found.
    connection["offline"] = False
    tool_cache(plugin)._next_discovery_at = 0.0  # pyright: ignore[reportPrivateUsage]
    await start_tool(plugin, client, {}, "b")
    assert client.start_activity.call_count == 2
    with pytest.raises(nexusrpc.HandlerError) as err:
        await start_tool(plugin, client, {}, "missing")
    assert err.value.type == nexusrpc.HandlerErrorType.NOT_FOUND


async def test_tool_call_fills_an_empty_cache() -> None:
    fake, _, plugin = setup_proxy()
    client, _ = nexus_client()
    await start_tool(plugin, client, {})
    assert fake.entered == 1
    client.start_activity.assert_called_once()


async def test_null_arguments_become_empty_object() -> None:
    _, _, plugin = setup_proxy()
    await tool_cache(plugin).refresh()
    client, _ = nexus_client()
    await start_tool(plugin, client, None, "b")
    assert client.start_activity.call_args.args[1] == call_tool_input("b", {})


@pytest.mark.parametrize("value", [[], [1], "text", 7, False])
async def test_non_object_arguments_are_bad_requests(value: object) -> None:
    _, _, plugin = setup_proxy()
    client, _ = nexus_client()
    with pytest.raises(nexusrpc.HandlerError) as err:
        await start_tool(plugin, client, value)
    assert err.value.type == nexusrpc.HandlerErrorType.BAD_REQUEST
    client.start_activity.assert_not_called()


@pytest.mark.parametrize("name", ["", "__temporal_internal"])
async def test_invalid_tool_names_are_not_found(name: str) -> None:
    _, _, plugin = setup_proxy()
    client, _ = nexus_client()
    with pytest.raises(nexusrpc.HandlerError) as err:
        await start_tool(plugin, client, {}, name)
    assert err.value.type == nexusrpc.HandlerErrorType.NOT_FOUND
    client.start_activity.assert_not_called()


async def test_retried_start_of_closed_activity_returns_its_result() -> None:
    _, _, plugin = setup_proxy()
    client, handle = nexus_client()
    client.start_activity.side_effect = ActivityAlreadyStartedError("closed", "call")
    result = await start_tool(plugin, client, {})
    assert result.value == "earlier result"
    handle.result.assert_awaited_once()


# Call Activity


async def test_activity_returns_marked_upstream_result() -> None:
    fake, _, plugin = setup_proxy()
    fake.result = CallToolResult(
        content=[
            TextContent(type="text", text="detail"),
            ImageContent(type="image", data="", mime_type="image/png"),
        ],
        structured_content={"x": 1},
        is_error=True,
    )
    fake.result.meta = {"trace": "id"}
    result = await activity_env().run(call_fn(plugin), call_tool_input("a", {"x": 1}))
    assert result["isError"] is True
    assert result["structuredContent"] == {"x": 1}
    assert [c["type"] for c in result["content"]] == ["text", "image"]
    # The proxy keeps the upstream _meta keys and adds the result format key.
    assert result["_meta"] == {"trace": "id", "io.temporal/resultFormat": "mcp"}
    assert fake.calls == [("a", {"x": 1})]


async def test_activity_sends_empty_content_array() -> None:
    fake, _, plugin = setup_proxy()
    fake.result = CallToolResult(content=[])
    result = await activity_env().run(call_fn(plugin), call_tool_input())
    assert result["content"] == []
    assert result["_meta"] == {"io.temporal/resultFormat": "mcp"}


@pytest.mark.parametrize(
    ("failure", "failure_type", "retryable"),
    [
        (PermissionError("private-token"), "UpstreamAuthenticationError", False),
        (FileNotFoundError("private-path"), "ProxyConfigurationError", False),
        (MCPError(CONNECTION_CLOSED, "private"), "UpstreamConnectionError", True),
        (MCPError(INVALID_PARAMS, "private"), "UpstreamProtocolError", False),
        (MCPError(INTERNAL_ERROR, "private"), "UpstreamError", False),
        (ConnectionResetError("private"), "UpstreamConnectionError", True),
        (httpx2.ConnectError("private"), "UpstreamConnectionError", True),
        (
            ExceptionGroup("group", [OSError("private")]),
            "UpstreamConnectionError",
            True,
        ),
        (RuntimeError("private"), "UpstreamError", False),
    ],
)
async def test_activity_failures_hold_only_the_type(
    failure: Exception,
    failure_type: str,
    retryable: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake, _, plugin = setup_proxy()
    fake.error = failure
    with pytest.raises(ApplicationError) as err:
        await activity_env().run(call_fn(plugin), call_tool_input())
    assert err.value.type == failure_type
    assert err.value.non_retryable is not retryable
    assert "private" not in str(err.value)
    # The log has the error type of the first leaf and leaves out the error
    # message.
    leaf = failure.exceptions[0] if isinstance(failure, ExceptionGroup) else failure
    assert type(leaf).__name__ in caplog.text
    assert "private" not in caplog.text


@pytest.mark.parametrize(
    ("status", "failure_type"),
    [
        (401, "UpstreamAuthenticationError"),
        (403, "UpstreamAuthenticationError"),
        (429, "UpstreamError"),
        (503, "UpstreamError"),
        (400, "UpstreamError"),
    ],
)
async def test_http_status_classification(status: int, failure_type: str) -> None:
    # The SSE transport raises HTTPStatusError with the status.
    request = httpx2.Request("GET", "https://upstream.example.com/mcp?token=private")
    response = httpx2.Response(status, headers={"Retry-After": "120"}, request=request)
    fake, _, plugin = setup_proxy()
    fake.error = httpx2.HTTPStatusError("private", request=request, response=response)
    with pytest.raises(ApplicationError) as err:
        await activity_env().run(call_fn(plugin), call_tool_input())
    assert err.value.type == failure_type
    assert err.value.non_retryable
    assert err.value.next_retry_delay is None
    assert "private" not in str(err.value)


@pytest.mark.parametrize("status", [401, 503])
async def test_streamable_http_error_status_is_upstream_error(status: int) -> None:
    # The real streamable HTTP client drops the status of an error response
    # without a JSON-RPC error body.
    def client_factory() -> Client:
        http = httpx2.AsyncClient(
            transport=httpx2.MockTransport(lambda _: httpx2.Response(status))
        )
        return Client(
            streamable_http_client("http://upstream.example.com/mcp", http_client=http)
        )

    upstream = Upstream(service="weather", client_factory=client_factory)
    plugin = MCPProxyPlugin(options=Options(upstreams=[upstream]))
    with pytest.raises(ApplicationError) as err:
        await activity_env().run(call_fn(plugin), call_tool_input())
    assert err.value.type == "UpstreamError"
    assert err.value.non_retryable


async def test_activity_rejects_incomplete_results() -> None:
    fake, _, plugin = setup_proxy()
    fake.result = CallToolResult.model_validate(
        {"content": [], "resultType": "input_required"}
    )
    with pytest.raises(ApplicationError) as err:
        await activity_env().run(call_fn(plugin), call_tool_input())
    assert err.value.type == "UpstreamProtocolError"
    assert err.value.non_retryable


async def test_classify_error_hook(caplog: pytest.LogCaptureFixture) -> None:
    def classify(
        err: BaseException, default: FailureClassification
    ) -> FailureClassification:
        assert default.type == "UpstreamError"
        return FailureClassification("CustomFailure", True)

    fake, _, plugin = setup_proxy(classify_error=classify)
    fake.error = RuntimeError("private")
    with pytest.raises(ApplicationError) as err:
        await activity_env().run(call_fn(plugin), call_tool_input())
    assert err.value.type == "CustomFailure"
    assert not err.value.non_retryable

    def broken(
        err: BaseException, default: FailureClassification
    ) -> FailureClassification:
        raise RuntimeError("private-hook-value")

    fake, _, plugin = setup_proxy(classify_error=broken)
    fake.error = RuntimeError("private")
    with pytest.raises(ApplicationError) as err:
        await activity_env().run(call_fn(plugin), call_tool_input())
    assert err.value.type == "ProxyConfigurationError"
    assert err.value.non_retryable
    assert "private" not in str(err.value)
    # The log has the hook error type and leaves out its message.
    assert "classify_error of service weather raised RuntimeError" in caplog.text
    assert "private-hook-value" not in caplog.text


async def test_cancellation_skips_classification() -> None:
    called: list[bool] = []

    def classify(
        err: BaseException, default: FailureClassification
    ) -> FailureClassification:
        called.append(True)
        return default

    fake, _, plugin = setup_proxy(classify_error=classify)
    fake.error = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await activity_env().run(call_fn(plugin), call_tool_input())
    assert not called


async def test_activity_deadline_stops_the_upstream_call() -> None:
    fake, _, plugin = setup_proxy()

    async def slow_call(
        name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult:
        await asyncio.sleep(60)
        return fake.result

    fake.call_tool = slow_call  # type: ignore[method-assign]
    env = activity_env(start_to_close_timeout=timedelta(milliseconds=50))
    with pytest.raises(ApplicationError) as err:
        await env.run(call_fn(plugin), call_tool_input())
    assert err.value.type == "UpstreamConnectionError"


async def test_heartbeats_when_heartbeat_timeout_is_set() -> None:
    fake, _, plugin = setup_proxy()

    async def slow_call(
        name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult:
        await asyncio.sleep(0.1)
        return fake.result

    fake.call_tool = slow_call  # type: ignore[method-assign]
    beats: list[object] = []
    env = activity_env(heartbeat_timeout=timedelta(milliseconds=30))
    env.on_heartbeat = lambda *details: beats.append(details)
    await env.run(call_fn(plugin), call_tool_input())
    assert len(beats) >= 2

    beats.clear()
    env = activity_env()
    env.on_heartbeat = lambda *details: beats.append(details)
    await env.run(call_fn(plugin), call_tool_input())
    assert beats == []
