"""Last successful tool list of an upstream."""

import asyncio
import random
import time
from typing import Any

from temporalio import nexus

from ._config import Upstream
from ._mcp_client import InvalidToolListError, list_tools

# _MIN_DISCOVERY_BACKOFF and _MAX_DISCOVERY_BACKOFF bound the backoff, in
# seconds, after a failed discovery.
_MIN_DISCOVERY_BACKOFF = 1.0
_MAX_DISCOVERY_BACKOFF = 60.0
# Limits one discovery, in seconds.
_DISCOVERY_TIMEOUT = 30.0
# Limits how long list_tools waits for a discovery, in seconds, when there is a last
# successful list to serve. It is shorter than the deadline of a Nexus request,
# which is about 10 seconds.
_DISCOVERY_WAIT = 5.0
# The longest time, in seconds, that the later pages of list_tools come from the
# list that list_tools returned, without a discovery. Another Worker can serve the
# first page, and a list that this Worker returned long ago can differ from the
# list of that Worker.
_MAX_PAGES_AGE = 30.0


class ToolListUnavailableError(Exception):
    """The proxy has no current tool list to answer from."""

    def __init__(self) -> None:
        """Create the error."""
        super().__init__("upstream tool list is not available")


class ToolListInvalidError(Exception):
    """Discovery never succeeded, and the last discovery got an invalid list."""

    def __init__(self) -> None:
        """Create the error."""
        super().__init__("upstream tool list is not valid")


class ToolNotFoundError(Exception):
    """The upstream tool list has no tool with the name."""

    def __init__(self) -> None:
        """Create the error."""
        super().__init__("unknown upstream tool")


class ToolCache:
    """The last complete tool list of one upstream.

    Each list_tools call refreshes it, and a tool call refreshes it on a cache
    miss. When discovery fails, it serves the last successful list. A
    published list is never changed, so readers share it without copies.
    """

    def __init__(self, upstream: Upstream) -> None:
        """Create an empty cache for upstream."""
        self.upstream = upstream
        # None until discovery succeeds. A successful discovery always stores a
        # dict, also when the upstream has no tools. A dict keeps insertion
        # order, so list_tools returns the tools in the same order as the
        # upstream.
        self.tools: dict[str, dict[str, Any]] | None = None
        # The last time that list_tools returned the tools. It also counts when
        # discovery failed, so that each later page does not wait for an upstream
        # that is down.
        self._last_returned_at = 0.0
        self._next_discovery_at = 0.0
        self._backoff = 0.0
        # True when the last discovery got an invalid tool list. A retry gets
        # the same list until the upstream changes.
        self._invalid = False
        # The last discovery. Concurrent callers wait for the same one.
        self._discovery: asyncio.Task[None] | None = None

    async def refresh(self, wait: float | None = None) -> bool:
        """Wait for a discovery, which replaces the tool list when it succeeds.

        Concurrent callers share one discovery. It continues when a caller is
        cancelled, because other callers can wait for it. After a failure, it
        backs off with jitter, and calls during the backoff return without
        discovery.

        Args:
            wait: How long to wait for the discovery, in seconds. None means no
                limit.

        Returns:
            True if a discovery that this call started succeeded. A discovery
            that was already running can miss a tool that is new upstream, so
            it does not count.

        Raises:
            TimeoutError: If the discovery takes longer than wait. The discovery
                continues.
        """
        if time.monotonic() < self._next_discovery_at:
            return False
        discovery = self._discovery
        started = (
            discovery is None
            or discovery.done()
            # Workers on different event loops can share the plugin. A task
            # cannot be awaited from another loop.
            or discovery.get_loop() is not asyncio.get_running_loop()
        )
        if discovery is None or started:
            discovery = self._discovery = asyncio.create_task(self._discover())
            # Read the exception, so asyncio does not log it when no caller
            # waits. Upstream errors can hold credentials.
            discovery.add_done_callback(lambda t: t.cancelled() or t.exception())
        # Unlike await on the task, wait does not cancel it with the caller.
        done, _ = await asyncio.wait([discovery], timeout=wait)
        if not done:
            nexus.logger.warning(
                "The discovery of upstream MCP tools for service %s is slow; using the last successful tool list",
                self.upstream.service,
            )
            raise TimeoutError
        discovery.result()
        return started

    async def _discover(self) -> None:
        """Read all tool-list pages of the upstream.

        It replaces the tool list, or sets the backoff when it fails. It logs its
        own failure, because it can fail after all callers stopped waiting.
        """
        try:
            async with asyncio.timeout(_DISCOVERY_TIMEOUT):
                tools = await list_tools(self.upstream)
        except Exception as err:
            self._invalid = isinstance(err, InvalidToolListError)
            self._backoff, wait = _next_backoff(self._backoff)
            self._next_discovery_at = time.monotonic() + wait
            # The Temporal Nexus logger adds the service and operation to the log.
            # The log leaves out the error message, because upstream errors can
            # hold credentials and private URLs. The log has the error type.
            nexus.logger.warning(
                "Could not discover upstream MCP tools for service %s: %s; using the last successful tool list",
                self.upstream.service,
                type(err).__name__,
            )
            raise
        self.tools = tools
        self._invalid = False
        self._next_discovery_at = self._backoff = 0.0

    async def try_refresh(self, wait: float | None = None) -> bool:
        """Run refresh and ignore a failure, which refresh and _discover log.

        Returns:
            The result of refresh, or False after a failure.
        """
        try:
            return await self.refresh(wait)
        # Any upstream error keeps the last successful tool list.
        except Exception:  # noqa: BLE001
            return False

    async def list_tools(self) -> list[dict[str, Any]]:
        """Run discovery and return the last successful tool list.

        If there is a list, it waits for the discovery up to _DISCOVERY_WAIT.

        Raises:
            ToolListInvalidError: If discovery never succeeded, and the last
                discovery got an invalid tool list.
            ToolListUnavailableError: If discovery never succeeded for another
                reason.
        """
        await self.try_refresh(None if self.tools is None else _DISCOVERY_WAIT)
        tools = self._discovered()
        self._last_returned_at = time.monotonic()
        return list(tools.values())

    def recent_tools_with(self, name: object) -> list[dict[str, Any]] | None:
        """Return the last successful tool list if it has the named tool.

        Return None if list_tools did not return within _MAX_PAGES_AGE.
        """
        if (
            self.tools is None
            or not isinstance(name, str)
            or name not in self.tools
            or time.monotonic() - self._last_returned_at > _MAX_PAGES_AGE
        ):
            return None
        return list(self.tools.values())

    async def find_tool(self, name: str) -> dict[str, Any]:
        """Return the named tool.

        A cache hit makes no upstream call. A cache miss refreshes the cache
        once. Only a discovery that started after this call shows that the
        upstream has no such tool. An older list can miss a tool that is new
        upstream, so a name that is not in it is unavailable, not unknown. The
        caller can retry.

        Raises:
            ToolListInvalidError: If discovery never succeeded, and the last
                discovery got an invalid tool list.
            ToolListUnavailableError: If discovery never succeeded for another
                reason, or the refresh failed, was skipped, or joined a running
                discovery and the last successful tool list does not have the
                tool.
            ToolNotFoundError: If the tool list of the refresh does not have
                the tool.
        """
        if self.tools is not None and name in self.tools:
            return self.tools[name]
        discovered = await self.try_refresh()
        tools = self._discovered()
        if name in tools:
            return tools[name]
        if not discovered:
            raise ToolListUnavailableError()
        raise ToolNotFoundError()

    def _discovered(self) -> dict[str, dict[str, Any]]:
        """Return the last successful tool list.

        Raises:
            ToolListInvalidError: If discovery never succeeded, and the last
                discovery got an invalid tool list.
            ToolListUnavailableError: If discovery never succeeded for another
                reason.
        """
        if self.tools is None:
            if self._invalid:
                raise ToolListInvalidError()
            raise ToolListUnavailableError()
        return self.tools


def _next_backoff(previous: float) -> tuple[float, float]:
    """Implement exponential backoff with jitter for discovery retries.

    It avoids a retry storm when an upstream is down: each Worker skips
    discovery for a while after a failure, and the random wait keeps Workers
    from retrying at the same moment.

    The backoff doubles from the previous backoff, from _MIN_DISCOVERY_BACKOFF
    up to _MAX_DISCOVERY_BACKOFF. The wait is a random duration in
    [backoff/2, backoff]. Both are in seconds.
    """
    backoff = min(max(_MIN_DISCOVERY_BACKOFF, previous * 2), _MAX_DISCOVERY_BACKOFF)
    return backoff, random.uniform(backoff / 2, backoff)
