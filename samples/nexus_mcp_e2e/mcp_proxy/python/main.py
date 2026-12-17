"""MCP proxy in Python.

The Worker serves the weather Nexus service. It lists the tools of the
third-party MCP server, and runs each tool call as a Standalone Activity, so
Temporal retries it, times it out, and records it.

The Go version serves the same service on the same task queue. Run one of them:

    just mcp-proxy python
"""

import asyncio
from datetime import timedelta

from mcp import Client as MCPClient

from temporalio.client import Client
from temporalio.common import RetryPolicy
from temporalio.nexusmcp.outbound import MCPProxyPlugin, Options, Upstream
from temporalio.worker import Worker

TASK_QUEUE = "weather"
UPSTREAM_URL = "http://127.0.0.1:9000/mcp"


async def main() -> None:
    """Run the proxy Worker."""
    client = await Client.connect("localhost:7233", namespace="default")
    plugin = MCPProxyPlugin(
        options=Options(
            upstreams=[
                Upstream(
                    service="weather",
                    # The proxy calls the factory for each discovery and each
                    # Activity attempt.
                    client_factory=lambda: MCPClient(UPSTREAM_URL),
                    # Activity options per tool. Tools without an entry use the
                    # defaults: a one-minute start-to-close timeout, and retries
                    # only for tools annotated read-only or idempotent.
                    activity_options_overrides={
                        "get_forecast_report": {
                            "start_to_close_timeout": timedelta(minutes=5),
                            "retry_policy": RetryPolicy(maximum_attempts=3),
                        },
                    },
                )
            ]
        )
    )
    worker = Worker(client, task_queue=TASK_QUEUE, plugins=[plugin])
    print(f"Python MCP proxy for {UPSTREAM_URL} on task queue {TASK_QUEUE}", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
