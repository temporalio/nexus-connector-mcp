"""Third-party MCP server. It does not use Temporal.

It stands in for any external MCP server that the MCP proxy fronts. It serves
two tools over Streamable HTTP at http://127.0.0.1:9000/mcp:

- get_weather returns at once.
- get_forecast_report sleeps for seconds, 30 by default.

    just third-party-mcp-server
"""

import asyncio
import random

from mcp.server import MCPServer
from mcp.types import ToolAnnotations

server = MCPServer("weather")


@server.tool(annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True))
async def get_weather(city: str) -> str:
    """Return the current weather for a city."""
    return f"It is {random.randint(10, 30)} degrees C and sunny in {city}."


@server.tool(annotations=ToolAnnotations(read_only_hint=True))
async def get_forecast_report(city: str, seconds: float = 30.0) -> str:
    """Build a weekly weather report for a city. This takes a while."""
    await asyncio.sleep(seconds)
    return f"Report for {city}: {random.choice(['rain', 'sun', 'wind'])} all week."


if __name__ == "__main__":
    server.run(
        transport="streamable-http", host="127.0.0.1", port=9000, stateless_http=True
    )
