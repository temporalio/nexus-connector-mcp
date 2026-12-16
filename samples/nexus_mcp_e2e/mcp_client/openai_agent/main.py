# /// script
# requires-python = ">=3.11"
# dependencies = ["openai-agents>=0.22"]
# ///
"""MCP client: an OpenAI Agents SDK agent that uses the inbound connector as an MCP server.

The agent does not use Temporal. It gets the tools and their schemas from the
connector at http://localhost:8080/mcp. Each tool call runs as a Nexus operation.

The script has its own dependencies. The OpenAI Agents SDK reads the API key
from the OPENAI_API_KEY environment variable.

    just openai-agent "What is the weather in Lisbon?"
"""

import asyncio
import sys

from agents import Agent, Runner
from agents.mcp import MCPServerStreamableHttp


async def main(prompt: str) -> None:
    """Run the agent once."""
    async with MCPServerStreamableHttp(
        name="nexus-tools",
        params={"url": "http://localhost:8080/mcp"},
        # get_delayed_lucky_number takes 5 seconds by default.
        client_session_timeout_seconds=60,
    ) as server:
        agent = Agent(
            name="Assistant",
            instructions="Answer in brief, natural prose. Use the tools.",
            mcp_servers=[server],
        )
        result = await Runner.run(agent, prompt)
        print(result.final_output)


if __name__ == "__main__":
    asyncio.run(
        main(
            " ".join(sys.argv[1:])
            or "What is Ada's delayed lucky number, and the weather in Lisbon?"
        )
    )
