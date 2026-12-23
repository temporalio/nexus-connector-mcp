# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "temporal-agent-kit[nexus-mcp]>=0.17",
#   # openai 3.67.0 and later turn a string message content into an iterator when
#   # the model input goes to the model Activity. The model call then fails.
#   "openai<3.67",
# ]
# ///
"""MCP client: a Temporal Agent Kit agent that calls the tools over Nexus.

The agent runs in a Workflow. nexus_native_mcp_server gives the OpenAI Agents
SDK the MCP tools of one Nexus service. The agent Workflow runs Nexus operations
for its tool calls, and for the tool listings that do not come from the client
cache. No inbound connector is needed.

This script runs the agent Worker. Chat with the agent in the Agent Kit UI:

    just agent-kit-worker
    just agent-kit-ui

The script has its own dependencies. The OpenAI Agents SDK reads the API key
from the OPENAI_API_KEY environment variable.
"""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.contrib.workflow_streams import WorkflowStream

# The Workflow sandbox imports this file again. These modules are not Workflow code.
with workflow.unsafe.imports_passed_through():
    from agents import Agent, Runner, TResponseInputItem
    from temporal_agent_kit import agent
    from temporal_agent_kit.agent_protocol import (
        AgentConfig,
        TextMessage,
        TextReply,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.agent_workflow import AgentWorkflowRunner
    from temporal_agent_kit.ai_sdks.openai_agents import (
        ModelActivityParameters,
        OpenAIAgentsPlugin,
        kit_observer_factory,
        stream_to_provider,
    )
    from temporal_agent_kit.ai_sdks.openai_agents.workflow import (
        nexus_native_mcp_server,
    )
    from temporal_agent_kit.plugin import AgentKitPlugin

    from temporalio.client import Client
    from temporalio.worker import Worker

TASK_QUEUE = "agent-kit"
# The Agent Kit UI shows this name on each model call.
MODEL = "gpt-6-sol"


@agent.defn(name="NexusMCPAgent")
class NexusMCPAgentWorkflow:
    """A chat agent with the tools of the lucky-number and weather services."""

    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            # The agent declares both services inherently safe below, because
            # their tools only read. This policy runs those tools without approval.
            approval_policy_default=ToolApprovalPolicy.allow_inherently_safe(),
        )
        self._conversation: list[TResponseInputItem] = []

    @agent.accepts
    async def ask(self, message: TextMessage) -> TextReply:
        """Ask the agent a question. It can use the lucky-number and weather tools."""
        sdk_agent = Agent(
            name="Assistant",
            model=MODEL,
            instructions="Answer in brief, natural prose. Use the tools.",
            mcp_servers=[
                nexus_native_mcp_server(
                    "lucky-number",
                    "lucky-number-endpoint",
                    runner=self._runner,
                    inherently_safe=True,
                ),
                nexus_native_mcp_server(
                    "weather",
                    "weather-endpoint",
                    runner=self._runner,
                    inherently_safe=True,
                ),
            ],
        )
        result = Runner.run_streamed(
            sdk_agent,
            input=[*self._conversation, {"role": "user", "content": message.text}],
            context=self._runner,
        )
        # The Agent Kit UI shows the events as they stream.
        async for _ in result.stream_events():
            pass
        self._conversation = result.to_input_list()
        return TextReply(text=str(result.final_output))


async def main() -> None:
    """Run the agent Worker."""
    client = await Client.connect(
        "localhost:7233",
        namespace="default",
        # AgentKitPlugin goes last, so the payload converter of the OpenAI
        # Agents plugin applies, with the Agent Kit additions on top.
        plugins=[
            OpenAIAgentsPlugin(
                model_params=ModelActivityParameters(
                    start_to_close_timeout=timedelta(minutes=2),
                    heartbeat_timeout=timedelta(seconds=30),
                    stream_to_provider=stream_to_provider,
                ),
                observer_factory=kit_observer_factory,
            ),
            AgentKitPlugin(),
        ],
    )
    worker = Worker(client, task_queue=TASK_QUEUE, workflows=[NexusMCPAgentWorkflow])
    print(f"Agent Kit worker on task queue {TASK_QUEUE}", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
