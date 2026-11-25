"""Activities of the e2e fixtures."""

from contract import Input, Output
from temporalio import activity


@activity.defn(name="echo_activity")
async def echo_activity(input: Input) -> Output:
    """Echo the message."""
    return Output(message=input.message, kind="activity")
