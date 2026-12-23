"""Types and names of the e2e contract service."""

from dataclasses import dataclass

SERVICE = "contract"
LARGE_SERVICE = "large"
LARGE_TOOLS = [f"tool_{i:04}" for i in range(3000)]
LARGE_DESCRIPTION = "x" * 1000


@dataclass
class Input:
    """Input of every operation."""

    message: str


@dataclass
class Output:
    """Output of every echo operation. kind is the primitive that ran."""

    message: str
    kind: str
