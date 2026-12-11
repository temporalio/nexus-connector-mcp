"""Types and names of the e2e contract service."""

from dataclasses import dataclass

SERVICE = "contract"


@dataclass
class Input:
    """Input of every operation."""

    message: str


@dataclass
class Output:
    """Output of every echo operation. kind is the primitive that ran."""

    message: str
    kind: str
