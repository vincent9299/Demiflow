"""Immutable local projections of an original endpoint, never authority tokens."""
from dataclasses import dataclass


@dataclass(frozen=True)
class EndpointExecutionView:
    """Lease, assignment and binding at one read; revalidate before later use.

    The original endpoint's ``validate_execution_view`` rejects this view after
    lease/work/activation/transport changes. A view grants no work or IO rights.
    """
    binding: object
    lease: object
    assignment: object
    activated: bool
    activity_generation: int


@dataclass(frozen=True)
class EndpointReaderRelation:
    """An original transport reader's observed sharing and retirement state.

    ``shared_allowed=None`` preserves an unresolved original probe. Neither a
    false value nor ``closed`` proves physical exit or releases anyone's hold.
    """
    reader: object
    shared_allowed: bool | None
    closed: bool
