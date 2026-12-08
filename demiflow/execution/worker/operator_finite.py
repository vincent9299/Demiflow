"""Capture one producer's existing finite spools without a common cut."""
from dataclasses import dataclass

from ..contracts.dataflow_errors import DataflowError


@dataclass(frozen=True)
class OperatorFiniteCapture:
    """Only immutable forest roots and the original work enter the Saver."""
    blocks: tuple
    assignment: object
    work: object

    @property
    def retained_bytes(self):
        """Bound the ordinary capture shells beside their native accounts."""
        return 512 + sum(256 + frozen.retained_bytes for _, frozen in self.blocks)

    def close(self):
        """Release actual original capture roots after their writers exit."""
        for _, frozen in self.blocks:
            frozen.close()


def capture_operator_finite(runner, occurrence):
    """Freeze only this safe producer, including its final sealed prefix."""
    from .snapshot import capture_finite_outputs, close_capture_cleanup_roots
    unit = runner._operator_units[occurrence]
    if not unit.safe():
        raise DataflowError('CAPACITY_PENDING', 'Finite capture awaits its original local boundary')
    close_capture_cleanup_roots(runner)
    roots = getattr(runner, '_capture_cleanup_roots', None)
    if roots is None:
        roots = runner._capture_cleanup_roots = []
    limits = unit.outputs.limits
    capacity = None if limits is None else limits.get('format_capacity_bytes')
    if capacity is not None:
        capacity = min(capacity, runner.bounds.max_state_bytes)
    try:
        blocks = capture_finite_outputs(runner, capture_limit=capacity, captures=roots, occurrence=occurrence)
    except DataflowError as error:
        if capacity is not None and error.code == 'CAPACITY_PENDING' and 'capture_required_bytes' in error.context:
            raise DataflowError('BUDGET_EXCEEDED', 'Finite forest exceeds its sealed capture capacity',
                context=error.context) from error
        raise
    result = OperatorFiniteCapture(blocks, runner.services.assignment, runner._work_binding[0])
    for _, frozen in blocks:
        roots.remove(frozen)
    return result
