"""Freeze the original terminal forest for one independent local checkpoint."""
from dataclasses import dataclass

from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import admit_workspace
from .snapshot import freeze_prepared_sinks, frozen_terminal_outputs


@dataclass(frozen=True)
class OperatorTerminalCapture:
    """One immutable terminal prefix and its original sealed assignment.

    The original forest owns the body roots. This capture supplies no target
    commit authority; 12 still publishes through its existing coordinator.
    """
    outputs: object
    assignment: object

    @property
    def retained_bytes(self):
        """Return original ordinary metadata and separately metered native roots."""
        return self.outputs.retained_bytes + 256

    def close(self):
        """Release the original forest capture after actual saver exit."""
        self.outputs.close()


@dataclass(frozen=True)
class TerminalSaveServices:
    """Immutable original ports needed by the existing terminal forest writer.

    The store is already candidate-scoped. No live runner, kernel or business
    callback crosses into the Saver through this view.
    """
    store: object
    bounds: object
    assignment: object
    work: object
    deadline: float

    def check_stop(self):
        """Keep physical terminal saving inside the original absolute deadline."""
        import time
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Operator terminal save exceeded its original deadline')


def capture_operator_terminal(runner, occurrence):
    """Freeze only the terminal's current roots under its unit mutation lock.

    Failed construction leaves the actual root with the runner's existing
    capture cleanup list. Successful construction transfers it to the single
    original Saver; it does not cache or reuse a previous local boundary.
    """
    unit = runner._operator_units[occurrence]
    if (runner.e._node_specs[occurrence].kind != 'terminal' or unit.kernel is not None
            or runner._terminal_spec is None or not unit.safe()):
        raise DataflowError('FENCED', 'Terminal capture requires its original safe local unit')
    from ..storage.block_capture import capture_record_blocks
    from .snapshot import close_capture_cleanup_roots
    close_capture_cleanup_roots(runner)
    # Capture already runs inside the original Saver workspace. Never consult
    # the business thread's mutable aggregate through runner._frame_call.
    def capture_call(function, *args, retained=0, _frame_retained=0, **kwargs):
        return function(*args, resident_bytes=runner.bounds.max_resident_bytes,
            retained=retained + _frame_retained, **kwargs)
    prepared, metadata = freeze_prepared_sinks(getattr(runner.e, '_prepared_sinks', {}),
        frame_call=capture_call, bounds=runner.bounds)
    capture_call(admit_workspace, metadata + 1024, runner.bounds)
    roots = getattr(runner, '_capture_cleanup_roots', None)
    if roots is None:
        roots = runner._capture_cleanup_roots = []
    blocks = capture_record_blocks(runner._terminal_blocks, bounds=runner.bounds)
    roots.append(blocks)
    if (blocks.rows, blocks.size) != (runner._terminal_rows, runner._terminal_bytes):
        raise DataflowError('CORRUPT_ARTIFACT', 'Terminal capture differs from its original current prefix')
    frozen = frozen_terminal_outputs(work=runner._work_binding[0], services=runner.services,
        terminal_spec=runner._terminal_spec, blocks=blocks, schema_ref=runner._terminal_schema_ref,
        non_mapping_values=runner._terminal_non_mapping_values, prepared_sinks=prepared, metadata_bytes=metadata)
    object.__setattr__(frozen, 'native_workspace', runner.e._frame_workspace)
    result = OperatorTerminalCapture(frozen, runner.services.assignment)
    roots.remove(blocks)
    return result
