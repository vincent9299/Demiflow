"""Subdivide the original run control reservation before diagnostic selection."""
from demiflow.execution.contracts.control_memory import FAILURE_REPLY_BYTES, SMALL_REPLY_BYTES
from demiflow.execution.contracts.dataflow_errors import DataflowError
from .control_budget import ControlBudget


OPTIONAL_TAIL_BYTES = 64 << 10


def bind_run_control(run, *, capacity_bytes, raw_window_bytes, operation_bytes=0):
    """Delegate to the run owner's public, lifecycle-checked unique binding."""
    return run.bind_driver_control_budget(capacity_bytes=capacity_bytes,
        raw_window_bytes=raw_window_bytes, operation_bytes=operation_bytes)


def prepare_control_budget(existing, *, capacity_bytes, raw_window_bytes,
                           operation_bytes=0) -> ControlBudget:
    """Keep one run account, including an optional owner still actually exiting.

    The carrier supplies its original indivisible raw receive window. Original
    small replies reserve their closed 64 KiB coexistence allowance; actual
    larger requests/replies grow their same hold or explicitly fail admission.
    This is a minimum usable control bootstrap, not a proof that every graph
    or every maximum-size object fits. All partitions are identical on/off.
    """
    if (type(capacity_bytes) is not int or capacity_bytes <= 0
            or type(raw_window_bytes) is not int or raw_window_bytes < 0
            or type(operation_bytes) is not int or not 0 <= operation_bytes < 2**63):
        raise ValueError('Original control capacity and raw window must be finite bytes')
    control = 2 * SMALL_REPLY_BYTES + 16384
    completion = 2 * SMALL_REPLY_BYTES
    failure = SMALL_REPLY_BYTES
    ingress = 4096 + 3 * raw_window_bytes + 2 * SMALL_REPLY_BYTES
    minimum = control + completion + failure + ingress + OPTIONAL_TAIL_BYTES + operation_bytes
    if capacity_bytes < minimum:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Original control reservation cannot hold this carrier and independent reply workspaces')
    spare = capacity_bytes - minimum
    arguments = dict(capacity_bytes=capacity_bytes,
        completion_bytes=completion + spare // 8,
        failure_bytes=min(FAILURE_REPLY_BYTES, failure + spare // 4),
        # Ingress already protects the complete carrier raw window and two
        # small replies. Most remaining room must cover persistent driver
        # metadata together with one actual journal request/reply. Keeping a
        # third of spare room idle in ingress can strand an admitted request
        # even when no service operation is executing.
        ingress_bytes=ingress + spare // 8, optional_bytes=OPTIONAL_TAIL_BYTES,
        operation_bytes=operation_bytes)
    if existing is None:
        return ControlBudget(**arguments)
    if type(existing) is not ControlBudget:
        raise DataflowError('INVALID_CONTRACT', 'Control binding requires its original budget account')
    existing.rebind(**arguments)
    return existing
