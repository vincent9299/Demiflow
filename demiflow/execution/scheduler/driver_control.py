"""Subdivide the original run control reservation before diagnostic selection."""
from types import MappingProxyType

from demiflow.execution.contracts.control_memory import FAILURE_REPLY_BYTES, SMALL_REPLY_BYTES
from demiflow.execution.contracts.dataflow_errors import DataflowError
from .control_budget import ControlBudget


OPTIONAL_TAIL_BYTES = 64 << 10


def control_base_capacity(bounds, *, operation_bytes=0):
    """Project the original Bounds' control share plus serial operation bytes.

    Recovery passes zero operation bytes; a sealed publication reservation uses
    its proven operation peak. This pure calculation creates no account and
    does not authorize a physical allocation or widen an inherited run ceiling.
    """
    control, resident = bounds.max_control_bytes, bounds.max_resident_bytes
    if (any(type(value) is not int or not 0 < value < 2**63 for value in (control, resident))
            or type(operation_bytes) is not int or not 0 <= operation_bytes < 2**63):
        raise ValueError('Original control bounds and operation bytes must be finite int63 values')
    capacity = max(1, min(control, resident // 8)) + operation_bytes
    if capacity >= 2**63 or capacity > resident:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Original control and operation share exceeds run resident capacity')
    return capacity


def bind_run_control(run, *, capacity_bytes, raw_window_bytes, operation_bytes=0,
                     completion_peak_bytes=0, control_retained_bytes=0):
    """Delegate to the run owner's public, lifecycle-checked unique binding."""
    return run.bind_driver_control_budget(capacity_bytes=capacity_bytes,
        raw_window_bytes=raw_window_bytes, operation_bytes=operation_bytes,
        completion_peak_bytes=completion_peak_bytes, control_retained_bytes=control_retained_bytes)


def control_budget_layout(*, capacity_bytes, raw_window_bytes, operation_bytes=0,
                          completion_peak_bytes=0, control_retained_bytes=0):
    """Return immutable byte partitions of the original control envelope.

    ``raw_window_bytes`` is the carrier's indivisible receive declaration;
    ``operation_bytes`` is its separately reserved serial operation workspace.
    ``completion_peak_bytes`` covers the proven simultaneous completion peak;
    ``control_retained_bytes`` covers original metadata and one handler peak.
    These are minima inside the same capacity, never additional grants.
    The returned keys are exactly the ControlBudget constructor arguments.
    This pure projection neither creates an account nor reads live balances.
    An envelope below the mandatory carrier/reply floor is infeasible.
    """
    if (type(capacity_bytes) is not int or not 0 < capacity_bytes < 2**63
            or type(raw_window_bytes) is not int or not 0 <= raw_window_bytes < 2**63
            or any(type(value) is not int or not 0 <= value < 2**63
                   for value in (operation_bytes, completion_peak_bytes, control_retained_bytes))):
        raise ValueError('Original control capacity and layout peaks must be finite bytes')
    control = max(2 * SMALL_REPLY_BYTES + 16384, control_retained_bytes)
    # WorkCompletion reservations remain live while the original worker is
    # drained. Its independent final replies must coexist with that full sum.
    completion = completion_peak_bytes + 2 * SMALL_REPLY_BYTES
    failure = SMALL_REPLY_BYTES
    ingress = 4096 + 3 * raw_window_bytes + 2 * SMALL_REPLY_BYTES
    minimum = control + completion + failure + ingress + OPTIONAL_TAIL_BYTES + operation_bytes
    if capacity_bytes < minimum:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Original control reservation cannot hold this carrier and independent reply workspaces '
            f'(required={minimum}, available={capacity_bytes}, retained={control}, '
            f'completion={completion}, ingress={ingress}, operation={operation_bytes})',
            context={'resource_scope': 'driver_control_layout'})
    remainder = capacity_bytes - minimum
    # Mandatory retained/completion floors remain indivisible. Ordinary
    # descriptors also need parse/freeze workspace beside their raw receiver;
    # share only the uncommitted remainder instead of leaving ingress at its
    # raw/small-reply floor. Actual frames still pass the original admission.
    arguments = dict(capacity_bytes=capacity_bytes, completion_bytes=completion,
        failure_bytes=failure + min(FAILURE_REPLY_BYTES - failure, remainder // 4),
        ingress_bytes=ingress + remainder // 2, optional_bytes=OPTIONAL_TAIL_BYTES,
        operation_bytes=operation_bytes)
    return MappingProxyType(arguments)


def prepare_control_budget(existing, *, capacity_bytes, raw_window_bytes,
                           operation_bytes=0, completion_peak_bytes=0,
                           control_retained_bytes=0) -> ControlBudget:
    """Create or rebind the run's sole account using the same pure layout.

    Identical layouts reuse the same live account. Live nonoptional holds
    prevent changing its layout; optional owners retain their original bytes
    until actual release. The caller owns lifecycle locking.
    """
    arguments = control_budget_layout(capacity_bytes=capacity_bytes,
        raw_window_bytes=raw_window_bytes, operation_bytes=operation_bytes,
        completion_peak_bytes=completion_peak_bytes, control_retained_bytes=control_retained_bytes)
    if existing is None:
        return ControlBudget(**arguments)
    if type(existing) is not ControlBudget:
        raise DataflowError('INVALID_CONTRACT', 'Control binding requires its original budget account')
    existing.rebind(**arguments)
    return existing
