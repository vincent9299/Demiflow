"""Recompute original capture identities without reinterpreting old versions."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def gap_key(capture, *, stage_id, partition_id):
    """Use the decoded binding's version and exact original selected range.

    v1 is historical and keeps its original hash. v2 must pass the selected
    range to 16; an absent range must never silently select the legacy ID.
    This helper authenticates no work, material or physical exit by itself.
    """
    from demiflow.execution.contracts.local_boundary import checkpoint_gap_capture_key
    schema = capture['schema']
    gap = capture['gap']
    if schema == 'demiflow.checkpoint_capture.v1':
        ranged = {}
    elif schema == 'demiflow.checkpoint_capture.v2':
        if gap.get('start_range') is None:
            raise DataflowError('INVALID_CONTRACT', 'Versioned gap identity requires its original selected range')
        ranged = dict(start_range=gap['start_range'])
    else:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown original capture identity version')
    work, = capture['works']
    return checkpoint_gap_capture_key(capture['cut_key'], plan_revision=capture['plan_revision'],
        stage_id=stage_id, partition_id=partition_id,
        **{key: gap[key] for key in ('edge_id', 'producer_partition', 'target_partition',
                                   'route_epoch', 'downstream_boundary')},
        **{key: work[key] for key in ('work_id', 'allocation_id', 'boot_id', 'assignment_epoch')},
        **ranged)
