"""Original material-only saver receipts; no material adoption or new authority."""
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError


def validate_saved(root, capture, key, event, *, bounds):
    """Recheck 13's authenticated save against the immutable original purpose.

    13 owns body verification, retained roots and business-handle adoption. This
    transaction consumes only the original saver-ended event and still requires
    the existing staging/material/commit retirement gates to be clear.
    """
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_gap_saved
    from demiflow.execution.contracts.dataflow_codec import encode_wire, runtime_scope_id
    from demiflow.execution.contracts.local_boundary import checkpoint_gap_capture_key
    saved=decode_checkpoint_gap_saved(event,bounds=bounds)
    owner,=capture['works']
    unit=next((item for item in root['logical_units'] if item['unit_id']==capture['unit_id']),None)
    if (unit is None or (capture['cut_id'],capture['plan_revision'])!=(root['cut_id'],root['plan_revision'])
            or (event.run_id,event.attempt,event.fence,event.plan_revision,event.scope_id,event.controller_epoch)!=
               (root['run_id'],root['attempt'],root['fence'],root['plan_revision'],
                runtime_scope_id(root['plan_id'],root['attempt']),root['attempt'])
            or (event.work_id,event.allocation_id,event.boot_id,event.assignment_epoch)!=
               tuple(owner[name] for name in ('work_id','allocation_id','boot_id','assignment_epoch'))):
        raise DataflowError('FENCED','Gap saver receipt differs from its original owner and cut')
    gap=capture['gap']
    expected=checkpoint_gap_capture_key(capture['cut_key'],plan_revision=root['plan_revision'],
        stage_id=unit['stage_id'],partition_id=unit['partition_id'],
        **{name:gap[name] for name in ('edge_id','producer_partition','target_partition','route_epoch','downstream_boundary')},
        **{name:owner[name] for name in ('work_id','allocation_id','boot_id','assignment_epoch')})
    expected_stream=dict(kind='edge',**{name:gap[name] for name in
        ('edge_id','producer_partition','target_partition','route_epoch')})
    if (expected!=key or (saved['cut_id'],saved['capture_id'],saved['boundary_digest'])!=
            (root['cut_id'],key,gap['downstream_boundary'])
            or thaw_json(saved['gap']['stream'])!=expected_stream
            or saved['gap']['downstream_boundary']!=gap['downstream_boundary']
            or thaw_json(saved['gap']['coverage'])!=thaw_json(gap['start_range'])):
        raise DataflowError('FENCED','Gap saver changed its original binding or selected range')
    return len(encode_wire(event,type_name='WorkerEvent',bounds=bounds))
