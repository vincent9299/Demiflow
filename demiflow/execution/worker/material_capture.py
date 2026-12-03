"""Install one registered material selection without taking business state."""
from copy import copy
from functools import partial
from types import MappingProxyType

from demiflow.execution.contracts.record_codec import admit_workspace, metadata_structure_bound


def capture_material(runner, command, *, deadline, captures):
    """Keep the original selected body holds and P-purpose after work retirement."""
    from demiflow.execution.contracts.checkpoint_control import validate_checkpoint_capture_owner
    from demiflow.execution.exchange.gap_capture import GapCapture
    from .snapshot import SnapshotHandle, _bind_gap_admission, _check_deadline
    executor, services = runner.e, runner.services
    work, epoch = runner._work_binding
    validate_checkpoint_capture_owner(command, assignment=executor.assignment,
        work=work, assignment_epoch=epoch)
    binding = command.gap_binding
    stream = dict(kind='edge', **{name: binding[name] for name in (
        'edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
    gap = GapCapture(cut_id=command.cut_id, capture_id=command.capture_id,
        work_id=work.work_id, assignment_epoch=epoch, stream=stream,
        downstream_boundary=binding['downstream_boundary'], selected=binding['start_range'],
        bounds=services.bounds)
    captures.append(gap)
    with runner._condition:
        ingress = tuple(getattr(runner, '_checkpoint_ingress', {}).values())
    for item in ingress:
        payload, borrowed = item['payload'], item['borrowed']
        if item['processing'] or any(payload[name] != stream[name] for name in (
                'edge_id', 'producer_partition', 'target_partition', 'route_epoch')):
            continue
        hold = None if borrowed is None else borrowed.retain()
        try:
            gap.adopt(payload, hold)
        except BaseException:
            if hold is not None:
                hold.close()
            raise
    retained = 1024 + gap.retained_bytes + metadata_structure_bound(command.native_binding)
    runner._frame_call(admit_workspace, retained, services.bounds)
    store = executor._instance_store.with_journal(services.journal).scoped(
        services.store.allocation_scope_id, bounds=services.bounds,
        checkpoint_id=command.cut_id, checkpoint_capture_id=command.capture_id)
    captured_services = copy(services)
    object.__setattr__(captured_services, 'store', store)
    object.__setattr__(captured_services, 'check_stop', partial(_check_deadline, deadline))
    handle = SnapshotHandle(command, work, captured_services, deadline, binding['downstream_boundary'],
        (), (), MappingProxyType({}), (), None, b'', None, None, None, False, (), (), retained,
        (gap,), (), executor._frame_workspace, physical=executor._physical, graph=executor._graph)
    _bind_gap_admission(handle)
    return handle
