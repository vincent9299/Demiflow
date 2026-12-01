"""Physical service ranges cannot impersonate the current logical work."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import FrozenInstanceError, replace
import json

import pytest

from demiflow.execution.contracts.dataflow import (
    ArtifactRef, PartitionWork, ReadyWork, ScheduleChoice, WorkerLease,
)
from demiflow.execution.contracts.dataflow_codec import (
    compute_whole_work_id, decode_wire, encode_wire,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_x import make_bounds


def work():
    ref = ArtifactRef('a' * 64, 10, 'store', 'input', 'application/json')
    return PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', 0, 'stage', 'partition-2'),
        'stage', 'partition-2', ('split-2',), (ref, ref))


def test_logical_demand_has_one_source_of_identity_and_ordered_inputs():
    current = work()
    demand = ReadyWork(work=current, resident_bytes=1024)
    assert (demand.stage_id, demand.partition_id, demand.operation_id) == (
        current.stage_id, current.partition_id, current.work_id)
    assert demand.input_refs is current.input_refs
    assert demand._preparation is None
    assert replace(demand, resident_bytes=2048).work is current
    with pytest.raises(FrozenInstanceError):
        demand.partition_id = 'partition-1'
    for fields in ({'stage_id': current.stage_id}, {'partition_id': current.partition_id},
                   {'operation_id': current.work_id}, {'input_refs': current.input_refs}):
        with pytest.raises(DataflowError, match='duplicate'):
            ReadyWork(work=current, resident_bytes=1024, **fields)


def test_preparation_and_work_use_distinct_closed_wire_variants():
    logical = ReadyWork(work=work(), resident_bytes=1024)
    physical = ReadyWork('stage', 'partition-2', (), 1024, 'b' * 64)
    assert physical.work is None
    assert replace(physical, resident_bytes=2048).operation_id == physical.operation_id
    for value in (logical, physical):
        raw = encode_wire(value, type_name='ReadyWork', bounds=make_bounds())
        frame = json.loads(raw)
        assert frame['schema'] == 'demiflow.runtime_wire.v5'
        assert decode_wire(raw, type_name='ReadyWork', bounds=make_bounds()) == value
        if value.work is not None:
            assert set(frame['payload']) == {'work', 'resident_bytes'}
            assert len(frame['payload']['work']['input_refs']) == 2
            frame['payload']['partition_id'] = value.partition_id
        else:
            frame['payload']['work'] = json.loads(encode_wire(
                work(), type_name='PartitionWork', bounds=make_bounds()))['payload']
        with pytest.raises(DataflowError):
            decode_wire(json.dumps(frame).encode(), type_name='ReadyWork', bounds=make_bounds())
    choice = ScheduleChoice(logical, 0, None)
    raw = encode_wire(choice, type_name='ScheduleChoice', bounds=make_bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v5'
    assert decode_wire(raw, type_name='ScheduleChoice', bounds=make_bounds()) == choice


def test_work_variant_cannot_be_downgraded_to_old_scheduling_wire():
    frame = json.loads(encode_wire(ReadyWork(work=work(), resident_bytes=1),
                                  type_name='ReadyWork', bounds=make_bounds()))
    frame['schema'] = 'demiflow.runtime_wire.v3'
    with pytest.raises(DataflowError):
        decode_wire(json.dumps(frame).encode(), type_name='ReadyWork', bounds=make_bounds())


@pytest.mark.parametrize('partitions', [(), ('p', 'p'), ('not a partition',), (True,)])
def test_worker_allowance_requires_real_unique_partition_identifiers(partitions):
    with pytest.raises(DataflowError):
        WorkerLease('allocation', 'boot', 'stage', partitions, 'host', 'endpoint',
                    work().input_refs[0], 1000)


def test_physical_lease_can_serve_several_partitions_without_claiming_a_work():
    value = WorkerLease('allocation', 'boot', 'stage', ('partition-1', 'partition-2'),
                        'host', 'endpoint', work().input_refs[0], 1000)
    frame = encode_wire(value, type_name='WorkerLease', bounds=make_bounds())
    assert decode_wire(frame, type_name='WorkerLease', bounds=make_bounds()) == value
    assert 'work_id' not in json.loads(frame)['payload']


def test_runtime_work_view_preserves_physical_services_and_sealed_limits(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.hosts.endpoints import _EndpointBase
    from demiflow.execution.pipeline.run_context import RunContext

    original = _EndpointBase.assign_work
    seen = []

    def assign(endpoint, current, *, assignment_epoch, **kwargs):
        executor = endpoint._connector._host(endpoint._allocation_id)._runtime._v3_executor
        parent = executor._instance_services
        view = parent.with_work(current, assignment_epoch=assignment_epoch,
                                journal=parent.journal, store=parent.store)
        assert parent.work is None and parent.assignment_epoch is None
        stage = next(stage for stage in parent.assignment.stages if stage.stage_id == current.stage_id)
        assert view.bounds.max_resident_bytes <= stage.work_buffer_bytes
        assert view.sealed_bounds is parent.sealed_bounds
        assert view.store is parent.store and view.journal is parent.journal
        assert view.constants is parent.constants and view.programs is parent.programs
        assert view.with_source_snapshots({}).work is current
        assert view.with_journal(view.journal).assignment_epoch == assignment_epoch
        for changes in ({'work': None}, {'assignment_epoch': None}, {'assignment_epoch': True},
                        {'work': replace(current, partition_id='other-partition')},
                        {'work': replace(current, work_id='f' * 64)},
                        {'bounds': replace(parent.bounds, max_open_files=parent.bounds.max_open_files+1)}):
            with pytest.raises(DataflowError):
                replace(view, **changes)
        if stage.work_buffer_bytes < parent.bounds.max_resident_bytes:
            with pytest.raises(DataflowError, match='work buffer'):
                replace(view, bounds=parent.bounds)
        seen.append(current.work_id)
        return original(endpoint, current, assignment_epoch=assignment_epoch, **kwargs)

    monkeypatch.setattr(_EndpointBase, 'assign_work', assign)
    with RunContext.start(tmp_path / 'run'), _local_execution(worker_mode='thread', workers=1):
        assert data.range(2).take_all(max_rows=2, max_bytes=65536) == [{'id': 0}, {'id': 1}]
    assert seen
