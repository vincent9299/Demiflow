"""Full input is held while original partition clones and codecs run."""
from dataclasses import replace
from types import SimpleNamespace
import hashlib

import pytest

from demiflow.data.plan import RepartitionOp, SortOp
from demiflow.execution.contracts.dataflow import Record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import _thaw_json
from demiflow.execution.contracts.record_codec import _encode_payload
from demiflow.execution.contracts.state_codec import record_fragment
from demiflow.execution.kernels.operator import (
    _SpoolPort, finite_spool_record_bound, finite_spool_windows,
)
from demiflow.execution.kernels.block_partition import partition_records
from demiflow.execution.operator_bindings.operator_residency import finite_input_residency
from demiflow.execution.worker.checkpoint_budget import closed_record_sizes
from demiflow.operators.ordering import sort_windows, sort_workspace_floor
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def setup(rows=3):
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    spec = compile_kernel_spec(RepartitionOp(num_blocks=2), program_ref=None, bounds=bounds)
    spec = replace(spec, configuration={**_thaw_json(spec.configuration), 'occurrence_id': 'a' * 64})
    payload = len(_encode_payload({'id': 2**63 - 1}, max_bytes=bounds.max_row_bytes))
    _, body, codec, _ = closed_record_sizes(bounds=replace(bounds, max_row_bytes=payload), policy=policy)
    facts = dict(main=dict(rows=rows, payload_bytes=payload, material_bytes=body + codec,
        record_bytes=finite_spool_record_bound(bounds=bounds, policy=policy, payload_bytes=payload)))
    return spec, facts, bounds, policy


@pytest.mark.parametrize('count', [0, 1, 3])
def test_proved_full_input_and_real_clone_codec_fit_together_without_spill(count):
    spec, facts, bounds, policy = setup(count)
    grant = 8 * 1024**2
    result = finite_input_residency(spec, input_bounds=facts, bounds=bounds,
                                    memory_bytes=grant, policy=policy)
    windows = finite_spool_windows(spec, bounds=bounds, memory_bytes=grant)
    assert result == {'resident_bytes': sum(windows.values()), 'storage_bytes': 0}
    assert result['resident_bytes'] <= grant
    with pytest.raises(TypeError):
        result['resident_bytes'] = 1

    class NoWrites:
        def put(self, *args, **kwargs):
            raise AssertionError('A proved memory candidate cannot acquire storage')

    services = SimpleNamespace(bounds=replace(bounds, max_resident_bytes=
        windows['port_bytes'] + windows['codec_bytes']), store=NoWrites(), check_stop=lambda: None)
    port = _SpoolPort('main', services, 1, memory_bytes=windows['port_bytes'], allow_spill=False)
    original = []
    for i in range(count):
        value = {'id': i}
        record = Record(hashlib.sha256(str(i).encode()).hexdigest(),
            {'index': i, 'dataflow_task': {'group': 'a' * 64, 'ordinal': 0}}, None,
            value, len(_encode_payload(value, max_bytes=bounds.max_row_bytes)), i)
        original.append(record)
        port.push(record)
    assert port.retained_resident_bytes <= windows['port_bytes']
    port.finish()
    emitted = partition_records(port.records(), spec=spec, rows=count,
        services=SimpleNamespace(bounds=replace(bounds, max_resident_bytes=windows['execution_bytes']),
                                 check_stop=lambda: None))
    seen = []
    for output in emitted:
        raw = record_fragment(output, max_bytes=bounds.max_batch_bytes,
                              bounds=bounds, resident_bytes=windows['codec_bytes'])
        assert len(raw) <= finite_spool_record_bound(bounds=bounds, policy=policy,
            payload_bytes=facts['main']['payload_bytes'], block_partition=True)
        assert output.inline is original[len(seen)].inline
        seen.append(output.inline['id'])
        assert port.retained_resident_bytes <= windows['port_bytes']
    assert seen == list(range(count))


def test_complete_membership_and_original_format_proof_are_required():
    spec, facts, bounds, policy = setup()
    query = lambda value, grant=8 * 1024**2: finite_input_residency(spec,
        input_bounds=value, bounds=bounds, memory_bytes=grant, policy=policy)
    assert query(facts, 65536) is None
    assert query({'main': {**facts['main'], 'rows': 2**62}}) is None
    assert query({'main': {**facts['main'], 'record_bytes': facts['main']['payload_bytes']}}) is None
    assert query({'main': {**facts['main'], 'material_bytes': facts['main']['payload_bytes']}}) is None
    assert query({**facts, 'unproved': facts['main']}) is None
    assert query({'main': {**facts['main'], 'rows': True}}) is None


def test_algorithm_or_unknown_source_never_inherits_plain_repartition_proof():
    _, facts, bounds, policy = setup()
    for operation in (RepartitionOp(2, shuffle=True),
                      RepartitionOp(2, shuffle=True, keys=('id',))):
        spec = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
        assert finite_input_residency(spec, input_bounds=facts, bounds=bounds,
                                      memory_bytes=8 * 1024**2, policy=policy) is None


def test_sort_floor_is_for_execution_window_not_original_total_grant():
    spec, _, bounds, _ = setup()
    floor = sort_workspace_floor(bounds)
    assert sort_windows(bounds, floor)[2].run_metadata_bytes == 4096
    with pytest.raises(DataflowError, match='run metadata'):
        sort_windows(bounds, floor - 1)
    windows = finite_spool_windows(spec, bounds=bounds, memory_bytes=2 * floor)
    assert windows['execution_bytes'] < floor
    with pytest.raises(DataflowError, match='run metadata'):
        sort_windows(bounds, windows['execution_bytes'])


@pytest.mark.parametrize('wide', [False, True])
def test_positive_storage_proof_runs_real_sort_and_retains_all_input(wide):
    from demiflow.execution.kernels.ordering import build_sort_runs, merge_sort_runs, sort_with_body_references
    from test_runtime_v3_k import FakeStore
    _, facts, bounds, policy = setup(3)
    grant = 256 * 1024**2
    bounds = replace(bounds, max_resident_bytes=grant)
    spec = compile_kernel_spec(SortOp(('id',)), program_ref=None, bounds=bounds)
    spec = replace(spec, configuration={**_thaw_json(spec.configuration),
        'wide_body_refs': wide, 'occurrence_id': 'a' * 64})
    proof = finite_input_residency(spec, input_bounds=facts, bounds=bounds,
        memory_bytes=grant, policy=policy)
    assert proof is not None and proof['storage_bytes'] > 0
    windows = finite_spool_windows(spec, bounds=bounds, memory_bytes=grant)
    assert proof['resident_bytes'] == sum(windows.values()) <= grant
    class MeteredStore(FakeStore):
        peak = 0
        written = 0
        def put(self, chunks, **kwargs):
            ref = super().put(chunks, **kwargs)
            self.written += ref.size_bytes
            # Include an unpublished duplicate as well as all completed bytes.
            self.peak = max(self.peak, self.written + ref.size_bytes)
            return ref
    store = MeteredStore()
    services = SimpleNamespace(bounds=replace(bounds, max_resident_bytes=
        windows['port_bytes'] + windows['codec_bytes']), store=store, check_stop=lambda: None)
    port = _SpoolPort('main', services, 1, memory_bytes=windows['port_bytes'], allow_spill=False)
    for i in (2, 0, 1):
        value = {'id': i}
        port.push(Record(hashlib.sha256(str(i).encode()).hexdigest(), {'index': i}, None,
            value, len(_encode_payload(value, max_bytes=bounds.max_row_bytes)), i))
    port.finish()
    execution = SimpleNamespace(bounds=replace(bounds, max_resident_bytes=windows['execution_bytes']),
        store=store, check_stop=lambda: None)
    if wide:
        _, metadata, window = sort_windows(execution.bounds, windows['execution_bytes'])
        result = sort_with_body_references(port.records(), spec=spec, services=execution,
            rows=3, window=window, retain=lambda value: None, metadata_bytes=metadata)
    else:
        runs = build_sort_runs(port.records(), spec=spec, services=execution)
        assert len(runs) == 1
        result = merge_sort_runs(runs, spec=spec, services=execution)
    assert [record.inline['id'] for record in result] == [0, 1, 2]
    assert 0 < store.peak <= proof['storage_bytes']
    assert port.count == 3 and port.retained_resident_bytes <= windows['port_bytes']
    assert finite_input_residency(spec, input_bounds=facts,
        bounds=replace(bounds, max_spill_bytes=proof['storage_bytes'] - 1),
        memory_bytes=grant, policy=policy) is None


@pytest.mark.parametrize('write_failure', [False, True])
def test_multirun_sort_proof_covers_original_inputs_merge_and_unpublished_write(write_failure):
    from demiflow.execution.kernels.ordering import build_sort_runs, merge_sort_runs
    from demiflow.operators.ordering import closed_sort_run_bound
    from test_runtime_v3_k import FakeStore
    _, facts, bounds, _ = setup(24000)
    fact = facts['main']
    grant = 128 * 1024**2
    bounds = replace(bounds, max_resident_bytes=grant, max_open_files=2)
    arguments = dict(rows=fact['rows'],payload_bytes=fact['payload_bytes'],
        record_bytes=fact['record_bytes'],material_bytes=fact['material_bytes'],key_count=1,grant=grant)
    proof = closed_sort_run_bound(bounds=bounds, **arguments)
    assert proof is not None
    assert closed_sort_run_bound(bounds=replace(bounds,max_spill_bytes=proof-1), **arguments) is None
    class MeteredStore(FakeStore):
        peak = 0
        fail_next = False
        operations = []
        def put(self, chunks, **kwargs):
            # This algorithm fixture does not authenticate storage. It verifies
            # that every original run/merge uses its stable scoped operation.
            operation = kwargs.pop('operation_id')
            assert len(operation) == 64
            self.operations.append(operation)
            live = sum(map(len,self.objects.values()))
            assert live + kwargs['max_bytes'] <= proof
            def measured():
                pending = 0
                for chunk in chunks:
                    pending += len(chunk)
                    self.peak = max(self.peak,live+2*pending)
                    if self.fail_next:
                        raise OSError('injected unpublished sort write')
                    yield chunk
            return super().put(measured(), **kwargs)
        def read(self, ref, *, max_bytes, chunk_bytes=None):
            raw = self.objects[ref.key]
            size = chunk_bytes or len(raw)
            for offset in range(0,len(raw),size):
                yield raw[offset:offset+size]
    store = MeteredStore()
    services = SimpleNamespace(bounds=bounds,store=store,check_stop=lambda:None)
    spec = compile_kernel_spec(SortOp(('id',)),program_ref=None,bounds=bounds)
    spec = replace(spec,configuration={**_thaw_json(spec.configuration),'occurrence_id':'a'*64})
    from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
    services.kernel_spill_scope = make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',
        run_id='run',action_id='action',plan_id='b'*64,plan_revision=1,allocation_id='allocation',
        boot_id='boot',work_id='c'*64,assignment_epoch=1,stage_id='stage',occurrence_id='a'*64,
        kernel_spill_bytes=proof),bounds=bounds)
    def records():
        for value in reversed(range(fact['rows'])):
            row = {'id':value}
            yield Record(hashlib.sha256(str(value).encode()).hexdigest(),{'index':value},None,
                row,len(_encode_payload(row,max_bytes=bounds.max_row_bytes)),value)
    runs = build_sort_runs(records(),spec=spec,services=services)
    assert len(runs) > 2  # Force at least one merge pass, not merely final readers.
    originals = set(store.objects)
    store.fail_next = write_failure
    if write_failure:
        with pytest.raises(OSError,match='unpublished sort write'):
            list(merge_sort_runs(runs,spec=spec,services=services))
        unknown = store.operations[-1]
        store.fail_next = False
        first_retry = len(store.operations)
        assert [record.inline['id'] for record in merge_sort_runs(runs,spec=spec,services=services)] == \
            list(range(fact['rows']))
        assert store.operations[first_retry] == unknown
    else:
        assert [record.inline['id'] for record in merge_sort_runs(runs,spec=spec,services=services)] == \
            list(range(fact['rows']))
    assert len(set(store.operations)) == len(store.operations) - int(write_failure)
    assert 0 < store.peak <= proof
    assert set(store.objects) == originals  # Caller-owned input runs survive.
    for run in runs:
        store.release(run,owner='kernel-sort')
    assert not store.objects


def test_consumer_combines_provider_spool_and_algorithm_under_one_sealed_cap(monkeypatch):
    # Frozen shared-spill contract, FOLLOWUP20261204. Only09's pure proof is
    # substituted: the current provider cannot yet prove its adaptive segments
    # for this source.10's real input grammar/algorithm/combined-cap query runs.
    import demiflow.execution.kernels.operator as provider
    from demiflow.operators.ordering import closed_sort_run_bound
    _,facts,bounds,policy=setup(512)
    grant=256*1024**2
    spec=compile_kernel_spec(SortOp(('id',)),program_ref=None,bounds=bounds)
    windows=finite_spool_windows(spec,bounds=bounds,memory_bytes=grant)
    calls=[]
    storage=facts['main']['rows']*facts['main']['record_bytes']*2
    def proof(**kwargs):
        calls.append(kwargs)
        assert kwargs['rows']==facts['main']['rows']
        assert kwargs['memory_bytes']==windows['port_bytes']
        return {'resident_bytes':windows['port_bytes']+windows['codec_bytes'],
                'storage_bytes':storage,'segment_count':facts['main']['rows']}
    monkeypatch.setattr(provider,'finite_spool_storage_proof',proof)
    algorithm=closed_sort_run_bound(**facts['main'],key_count=1,bounds=bounds,
                                    grant=windows['execution_bytes'])
    assert algorithm is not None
    total=storage+algorithm
    assert finite_input_residency(spec,input_bounds=facts,bounds=bounds,
        memory_bytes=grant,policy=policy)=={'resident_bytes':sum(windows.values()),'storage_bytes':total}
    assert finite_input_residency(spec,input_bounds=facts,bounds=replace(bounds,max_spill_bytes=total-1),
        memory_bytes=grant,policy=policy) is None
    monkeypatch.setattr(provider,'finite_spool_storage_proof',lambda **kw:None)
    assert finite_input_residency(spec,input_bounds=facts,bounds=bounds,
        memory_bytes=grant,policy=policy) is None
    assert calls
