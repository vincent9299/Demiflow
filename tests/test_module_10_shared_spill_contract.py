"""M04-C04, FOLLOWUP shared-spill (2026-12-04), independent consumer tests.

14/15 are replaced ONLY at the store port by a disk-backed bounded contract
model.09's actual spool and10's actual sort/merge execute unchanged. Captures
model original owners, never a production ACK. This is not full real联验.
"""
from dataclasses import replace
import hashlib
from types import SimpleNamespace as NS

import pytest
from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactFileWindow, Record, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
from demiflow.execution.contracts.record_codec import _encode_payload
from demiflow.execution.kernels.operator import _SpoolPort, finite_spool_windows
from demiflow.execution.kernels.ordering import build_sort_runs, merge_sort_runs
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.data.plan import SortOp


class ScopeStore:
    """Stable operation/content, aggregate cap and original last-owner release."""
    store_id = 'fixture'

    def __init__(self, root, maximum):
        self.root, self.maximum = root, maximum
        self.operations, self.refs, self.owners = {}, {}, {}
        self.fail = False
        self.peak = 0

    @property
    def charged(self):
        return sum(item['charge'] for item in self.operations.values())

    def file_window(self, *, maximum):
        return ArtifactFileWindow(maximum, 0, 0, 0)

    def put(self, chunks, *, max_bytes, media_type, operation_id):
        prior = self.operations.get(operation_id)
        if prior is None:
            if self.charged + max_bytes > self.maximum:
                raise DataflowError('BUDGET_EXCEEDED', 'same kernel cap')
            prior = self.operations[operation_id] = dict(charge=max_bytes, bound=max_bytes, ref=None, digest=None)
        assert prior['bound'] == max_bytes, 'retry changed its original reservation'
        self.peak = max(self.peak,self.charged)
        temp = self.root/(operation_id+'.pending')
        digest, size = hashlib.sha256(), 0
        with temp.open('wb') as stream:
            for chunk in chunks:
                size += len(chunk)
                assert size <= max_bytes
                digest.update(chunk)
                stream.write(chunk)
        if prior['digest'] is not None and prior['digest'] != digest.hexdigest():
            raise DataflowError('FENCED', 'changed original content')
        prior['digest'] = digest.hexdigest()
        if self.fail:
            self.fail = False
            raise TimeoutError('prepared response unknown')
        ref = ArtifactRef(digest.hexdigest(),size,'fixture',operation_id,media_type)
        temp.replace(self.root/operation_id)
        prior.update(charge=size,ref=ref)
        self.refs[operation_id] = ref
        self.owners.setdefault(operation_id,set()).add('producer')
        return ref

    def read(self, ref, *, max_bytes, chunk_bytes=None):
        assert ref.size_bytes <= max_bytes and self.owners[ref.key]
        with (self.root/ref.key).open('rb') as stream:
            while chunk := stream.read(chunk_bytes or 4096):
                yield chunk

    def retain(self, ref, *, owner):
        assert (self.root/ref.key).exists()
        self.owners[ref.key].add(owner)

    def retain_closure(self, ref, *, owner):
        self.retain(ref,owner=owner)
        self.owners[ref.key].discard('producer')
        return NS(present=True)

    def release_closure(self, ref, *, owner):
        self.release(ref,owner=owner)
        return NS(present=None)

    def release(self, ref, *, owner):
        held = self.owners[ref.key]
        held.discard(owner if owner in held else 'producer')
        if not held:
            (self.root/ref.key).unlink(missing_ok=True)
            self.operations[ref.key]['charge'] = 0


def test_original_large_input_sort_unknown_write_capture_restore_and_last_release(tmp_path):
    _, bounds = resolve_runtime_policy({}, {},provider='local')
    # Independent bounded workload: >10 MiB raw input, an8 MiB working grant.
    grant, count = 8*1024**2, 5000
    bounds = replace(bounds,max_resident_bytes=grant,max_row_bytes=4096,
                     max_batch_bytes=4*1024**2,max_open_files=2,max_spill_bytes=128*1024**2)
    spec = compile_kernel_spec(SortOp(('id',)),program_ref=None,bounds=bounds)
    spec = replace(spec,configuration={**thaw_json(spec.configuration),'occurrence_id':'a'*64})
    scope = make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',run_id='run',action_id='action',
        plan_id='b'*64,plan_revision=1,allocation_id='allocation',boot_id='boot',work_id='c'*64,
        assignment_epoch=1,stage_id='stage',occurrence_id='a'*64,kernel_spill_bytes=bounds.max_spill_bytes),bounds=bounds)
    store = ScopeStore(tmp_path,scope['kernel_spill_bytes'])
    windows = finite_spool_windows(spec,bounds=bounds,memory_bytes=grant)
    def services(maximum):
        return NS(bounds=replace(bounds,max_resident_bytes=maximum),store=store,
                  kernel_spill_scope=scope,check_stop=lambda:None)
    spool_services=services(windows['port_bytes']+windows['codec_bytes'])
    execution=services(windows['execution_bytes'])
    port = _SpoolPort('main',spool_services,8192,memory_bytes=windows['port_bytes'],allow_spill=True)
    input_bytes=0
    for i in reversed(range(count)):
        row={'id':i,'body':'x'*2048}
        size=len(_encode_payload(row,max_bytes=bounds.max_row_bytes))
        input_bytes+=size
        port.push(Record(hashlib.sha256(str(i).encode()).hexdigest(),{'index':i},None,row,size,i))
    port.finish()
    assert input_bytes > grant and store.charged > 0
    charged = store.charged
    with pytest.raises(DataflowError, match='codec workspace exceeds original resident budget'):
        port.snapshot()
    assert store.charged == charged  # Capture cannot perform hidden storage writes.
    # This shared-spill scenario prepares the remaining input in its original
    # business window before capturing immutable material; the 8 MiB grant stays.
    port._flush(persist=True)
    image=port.snapshot()
    inputs=[ref for ref in image['refs'] if type(ref) is ArtifactRef]
    assert inputs
    for ref in inputs: store.retain(ref,owner='capture')
    runs=build_sort_runs(port.records(),spec=spec,services=execution)
    assert len(runs)>2
    store.fail=True
    with pytest.raises(TimeoutError,match='prepared response unknown'):
        list(merge_sort_runs(runs,spec=spec,services=execution))
    unknown=[key for key,item in store.operations.items() if item['ref'] is None]
    assert len(unknown)==1
    held=store.charged
    with pytest.raises(DataflowError,match='same kernel cap'):
        store.put(iter((b'x',)),max_bytes=store.maximum-held+1,
                  media_type='application/octet-stream',operation_id='competing-input')
    assert store.charged==held
    original_operation=unknown[0]
    with pytest.raises(DataflowError,match='changed original content'):
        store.put(iter((b'changed',)),max_bytes=store.operations[original_operation]['bound'],
                  media_type='application/octet-stream',operation_id=original_operation)
    assert store.charged==held
    port.release()
    assert all((tmp_path/ref.key).exists() for ref in inputs)
    restored=_SpoolPort('main',spool_services,8192,memory_bytes=windows['port_bytes'],allow_spill=True)
    restored.restore(image)
    for ref in inputs:
        store.release(ref,owner='capture')
    # Same scope, input and algorithm operations: no second reservation.
    replay=build_sort_runs(restored.records(),spec=spec,services=execution)
    assert replay==runs
    def cancelled(): raise DataflowError('CANCELLED','original work stopped')
    stopped=NS(**{**vars(execution),'check_stop':cancelled})
    held=store.charged
    with pytest.raises(DataflowError,match='original work stopped'):
        list(merge_sort_runs(replay,spec=spec,services=stopped))
    assert store.charged==held
    assert [record.inline['id'] for record in merge_sort_runs(replay,spec=spec,services=execution)]==list(range(count))
    assert store.operations[unknown[0]]['ref'] is not None
    restored.release()
    for ref in runs: store.release(ref,owner='kernel-sort')
    assert store.charged==0 and store.peak<=store.maximum


def test_engine_sort_cannot_fall_back_to_unscoped_storage_and_phases_are_distinct():
    from demiflow.execution.kernels.ordering import _spill_operation
    _,bounds=resolve_runtime_policy({}, {},provider='local')
    spec=compile_kernel_spec(SortOp(('id',)),program_ref=None,bounds=bounds)
    spec=replace(spec,configuration={**thaw_json(spec.configuration),'occurrence_id':'a'*64})
    with pytest.raises(DataflowError,match='no original shared'):
        _spill_operation(spec,NS(work=object()),['sort','run'],0)
    assert _spill_operation(spec,NS(),['sort','run'],0)=={}
    scope=make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',run_id='run',action_id='action',
        plan_id='b'*64,plan_revision=1,allocation_id='allocation',boot_id='boot',work_id='c'*64,
        assignment_epoch=1,stage_id='stage',occurrence_id='a'*64,kernel_spill_bytes=65536),bounds=bounds)
    service=NS(kernel_spill_scope=scope)
    phases=[['shuffle-canonical','run'],['shuffle-canonical','merge'],
            ['shuffle-random','run'],['shuffle-random','merge']]
    ids=[_spill_operation(spec,service,phase,0)['operation_id'] for phase in phases]
    assert len(set(ids))==4
    assert _spill_operation(spec,service,phases[0],0)['operation_id']==ids[0]
    other=replace(spec,configuration={**thaw_json(spec.configuration),'occurrence_id':'d'*64})
    with pytest.raises(DataflowError,match='another original kernel'):
        _spill_operation(other,service,phases[0],0)


def test_ordinary_reliable_input_keeps_original_store_but_memory_input_cannot_bypass_scope():
    from test_runtime_v3_c import make
    from demiflow.execution.kernels.ordering import _spill_operation
    _,bounds=resolve_runtime_policy({}, {},provider='local')
    spec=compile_kernel_spec(SortOp(('id',)),program_ref=None,bounds=bounds)
    spec=replace(spec,configuration={**thaw_json(spec.configuration),'occurrence_id':'a'*64})
    stage=make('StageSpec',occurrences=('a'*64,),partitions=('partition',),kernel_spill_bytes=None)
    work=make('PartitionWork',stage_id=stage.stage_id,partition_id=stage.partitions[0])
    edge=make('ExchangeSpec',mode='finite_sealed',scope_id='original-finite',
        consumer_partitions=(work.partition_id,))
    assignment=make('WorkerAssignment',stages=(stage,),inputs=(edge,))
    service=NS(assignment=assignment,work=work)
    assert _spill_operation(spec,service,['sort','run'],0)=={}
    service.assignment=replace(assignment,inputs=(replace(edge,mode='memory_incremental',scope_id=None),))
    with pytest.raises(DataflowError,match='no original shared'):
        _spill_operation(spec,service,['sort','run'],0)
    service.assignment=replace(assignment,stages=(replace(stage,kernel_spill_bytes={'a'*64:65536}),))
    with pytest.raises(DataflowError,match='no original shared'):
        _spill_operation(spec,service,['sort','run'],0)
