"""Large literal data keeps one original store, cursor and resource authority."""
from dataclasses import replace
from functools import partial
import hashlib
import json
import math
import pickle
import threading
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.data.sources import ItemsSource
from demiflow.execution.contracts.dataflow import LoadedProgram, ProgramDeclaration, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal.plan import (_stage_one_program, _code_identity_from_value,
    verify_dataflow_program)
from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits, open_source_reader
from demiflow.execution.sources.literal_source import items_fingerprint, literal_reference, LiteralSourceReference
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_ray_terminal_seams import private_ray_provider
from demiflow.execution.exchange.dataflow_transport import PeerBuffers

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


def example(count=270):
    return tuple({'i': i, 'payload': bytes([i % 251]) * 280,
                  'typed': (b'\x00\xff', [i, -0.0, 0.0], None)} for i in range(count))


def _policy(store):
    from test_runtime_v3_s import source_policy
    return replace(source_policy(), store_id=store.store_id)


def services_for(store, bounds, snapshot, reference):
    return NS(store=store, bounds=bounds, assignment=NS(stages=()),
        programs={snapshot.source_id: LoadedProgram('source', reference, identity(['program']))},
        check_stop=lambda: None, host_source_domains=('literal-domain',),
        host_store_domains=(store.store_id,))


def read_all(reader):
    rows=[]
    while True:
        poll=reader.next_record()
        if poll.status=='eoi':return rows
        rows.append(thaw_record_value(poll.record.inline))


def test_streamed_literal_fingerprint_preserves_original_pickle_aliases_and_bytes(monkeypatch):
    shared=[b'\x00' * 100000, -0.0, (None, 3)]
    values=(shared, shared, {'bytes': b'\xff', 'float': 0.0})
    expected=pickle.dumps(values, protocol=4)
    monkeypatch.setattr(pickle,'dumps',lambda *_a,**_k: pytest.fail('whole-source bytes copy'))
    digest,size=items_fingerprint(values)
    assert size==len(expected) and digest==hashlib.sha256(expected).hexdigest()


def test_small_literal_has_original_program_and_zero_data_artifacts(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        source=ItemsSource(({'x':(b'raw',-0.0)},))
        before=set(store._objects.iterdir())
        snapshot=snapshot_source(source,action=NS(action_id='literal-small'),store=store,bounds=store._bounds, policy=_policy(store))
        assert snapshot.manifest_ref is None and literal_reference(source,store._bounds) is None
        assert set(store._objects.iterdir())==before
        reader=open_source_reader(snapshot,plan_source_splits(snapshot,source,target_partitions=1,bounds=store._bounds, required_domain='literal-domain')[0],cursor=None,
            services=services_for(store,store._bounds,snapshot,source), register_opening=register_opening)
        assert read_all(reader)==[{'x':(b'raw',-0.0)}]
        reader.close()


def test_large_source_program_excludes_payload_without_changing_code_pin(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_state_bytes=4096)
        source=ItemsSource(example())
        pin=_code_identity_from_value('source',source)
        declaration=ProgramDeclaration('a'*64,None,source,None,pin)
        ref=_stage_one_program(declaration,store=store,bounds=bounds)
        loaded=verify_dataflow_program(ref,expected_pin=pin,store=store,bounds=bounds,
            loading_bytes=bounds.max_resident_bytes,
            deadline=time.monotonic()+bounds.timeout_ms/1000)
        assert type(loaded.value) is LiteralSourceReference
        assert loaded.value.count==len(source.items)
        assert loaded.value.items_digest==hashlib.sha256(pickle.dumps(source.items,protocol=4)).hexdigest()
        assert _code_identity_from_value('source',loaded.value)==pin
        manifest=json.loads(b''.join(store.read(ref,max_bytes=bounds.max_control_bytes)))
        assert manifest['payload_ref']['size_bytes']<bounds.max_state_bytes
        assert not hasattr(loaded.value,'items')


def test_split_seek_and_original_cursor_resume_keep_typed_values_and_signed_zero(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_state_bytes=4096,max_row_bytes=8192,
            max_batch_bytes=16384,max_pending_events=11)
        source=ItemsSource(example())
        reference=literal_reference(source,bounds)
        snapshot=snapshot_source(source,action=NS(action_id='literal-splits'),store=store,bounds=bounds, policy=_policy(store))
        assert snapshot.manifest_ref is not None
        services=services_for(store,bounds,snapshot,reference)
        splits=plan_source_splits(snapshot,source,target_partitions=3,bounds=bounds, required_domain='literal-domain')
        actual=[]
        for split in splits:
            reader=open_source_reader(snapshot,split,cursor=None,services=services, register_opening=register_opening)
            first=reader.next_record().record
            actual.append(thaw_record_value(first.inline))
            reader.acknowledge_output()
            cursor=reader.snapshot()
            reader.close()
            assert reader.retained_bytes==0
            resumed=open_source_reader(snapshot,split,cursor=cursor,services=services, register_opening=register_opening)
            actual.extend(read_all(resumed))
            resumed.close()
        assert actual==list(source.items)
        assert all(type(row['typed']) is tuple and type(row['typed'][1]) is list for row in actual)
        assert all(math.copysign(1,row['typed'][1][1])==-1 and math.copysign(1,row['typed'][1][2])==1 for row in actual)


def test_literal_reader_uses_real_worker_credit_and_releases_buffer_on_failure(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_resident_bytes=256*1024,max_control_bytes=4096,
            max_state_bytes=4096,max_row_bytes=8192,max_batch_bytes=16384)
        source=ItemsSource(example(40))
        snapshot=snapshot_source(source,action=NS(action_id='literal-credit'),store=store,bounds=bounds, policy=_policy(store))
        services=services_for(store,bounds,snapshot,literal_reference(source,bounds))
        split=plan_source_splits(snapshot,source,target_partitions=1,bounds=bounds, required_domain='literal-domain')[0]
        reader=open_source_reader(snapshot,split,cursor=None,services=services, register_opening=register_opening)
        runner=WorkerGraphRunner.__new__(WorkerGraphRunner)
        from test_runtime_v3_finite_reader_credit import HeldState
        held=HeldState()
        runner.e=NS(_readers={'source':reader},_kernels={'held':held})
        runner._source_readers=dict(runner.e._readers)  # 09's original source set
        runner._queue=__import__('collections').deque()
        runner.services,runner.bounds=services,bounds
        runner._condition=threading.Condition();runner._wake_generation=0
        runner._peer=PeerBuffers(bounds=bounds,serve=False);runner._finite_input=None
        runner._checkpoint_metadata_bytes=0
        from demiflow.execution.worker.frame_workspace import FrameWorkspace
        runner.e._frame_workspace=FrameWorkspace(bounds.max_resident_bytes, lambda _: None)
        account=partial(runner.e._frame_workspace.account_native,bounds=bounds)
        runner._peer.bind_native_accounting(account,bounds=bounds)
        for source_reader in runner._source_readers.values():
            source_reader.bind_native_accounting(account,bounds=bounds)
        reader.bind_frame_call(runner._frame_call)
        assert reader.next_record().status=='record'
        assert reader.retained_bytes>0
        # Leave the original complete provider metadata charged while the
        # kernel holds the rest of the same grant; no second grant is created.
        held.retain(bounds.max_resident_bytes-runner.e._frame_workspace.native_bytes-32)
        try:
            with runner.e._frame_workspace.business_scope():
                with pytest.raises(DataflowError) as denied:
                    reader.next_record()
                assert denied.value.code in {'BUDGET_EXCEEDED', 'CAPACITY_PENDING'}
            assert reader.retained_bytes==0
        finally:
            held.value=None
            reader.close()
            runner._peer.close()


def test_source_data_quota_rejects_before_snapshot_or_program_can_publish_a_result(tmp_path):
    with store_fixture(tmp_path,ceiling=4096) as (run,store,_):
        bounds=replace(store._bounds,max_state_bytes=4096)
        source=ItemsSource(example())
        with pytest.raises((DataflowError,RecoveryContractError),match='budget|max_bytes|staging|limit'):
            snapshot_source(source,action=NS(action_id='literal-spill'),store=store,bounds=bounds, policy=_policy(store))
        assert not run.journal.execution_commits('action-1')
        assert not list(store._staging.glob('*.part'))


@pytest.mark.parametrize('format',['items','arrow','numpy','pandas'])
def test_materialized_literal_uses_original_handle_digest_and_declared_schema(tmp_path,format):
    from demiflow.data.sources import MaterializedSource
    from demiflow.execution.sources.materialized_input import build_input_handle
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    values=[{'i':i,'value':b'raw\x00'*100} for i in range(40)]
    value={'items':values,'arrow':pa.Table.from_pylist(values),
        'numpy':np.arange(4000,dtype=np.int64).reshape(40,100),
        'pandas':pd.DataFrame(values)}[format]
    handle=build_input_handle(value,format=format)
    source=MaterializedSource(handle,handle.row_count)
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_state_bytes=4096,max_row_bytes=8192,max_batch_bytes=16384)
        reference=literal_reference(source,bounds)
        assert reference.kind=='materialized'
        original=hashlib.sha256(pickle.dumps(handle,protocol=4)).hexdigest()
        snapshot=snapshot_source(source,action=NS(action_id='materialized-literal'),store=store,bounds=bounds, policy=_policy(store))
        assert snapshot.immutable_identity['handle_digest']==original==reference.items_digest
        services=services_for(store,bounds,snapshot,reference)
        split=plan_source_splits(snapshot,source,target_partitions=1,bounds=bounds, required_domain='literal-domain')[0]
        reader=open_source_reader(snapshot,split,cursor=None,services=services, register_opening=register_opening)
        rows=[];schemas=[]
        while True:
            poll=reader.next_record()
            if poll.status=='eoi':break
            rows.append(thaw_record_value(poll.record.inline));schemas.append(poll.record.schema_ref)
        reader.close()
        if format=='numpy':
            assert len(rows)==40
            assert np.array_equal(np.stack([row['data'] for row in rows]),value)
        else:
            assert rows==values
        assert all(ref is not None for ref in schemas) if format in ('arrow','pandas') else all(ref is None for ref in schemas)


class InterruptedLiteral(Exception):
    pass


def test_real_dataset_literal_original_ack_gc_and_resume(tmp_path,monkeypatch,*,execution=None,memory_bytes=64*1024**2):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.storage.segments import tree_refs
    rows=list(example())
    limits={'memory_bytes':memory_bytes,'max_row_bytes':8192,'max_batch_bytes':16384,
            'checkpoint_rows':8,'checkpoint_interval_ms':60000}
    prepare,close,commit=DataflowExecution.prepare,DataflowExecution.close,DataflowCheckpointCoordinator.commit
    first={};boundary={}
    def prepared(execution):
        result=prepare(execution)
        if not first:
            source,=execution._physical.sources
            assert source.kind=='materialized' and source.manifest_ref is not None
            manifest=json.loads(b''.join(execution._store.read(source.manifest_ref,
                        max_bytes=execution._bounds.max_control_bytes)))
            root=ArtifactRef(**manifest['data_ref'])
            refs=[source.manifest_ref,*tree_refs(execution._store,root,execution._bounds)]
            orphan=execution._store.put(iter((b'unrooted-literal-test',)),max_bytes=1024,
                                        media_type='application/octet-stream')
            first.update(execution=execution,refs=refs,orphan=orphan,plan_id=execution._physical.plan_id)
        return result
    def closed(execution):
        try:return close(execution)
        finally:
            if execution is first.get('execution'):first['gc']=getattr(execution,'_published_gc',None)
    def committed(coordinator,*args,**kwargs):
        image=commit(coordinator,*args,**kwargs)
        if not image.cut.final and not boundary:
            publication=first['execution']._publication(image)
            prefix=publication['manifest']['total_rows']
            fact=coordinator._action.context.journal.execution_commit(image.commit_id)
            assert fact['status']=='acked'
            # Downstream-first ordinary capture may confirm source/gap
            # progress before the terminal has a nonzero output prefix. Keep
            # running until the exact nonzero ACK this cold-replay case needs.
            if prefix == 0:
                return image
            assert 0<prefix<len(rows)
            boundary.update(commit_id=image.commit_id,fact=fact,prefix=prefix)
            raise InterruptedLiteral('original literal ACK')
        return image
    with monkeypatch.context() as patch:
        patch.setattr(DataflowExecution,'prepare',prepared)
        patch.setattr(DataflowExecution,'close',closed)
        patch.setattr(DataflowCheckpointCoordinator,'commit',committed)
        with pytest.raises(InterruptedLiteral,match='original literal ACK'):
            with RunContext.start(tmp_path/'run',limits=limits,execution=execution) as run:
                reference=run.ref
                data.from_items(rows).take_all(max_rows=1_000_000, max_bytes=1024**3)
    # RunContext may finish the original quarantined close after the action's
    # first close returns. Read the actual final owner after that run drain;
    # a cached early observation is not the physical GC completion result.
    assert first['execution']._control_physically_closed
    first['gc'] = getattr(first['execution'], '_published_gc', None)
    assert boundary and first['gc']['blocked'] is None and first['gc']['removed']>=1
    assert not first['execution']._store.inspect(first['orphan'])
    assert all(first['execution']._store.inspect(ref) for ref in first['refs'])
    with pytest.raises(InterruptedLiteral,match='after final ACK'):
        with RunContext.resume(reference) as run:
            assert run.journal.execution_commit(boundary['commit_id'])==boundary['fact']
            actual=data.from_items(rows).take_all(max_rows=1_000_000, max_bytes=1024**3)
            # Keep the run unfinished after the action's original final ACK.
            # A successfully finished run correctly forbids another attempt.
            raise InterruptedLiteral('after final ACK before run completion')
    assert actual==rows
    assert all(math.copysign(1,r['typed'][1][1])==-1 for r in actual)
    # The original final ACK is a read-only result on a subsequent resume.
    def forbidden(*_args,**_kwargs):pytest.fail('completed literal result launched a worker')
    with monkeypatch.context() as patch:
        patch.setattr(DataflowExecution,'_prepare_launch',forbidden)
        with RunContext.resume(reference):
            assert data.from_items(rows).take_all(max_rows=1_000_000, max_bytes=1024**3)==rows


def test_real_ray_literal_original_ack_gc_and_resume(tmp_path, monkeypatch, private_ray_provider):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    from demiflow.execution.hosts.pipeline_deployment import PipelineWorkerDeployment, pipeline_worker_binding
    from demiflow.execution.pipeline.local_kernel import dataset_executor_scope
    from demiflow.execution.pipeline.run_context import ExecutionConfig
    from demiflow.planning.dataflow_policy import DEFAULT_LIMITS
    original = PipelineWorkerDeployment('literal-ray', 'v1', 'ray_core')
    start = DataflowExecution.start
    observed = []
    def actual_ray(execution):
        assert execution._policy.provider == 'ray_core'
        assert execution._physical.control_layout['raw_window_bytes'] == 2*MAX_DOCUMENT_BYTES
        assert execution._action.context.execution.worker_host_ref == original.reference
        observed.append(execution)
        return start(execution)
    monkeypatch.setattr(DataflowExecution, 'start', actual_ray)
    # Borrow the fixture's private cluster through the current named host,
    # with its real carrier proof and the platform's default finite memory.
    # The legacy fixture executor is not this run's configuration authority.
    with dataset_executor_scope(None), pipeline_worker_binding(original):
        test_real_dataset_literal_original_ack_gc_and_resume(
            tmp_path, monkeypatch,
            execution=ExecutionConfig(worker_host_ref=original.reference, workers=3),
            memory_bytes=DEFAULT_LIMITS['memory_bytes'])
    assert len(observed) >= 2  # Original attempt and cold resume both use real Ray.


def test_other_finished_split_pending_record_shares_original_worker_grant(tmp_path):
    from demiflow.execution.contracts.record_codec import admit_workspace
    from test_runtime_v3_finite_reader_credit import HeldState
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_resident_bytes=256*1024,max_control_bytes=4096,
            max_state_bytes=4096,max_row_bytes=8192,max_batch_bytes=16384)
        source=ItemsSource(example(4))
        snapshot=snapshot_source(source,action=NS(action_id='literal-peer-pending'),store=store,bounds=bounds, policy=_policy(store))
        services=services_for(store,bounds,snapshot,literal_reference(source,bounds))
        splits=plan_source_splits(snapshot,source,target_partitions=4,bounds=bounds, required_domain='literal-domain')
        readers=[open_source_reader(snapshot,s,cursor=None,services=services, register_opening=register_opening) for s in splits]
        runner=WorkerGraphRunner.__new__(WorkerGraphRunner)
        held=HeldState();runner.e=NS(_readers=dict(enumerate(readers)),_kernels={'held':held})
        runner._source_readers=dict(runner.e._readers)  # 09's original source set
        runner._queue=__import__('collections').deque()
        runner.services,runner.bounds=services,bounds
        runner._condition=threading.Condition();runner._wake_generation=0
        runner._peer=PeerBuffers(bounds=bounds,serve=False);runner._finite_input=None
        runner._checkpoint_metadata_bytes=0
        from demiflow.execution.worker.frame_workspace import FrameWorkspace
        runner.e._frame_workspace=FrameWorkspace(bounds.max_resident_bytes, lambda _: None)
        account=partial(runner.e._frame_workspace.account_native,bounds=bounds)
        runner._peer.bind_native_accounting(account,bounds=bounds)
        for source_reader in runner._source_readers.values():
            source_reader.bind_native_accounting(account,bounds=bounds)
        for reader in readers:reader.bind_frame_call(runner._frame_call)
        original_metadata=runner.e._frame_workspace.native_bytes
        try:
            assert readers[0].next_record().status=='record'
            assert readers[0]._literal_rows.retained_bytes==0  # Its one-row split ended.
            assert readers[0].retained_bytes>1024
            held.retain(bounds.max_resident_bytes-original_metadata-1024)
            with runner.e._frame_workspace.business_scope():
                with pytest.raises(DataflowError) as denied:
                    runner._frame_call(admit_workspace,0,bounds)
                assert denied.value.code == 'BUDGET_EXCEEDED'
            # Only the original downstream acknowledgement releases that owner.
            readers[0].acknowledge_output()
            runner._frame_call(admit_workspace,0,bounds)
        finally:
            held.value=None
            for reader in readers:reader.close()
            runner._peer.close()
        assert all(reader.retained_bytes==0 for reader in readers)


def test_literal_pending_snapshot_replays_exact_original_record(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_state_bytes=4096,max_row_bytes=8192,max_batch_bytes=16384)
        source=ItemsSource(example(40))
        snapshot=snapshot_source(source,action=NS(action_id='literal-pending'),store=store,bounds=bounds, policy=_policy(store))
        services=services_for(store,bounds,snapshot,literal_reference(source,bounds))
        split=plan_source_splits(snapshot,source,target_partitions=1,bounds=bounds, required_domain='literal-domain')[0]
        reader=open_source_reader(snapshot,split,cursor=None,services=services, register_opening=register_opening)
        first=reader.next_record().record
        cursor=reader.snapshot()  # No downstream acknowledgement happened.
        assert len(cursor.pending_refs)==1
        reader.close()
        resumed=open_source_reader(snapshot,split,cursor=cursor,services=services, register_opening=register_opening)
        try:
            replay=resumed.next_record().record
            assert replay.record_id==first.record_id and replay.sequence==first.sequence
            assert thaw_record_value(replay.inline)==source.items[0]
            assert read_all(resumed)==list(source.items[1:])
        finally:resumed.close()
        assert resumed.retained_bytes==0


def test_small_public_input_keeps_legacy_source_without_data_artifacts(tmp_path):
    from demiflow import data
    source=data.from_items([{'typed':(b'raw',-0.0)}])._source
    with store_fixture(tmp_path) as (_,store,_):
        before=set(store._objects.iterdir())
        snapshot=snapshot_source(source,action=NS(action_id='literal-small-public'),store=store,bounds=store._bounds, policy=_policy(store))
        assert literal_reference(source,store._bounds) is None and snapshot.manifest_ref is None
        assert set(store._objects.iterdir())==before


def test_legacy_large_program_and_source_carriers_remain_readable(tmp_path,monkeypatch):
    from demiflow import data
    import demiflow.execution.sources.literal_source as literal
    source=data.from_items(list(example()))._source
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_state_bytes=2*1024**2,max_row_bytes=8192,max_batch_bytes=16384)
        pin=_code_identity_from_value('source',source)
        # Produce the unchanged original program/snapshot carriers with the
        # former selection rule, then restore the new rule before loading.
        with monkeypatch.context() as patch:
            patch.setattr(literal,'literal_reference',lambda *_a:None)
            declaration=ProgramDeclaration('b'*64,None,source,None,pin)
            ref=_stage_one_program(declaration,store=store,bounds=bounds)
            snapshot=snapshot_source(source,action=NS(action_id='literal-legacy'),store=store,bounds=bounds, policy=_policy(store))
        assert snapshot.manifest_ref is None and literal_reference(source,bounds) is not None
        loaded=verify_dataflow_program(ref,expected_pin=pin,store=store,bounds=bounds,
            loading_bytes=bounds.max_resident_bytes,
            deadline=time.monotonic()+bounds.timeout_ms/1000)
        services=services_for(store,bounds,snapshot,loaded.value)
        split=plan_source_splits(snapshot,source,target_partitions=1,bounds=bounds, required_domain='literal-domain')[0]
        reader=open_source_reader(snapshot,split,cursor=None,services=services, register_opening=register_opening)
        try:
            assert reader._literal_rows is None
            assert read_all(reader)==list(example())
        finally:reader.close()


def test_literal_leaf_is_authenticated_before_first_row(tmp_path):
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.storage.segments import segment_refs
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_state_bytes=4096,max_row_bytes=8192,max_batch_bytes=16384)
        source=ItemsSource(example(40))
        snapshot=snapshot_source(source,action=NS(action_id='literal-corrupt'),store=store,bounds=bounds, policy=_policy(store))
        manifest=json.loads(b''.join(store.read(snapshot.manifest_ref,max_bytes=bounds.max_control_bytes)))
        root=ArtifactRef(**manifest['data_ref'])
        leaf=next(segment_refs(store,root,bounds))
        path=store._objects/leaf.key
        damaged=bytearray(path.read_bytes());damaged[-3]^=1;path.write_bytes(damaged)
        services=services_for(store,bounds,snapshot,literal_reference(source,bounds))
        split=plan_source_splits(snapshot,source,target_partitions=1,bounds=bounds, required_domain='literal-domain')[0]
        reader=open_source_reader(snapshot,split,cursor=None,services=services, register_opening=register_opening)
        with pytest.raises(DataflowError,match='artifact bytes do not match its reference'):
            reader.next_record()
        assert reader._next_sequence==0 and reader.retained_bytes==0
        reader.close()


def test_literal_root_authentication_failure_releases_manifest_workspace(tmp_path):
    from demiflow.execution.storage.streams import read_document
    from test_runtime_v3_finite_reader_credit import HeldState
    with store_fixture(tmp_path) as (_,store,_):
        bounds=replace(store._bounds,max_resident_bytes=256*1024,max_control_bytes=4096,
            max_state_bytes=4096,max_row_bytes=8192,max_batch_bytes=16384)
        source=ItemsSource(example(40))
        snapshot=snapshot_source(source,action=NS(action_id='literal-root-credit'),store=store,bounds=bounds, policy=_policy(store))
        services=services_for(store,bounds,snapshot,literal_reference(source,bounds))
        split=plan_source_splits(snapshot,source,target_partitions=1,bounds=bounds, required_domain='literal-domain')[0]
        reader=open_source_reader(snapshot,split,cursor=None,services=services, register_opening=register_opening)
        runner=WorkerGraphRunner.__new__(WorkerGraphRunner)
        held=HeldState();runner.e=NS(_readers={'source':reader},_kernels={'held':held})
        runner._source_readers=dict(runner.e._readers)  # 09's original source set
        runner._queue=__import__('collections').deque()
        runner.services,runner.bounds=services,bounds
        runner._condition=threading.Condition();runner._wake_generation=0
        runner._peer=PeerBuffers(bounds=bounds,serve=False);runner._finite_input=None
        runner._checkpoint_metadata_bytes=0
        from demiflow.execution.worker.frame_workspace import FrameWorkspace
        runner.e._frame_workspace=FrameWorkspace(bounds.max_resident_bytes, lambda _: None)
        account=partial(runner.e._frame_workspace.account_native,bounds=bounds)
        runner._peer.bind_native_accounting(account,bounds=bounds)
        for source_reader in runner._source_readers.values():
            source_reader.bind_native_accounting(account,bounds=bounds)
        original_metadata=runner.e._frame_workspace.native_bytes
        observed=[]
        def shared(function,*args,**kwargs):
            if function is read_document and args[0]!=snapshot.manifest_ref:
                observed.append(reader.retained_bytes)
                held.retain(bounds.max_resident_bytes-original_metadata-32)
            return runner._frame_call(function,*args,**kwargs)
        reader.bind_frame_call(shared)
        try:
            with runner.e._frame_workspace.business_scope():
                with pytest.raises(DataflowError) as denied:
                    reader.next_record()
                assert denied.value.code in {'BUDGET_EXCEEDED', 'CAPACITY_PENDING'}
            assert observed and observed[0]>0
            assert reader.retained_bytes==0
        finally:
            held.value=None
            reader.close()
            runner._peer.close()
