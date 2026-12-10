"""Actual files and original transactions; worker activation remains a separate gate."""
from contextlib import contextmanager
from dataclasses import replace
import json

import pytest

from demiflow.execution.contracts.dataflow import (ArtifactCommand, ArtifactRef, WorkChunk, WorkCompletion,
    SourceCursor, PartitionWork, WorkerLease, WORK_CHUNK_MEDIA, WORK_COMPLETION_MEDIA)
from demiflow.execution.contracts.dataflow_codec import (encode_wire, compute_chunk_work_id, compute_participant_id)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.staging import StagingLease, staging_paths, apply_artifact_command
from demiflow.execution.storage.segments import SegmentForest, block_totals
from demiflow.execution.storage.gc import material_closure_members
from test_chunk_scope_accounting import original_source, amounts
from test_module_14_runtime_fixture import record


def command(execution, binding, scope, kind, ref, owner, *, transfer=None):
    value = ArtifactCommand(identity([kind, scope, owner, ref.digest if ref else None, transfer]),
        kind, ref, owner, 0, allocation_scope_id=scope, transfer_operation_id=transfer)
    return apply_artifact_command(execution._action, value, bounds=execution._bounds, binding=binding), value


def assign_object(execution, binding, scope, proposal, ref, *, birth="original"):
    """Real dedup publication into the original producer's registered scope."""
    store, action = execution.services.store, execution._action
    reservation = identity(['scope-owned-publication', scope, binding[2], ref.digest, birth])
    owner, pending = staging_paths(store.root, store.store_id, reservation)
    lease = StagingLease.create(owner)
    try:
        begin = ArtifactCommand(reservation, 'begin_staging', None, store.store_id, max(1, ref.size_bytes),
                                 allocation_scope_id=scope, scope_proposal=proposal)
        apply_artifact_command(action, begin, bounds=execution._bounds, binding=binding)
        for kind in ('prepare_staging', 'settle_staging'):
            call = ArtifactCommand(identity([reservation, kind]), kind, ref, reservation, ref.size_bytes,
                                   allocation_scope_id=scope)
            apply_artifact_command(action, call, bounds=execution._bounds, binding=binding)
    finally:
        pending.unlink(missing_ok=True)
        lease.remove()
        lease.close()


def source_ready(execution, binding, scope, proposal, cp):
    from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE
    store, bounds = execution.services.store, execution._bounds
    frame = encode_frame(record({'id': 0}, bounds), bounds)
    leaf = store.put(iter([frame]), max_bytes=len(frame), media_type=RECORD_FRAMES_MEDIA_TYPE)
    forest = SegmentForest(store, bounds)
    forest.append(leaf, rows=1)
    root = forest.seal()
    count, size = block_totals(store, root, bounds)
    start = SourceCursor(**{**proposal['start'], 'pending_refs': ()})
    chunk = WorkChunk('demiflow.work_chunk.v1', cp.domain_id, 0, 0, root, start,
                      replace(start, offset={'next': 1}, next_sequence=1), count, size, False)
    raw = encode_wire(chunk, type_name='WorkChunk', bounds=bounds)
    descriptor = store.put(iter([raw]), max_bytes=len(raw), media_type=WORK_CHUNK_MEDIA)
    for part in material_closure_members(execution._action.context, bounds, (descriptor,)):
        assign_object(execution, binding, scope, proposal, part)
    owner = identity(['work-completion-owner-v1', execution._action.context.ref.run_id,
                      execution._action.action_id, *binding[:4]])
    return chunk, descriptor, owner


def test_source_ready_is_full_original_custody_and_retirement_keeps_future_stages(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, cp):
        chunk, ref, owner = source_ready(ex, binding, scope, proposal, cp)
        before = amounts(ex, scope)[0]
        # Receipt alone cannot create ready; the actual source must complete it.
        with pytest.raises(DataflowError, match='actual source'):
            command(ex, None, scope, 'retain_closure', ref, 'receiver-before-ready')
        assert amounts(ex, scope)[1][2] == 'building'
        assert command(ex, binding, scope, 'retain_closure', ref, owner)[0].present is True
        assert amounts(ex, scope)[1][2] == 'sealed'
        with pytest.raises(DataflowError, match='final-root takeover'):
            command(ex, binding, scope, 'retire_scope', None, owner, transfer='f'*64)
        _, received = command(ex, None, scope, 'retain_closure', ref, 'actual-receiver')
        command(ex, binding, scope, 'retire_scope', None, owner, transfer=received.operation_id)
        command(ex, binding, scope, 'retire_scope', None, owner, transfer=received.operation_id)
        assert amounts(ex, scope)[0] == before  # No physical refund from a receipt.
        assert amounts(ex, scope)[1][2] == 'sealed'
        assert sorted(x[0] for x in amounts(ex, scope)[2]).count('unassigned') == len(ex._physical.stages)-1
        with pytest.raises(DataflowError, match='already retired'):
            assign_object(ex, binding, scope, proposal, ref, birth='after-retirement')
        assert ex._action.context.journal.settled_artifact_scopes(ex._action.context.fence, ex._action.action_id) == ((), None)


@contextmanager
def closed_scope(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, cp):
        chunk, source_ref, source_owner = source_ready(ex, binding, scope, proposal, cp)
        command(ex, binding, scope, 'retain_closure', source_ref, source_owner)
        receivers = []
        _, receipt = command(ex, None, scope, 'retain_closure', source_ref, 'receiver-source')
        receivers.append((source_ref, 'receiver-source'))
        command(ex, binding, scope, 'retire_scope', None, source_owner, transfer=receipt.operation_id)
        p, action = ex._physical, ex._action
        source_stage = next(stage for stage in p.stages if ex._graph.sources[0] in stage.occurrences)
        for i, stage in enumerate(p.stages):
            if stage is source_stage:
                continue
            work_id = compute_chunk_work_id(action.action_id, p.plan_revision, stage.stage_id, stage.partitions[0],
                                           cp.domain_id, 0, 0)
            work = PartitionWork('demiflow.partition_work.v1', work_id, stage.stage_id, stage.partitions[0], (),
                                 (chunk.input_ref,), chunk)
            lease = WorkerLease('downstream-'+str(i), 'boot-'+str(i), stage.stage_id, stage.partitions,
                                 'local', 'endpoint-'+str(i), ex._sealed.code_pin_ref, 2**62)
            service = ex.services.journal_service
            service.register_worker(lease, stage.occurrences, work=work, assignment_epoch=1)
            current = (lease.allocation_id, lease.boot_id, work_id, 1, service._worker_binding(lease.allocation_id)['revision'])
            value = WorkCompletion('demiflow.work_completion.v1', action.context.ref.run_id, action.action_id,
                action.context.attempt, action.context.fence, p.plan_id, p.plan_revision, stage.stage_id,
                stage.partitions[0], work_id, compute_participant_id(stage.stage_id, stage.partitions[0], work_id=work_id),
                *current[:2], 1, (), {}, {'output': dict(kind='chunk_output', root_ref=chunk.input_ref,
                rows=chunk.row_count, encoded_bytes=chunk.encoded_bytes, domain_id=cp.domain_id,
                split_ordinal=0, chunk_ordinal=0)}, (), (), {}, 'chunk_exhausted', chunk)
            raw = encode_wire(value, type_name='WorkCompletion', bounds=ex._bounds)
            ref = ex.services.store.put(iter([raw]), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
            assign_object(ex, current, scope, proposal, ref)
            owner = identity(['work-completion-owner-v1', action.context.ref.run_id, action.action_id, *current[:4]])
            command(ex, current, scope, 'retain_closure', ref, owner)
            receiver = 'receiver-'+str(i)
            _, receipt = command(ex, None, scope, 'retain_closure', ref, receiver)
            receivers.append((ref, receiver))
            command(ex, current, scope, 'retire_scope', None, owner, transfer=receipt.operation_id)
        assert amounts(ex, scope)[1][1:] == (0, 'closed')
        yield ex, scope, receivers


@contextmanager
def original_collector(execution, item):
    from demiflow.execution.storage import gc
    from demiflow.execution.storage.lease import collector_domain
    run = execution._action.context
    deadline = gc._maintenance_deadline(run, execution._bounds)
    assert deadline is not None
    with collector_domain(run.journal, store_id=item['store_id'], bounds=execution._bounds,
                          deadline=deadline, allocation_scope_id=item['allocation_scope_id']) as (view, binding, host):
        with view.file_slots(3):
            yield binding, host, deadline


def test_actual_closed_scope_retains_receivers_and_gc_uses_original_charge(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc
    from demiflow.execution.storage.lease import object_lease_proof
    from demiflow.execution.journal.run_reader import gc_object_page
    with closed_scope(tmp_path, monkeypatch) as (ex, scope, receivers):
        run = ex._action.context
        assert gc_object_page(run.journal, after=('', ''), mode='chunk_object', action_id=ex._action.action_id) == []
        for ref, owner in receivers:
            command(ex, None, scope, 'release_closure', ref, owner)
        rows = gc_object_page(run.journal, after=('', ''), mode='chunk_object', action_id=ex._action.action_id)
        assert rows and all(set(row) == {'store_id','digest','bytes','charge_id','mode','allocation_scope_id','root_revision'} for row in rows)
        item = rows[0]
        before = run.journal.storage_usage()
        target = run.directory / '.dataflow-store' / item['store_id'] / 'objects' / item['digest']
        with original_collector(ex, item) as (binding, host, deadline), \
                gc._chunk_object(run.journal, item, path=target, binding=binding) as lease:
            proof = object_lease_proof(lease, binding=binding, creator_host=host)
            with pytest.raises(DataflowError, match='closed revision'):
                run.journal.prepare_dataflow_gc(run.fence, store_id=item['store_id'], digest=item['digest'],
                    size=item['bytes'], charge_id=item['charge_id'], inode=lease.inode, mode='chunk_object',
                    allocation_scope_id=scope, root_revision=item['root_revision']+1, physical_proof=proof)
            gc_id = run.journal.prepare_dataflow_gc(run.fence, store_id=item['store_id'], digest=item['digest'],
                size=item['bytes'], charge_id=item['charge_id'], inode=lease.inode, mode='chunk_object',
                allocation_scope_id=scope, root_revision=item['root_revision'], physical_proof=proof)
            pending, = run.journal.dataflow_gc_intents(mode='chunk_object', action_id=ex._action.action_id)
            assert pending['gc_id'] == gc_id and not run.journal.pending_dataflow_gc(mode='run_exclusive')
            assert run.journal.pending_dataflow_gc(mode='chunk_object')
            gc._reconcile(run.journal, run.fence, pending, object_lease=lease,
                          deadline=deadline, bounds=ex._bounds)
        assert run.journal.storage_usage() == before - item['bytes']
        assert run.journal.finish_dataflow_gc(run.fence, gc_id, physical_proof=proof) == 0
        assert not target.exists()


@pytest.mark.parametrize('fault', ['after_rename', 'after_quarantine', 'after_unlink'])
def test_original_tombstone_survives_physical_crash_without_double_refund(tmp_path, monkeypatch, fault):
    from demiflow.execution.storage import gc
    from demiflow.execution.storage.lease import object_lease_proof
    from demiflow.execution.journal.run_reader import gc_object_page
    with closed_scope(tmp_path, monkeypatch) as (ex, scope, receivers):
        run = ex._action.context
        for ref, owner in receivers:
            command(ex, None, scope, 'release_closure', ref, owner)
        item = gc_object_page(run.journal, after=('', ''), mode='chunk_object', action_id=ex._action.action_id)[0]
        before = run.journal.storage_usage()
        target = run.directory / '.dataflow-store' / item['store_id'] / 'objects' / item['digest']
        with original_collector(ex, item) as (binding, host, deadline), \
                gc._chunk_object(run.journal, item, path=target, binding=binding) as lease:
            proof = object_lease_proof(lease, binding=binding, creator_host=host)
            gc_id = run.journal.prepare_dataflow_gc(run.fence, store_id=item['store_id'], digest=item['digest'],
                size=item['bytes'], charge_id=item['charge_id'], inode=lease.inode, mode='chunk_object',
                allocation_scope_id=scope, root_revision=item['root_revision'], physical_proof=proof)
            pending, = run.journal.dataflow_gc_intents(mode='chunk_object', action_id=ex._action.action_id)
            def crash(point):
                if point == fault:
                    raise OSError('physical crash: ' + fault)
            with monkeypatch.context() as patch:
                patch.setattr(gc, '_fault', crash)
                with pytest.raises(OSError, match='physical crash'):
                    gc._reconcile(run.journal, run.fence, pending, object_lease=lease,
                                  deadline=deadline, bounds=ex._bounds)
        assert run.journal.storage_usage() == before
        pending, = run.journal.dataflow_gc_intents(mode='chunk_object', action_id=ex._action.action_id)
        if fault == 'after_unlink':
            # The journal transaction itself acquires the original root SH.
            # A missing provider witness still cannot turn absence into a refund.
            with pytest.raises(DataflowError, match='physical proof'):
                run.journal.finish_dataflow_gc(run.fence, gc_id, physical_proof=None)
        gc._reconcile(run.journal, run.fence, pending,
                      deadline=gc._maintenance_deadline(run, ex._bounds))
        assert run.journal.storage_usage() == before - item['bytes']
        assert not run.journal.pending_dataflow_gc(mode='chunk_object')
        assert run.journal.finish_dataflow_gc(run.fence, gc_id, physical_proof=proof) == 0


def test_live_reader_pending_publication_and_late_pin_block_original_gc(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc
    from demiflow.execution.storage.lease import object_lease_proof
    from demiflow.execution.journal.run_reader import gc_object_page
    with closed_scope(tmp_path, monkeypatch) as (ex, scope, receivers):
        run, store = ex._action.context, ex.services.store
        for ref, owner in receivers:
            command(ex, None, scope, 'release_closure', ref, owner)
        item = gc_object_page(run.journal, after=('', ''), mode='chunk_object', action_id=ex._action.action_id)[0]
        target = run.directory / '.dataflow-store' / item['store_id'] / 'objects' / item['digest']
        ref = ArtifactRef(item['digest'], item['bytes'], item['store_id'], item['digest'], 'application/octet-stream')
        before = run.journal.storage_usage()
        reader = store.read(ref, max_bytes=ref.size_bytes)
        try:
            assert next(reader)
            with pytest.raises(DataflowError, match='live physical lease'):
                with original_collector(ex, item) as (binding, host, deadline), \
                        gc._chunk_object(run.journal, item, path=target, binding=binding):
                    pytest.fail('Reader body still holds its actual object SH')
        finally:
            reader.close()
        assert run.journal.storage_usage() == before
        reservation = identity(['pending-other-publication', ref.digest])
        path, pending_path = staging_paths(store.root, store.store_id, reservation)
        staging = StagingLease.create(path)
        try:
            apply_artifact_command(ex._action, ArtifactCommand(reservation, 'begin_staging', None, store.store_id,
                max(1, ref.size_bytes)), bounds=ex._bounds)
            apply_artifact_command(ex._action, ArtifactCommand(identity([reservation,'prepare']), 'prepare_staging', ref,
                reservation, ref.size_bytes), bounds=ex._bounds)
            with original_collector(ex, item) as (binding, host, deadline), \
                gc._chunk_object(run.journal, item, path=target, binding=binding) as lease:
                proof = object_lease_proof(lease, binding=binding, creator_host=host)
                args = dict(store_id=item['store_id'], digest=item['digest'], size=item['bytes'],
                    charge_id=item['charge_id'], inode=lease.inode, mode='chunk_object',
                    allocation_scope_id=scope, root_revision=item['root_revision'], physical_proof=proof)
                with pytest.raises(DataflowError, match='pending publication'):
                    run.journal.prepare_dataflow_gc(run.fence, **args)
            # The publishing reader needs its real object SH; the tentative
            # collector releases EX before that read can actually finish.
            apply_artifact_command(ex._action, ArtifactCommand(identity([reservation,'settle']), 'settle_staging', ref,
                reservation, ref.size_bytes), bounds=ex._bounds)
            with original_collector(ex, item) as (binding, host, deadline), \
                gc._chunk_object(run.journal, item, path=target, binding=binding) as lease:
                args['inode'] = lease.inode
                args['physical_proof'] = object_lease_proof(lease, binding=binding, creator_host=host)
                gc_id = run.journal.prepare_dataflow_gc(run.fence, **args)
                with pytest.raises(DataflowError, match='reclamation claim'):
                    run.journal.bind_artifact_owner(run.fence, ref, owner='late-reader', operation_id='a'*64)
                assert run.journal.storage_usage() == before
                pending, = run.journal.dataflow_gc_intents(mode='chunk_object')
                gc._reconcile(run.journal, run.fence, pending, object_lease=lease,
                              deadline=deadline, bounds=ex._bounds)
            assert run.journal.storage_usage() == before - item['bytes']
        finally:
            pending_path.unlink(missing_ok=True)
            staging.remove()
            staging.close()


def test_typed_chunk_material_tracing_rejects_persisted_live_peer(tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_chunk_contract import chunk
    from test_transport_contracts import peer
    from demiflow.execution.contracts.transport import TransferBlock
    with store_fixture(tmp_path) as (run, store, port):
        transfer = TransferBlock('demiflow.transfer_block.v1', 'e'*64, 2, 64, None,
                                 peer(None, format='record_frames'))
        raw = encode_wire(chunk(input_ref=transfer, encoded_bytes=64), type_name='WorkChunk', bounds=port._bounds)
        ref = store.put(iter([raw]), max_bytes=len(raw), media_type=WORK_CHUNK_MEDIA)
        with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT') as failed:
            material_closure_members(run, port._bounds, (ref,))
        assert 'live peer' in str(failed.value.__cause__)


def test_old_gc_intent_read_defaults_to_original_mode_without_migration(tmp_path):
    import sqlite3
    from demiflow.execution.journal.run_journal import RunJournal
    tmp_path.mkdir(exist_ok=True)
    path = tmp_path / 'run.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE runtime_dataflow_gc (gc_id TEXT,store_id TEXT,digest TEXT,bytes INTEGER,'
                   'charge_id TEXT,device INTEGER,inode INTEGER,status TEXT)')
        db.execute('INSERT INTO runtime_dataflow_gc VALUES (?,?,?,?,?,?,?,?)',
                   ('g','local','d',1,'charge',2,3,'prepared'))
    original = path.read_bytes()
    journal = RunJournal(tmp_path)
    assert journal.pending_dataflow_gc(mode='run_exclusive')
    assert not journal.pending_dataflow_gc(mode='chunk_object')
    item, = journal.dataflow_gc_intents()
    assert item['mode'] == 'run_exclusive' and item['physical_proof'] is None
    assert journal.dataflow_gc_intents(mode='chunk_object', action_id='action') == []
    assert path.read_bytes() == original


def test_incomplete_producer_custody_retires_only_after_actual_original_process_exit(tmp_path, monkeypatch):
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.process_unit import ManagedProcessUnit
    from demiflow.resources.manager import ResourceManager, ManagerBounds
    from demiflow.resources.contracts import ResourceScope
    from test_u2_resources_local import context, plan_payload, sleep_argv, reconcile
    from demiflow.execution.journal import chunk_custody
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, cp):
        run = ex._action.context
        pool = LocalCapacityPool(tmp_path/'pool', capacity={'cpu_millis':1000, 'memory_bytes':1024**2})
        unit = ManagedProcessUnit(tmp_path/'units')
        provider = LocalResourceProvider(pool, unit)
        resources = RunResourceState(run.journal, claim_lease_ms=1)
        manager = ResourceManager(provider, resources, bounds=ManagerBounds(claim_lease_ms=1))
        resources.open_scope(run.fence, ResourceScope('scope-1', run.ref.run_id, {'provider':'local'}, run.fence,
            {'cpu_millis':1000,'memory_bytes':1024**2,'max_workers':1}))
        try:
            manager.apply(context(run,'source-start',0), plan_payload('scope-1',[binding[0]],sleep_argv(30),cpu=1,mem=1024))
            reconcile(manager, run)
            assert manager.get('scope-1')['allocations'][0]['phase'] == 'RUNNING'
            chunk, ref, owner = source_ready(ex, binding, scope, proposal, cp)
            # Both small fresh and inherited closures are now atomic. Force
            # this real multi-object closure through one-member pages to
            # exercise interrupted durable registration and physical cleanup.
            from demiflow.execution.journal import artifact_closures
            original = chunk_custody.complete
            def interrupted(*args, **kwargs):
                if kwargs.get('seal',True):
                    raise OSError('cut before complete custody')
                return original(*args, **kwargs)
            with monkeypatch.context() as fault:
                fault.setattr(artifact_closures, 'PAGE', 1)
                fault.setattr(chunk_custody,'complete',interrupted)
                with pytest.raises(DataflowError, match='typed closure') as failed:
                    command(ex,binding,scope,'retain_closure',ref,owner)
                assert failed.value.code == 'CORRUPT_ARTIFACT'
                assert isinstance(failed.value.__cause__, OSError)
                assert str(failed.value.__cause__) == 'cut before complete custody'
            with run.journal._connection() as db:
                assert db.execute("SELECT status FROM runtime_artifact_closures WHERE owner=?",(owner,)).fetchone() == ('registering',)
                count = db.execute('SELECT count(*) FROM runtime_artifact_closure_members WHERE owner=?',(owner,)).fetchone()[0]
            assert count > 0
            before = run.journal.storage_usage()
            with pytest.raises(DataflowError,match='physical cleanup'):
                command(ex,None,scope,'retire_scope',None,owner)
            manager.close(context(run,'source-stop',1), {'mode':'DRAINED','engine_receipt_ref':'original-closed',
                'terminate_deadline_ms':3000,'reason':'source aborted'})
            reconcile(manager, run)
            assert resources.confirmed_work_exit(run_id=run.ref.run_id,fence=run.fence,
                allocation_id=binding[0],boot_id=binding[1],registered_boot=binding[1])
            # Fault during member release leaves a resumable retirement, not an implicit empty root.
            release = run.journal.release_artifact_closure
            with monkeypatch.context() as fault:
                fault.setattr(run.journal,'release_artifact_closure',lambda *a,**kw: (_ for _ in ()).throw(OSError('retirement interrupted')))
                with pytest.raises(OSError,match='retirement interrupted'):
                    command(ex,None,scope,'retire_scope',None,owner)
            command(ex,None,scope,'retire_scope',None,owner)
            command(ex,None,scope,'retire_scope',None,owner)
            with run.journal._connection() as db:
                assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members WHERE owner=?',(owner,)).fetchone() == (0,)
                assert db.execute('SELECT status FROM runtime_artifact_scope_producers WHERE scope_id=? AND owner=?',
                    (scope,owner)).fetchone() == ('retired',)
            assert run.journal.storage_usage() == before
            # C5 must separately prove this building position is not needed by
            # recovery and has no future stage; actual source exit alone cannot.
            assert amounts(ex,scope)[1][2] == 'building'
            assert run.journal.settled_artifact_scopes(run.fence,ex._action.action_id) == ((),None)
        finally:
            for process in list(provider._spawned.values()):
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)


def test_small_source_custody_failure_rolls_back_registration_without_refunding(tmp_path, monkeypatch):
    from demiflow.execution.journal import chunk_custody
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, cp):
        chunk, ref, owner = source_ready(ex, binding, scope, proposal, cp)
        before = amounts(ex, scope)[0]
        run = ex._action.context
        tables = ('runtime_artifact_closures', 'runtime_artifact_closure_members',
                  'runtime_artifact_scope_producers', 'runtime_artifact_scope_roots', 'artifact_owner')
        with run.journal._connection() as db:
            original = {table: db.execute('SELECT * FROM '+table+' WHERE owner=?', (owner,)).fetchall()
                        for table in tables}
        complete = chunk_custody.complete
        with monkeypatch.context() as fault:
            def interrupted(*args, **kwargs):
                if kwargs.get('seal', True):
                    raise OSError('atomic source completion failed')
                return complete(*args, **kwargs)
            fault.setattr(chunk_custody, 'complete', interrupted)
            with pytest.raises(DataflowError, match='typed closure'):
                command(ex, binding, scope, 'retain_closure', ref, owner)
        with run.journal._connection() as db:
            for table in tables:
                assert db.execute('SELECT * FROM '+table+' WHERE owner=?', (owner,)).fetchall() == original[table]
        assert amounts(ex, scope)[0] == before
        assert amounts(ex, scope)[1][2] == 'building'
        assert command(ex, binding, scope, 'retain_closure', ref, owner)[0].present
        assert amounts(ex, scope)[0] == before
        assert amounts(ex, scope)[1][2] == 'sealed'
