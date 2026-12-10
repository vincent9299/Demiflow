"""Registered local candidates use original Worker RPC, SQLite P and real files."""
from contextlib import contextmanager
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactCommand, WorkerAssignment
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import operator_candidate_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.staging import StagingLease, staging_paths
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_checkpoint_capture_registration import _amounts
from test_checkpoint_plan_storage import pure
from _operator_ledger_fixture import prepared
from test_operator_checkpoint_journal import participants, persist, saved_value


class WireLoopback:
    def __init__(self, store, service, bounds):
        self.store, self.service, self.bounds = store, service, bounds
        self.frames = []

    def request(self, event, *, deadline_ms):
        raw = encode_wire(event, type_name='WorkerEvent', bounds=self.bounds)
        self.frames.append(json.loads(raw)['schema'])
        event = decode_wire(raw, type_name='WorkerEvent', bounds=self.bounds)
        assert self.service._control_ingress.admit_event(event)
        reply = self.service.dispatch_reply(event)
        received = decode_wire(encode_wire(reply, type_name='ControlReply', bounds=self.bounds),
                               type_name='ControlReply', bounds=self.bounds)
        self.service.acknowledge_inline_reply(event)
        return received


@contextmanager
def worker_store(tmp_path, *, kind='transform', dataset=None, preparation=None, register_peers=True):
    dataset = data.range(3).map(pure, concurrency=1, node_concurrency=1) if dataset is None else dataset
    with prepared(tmp_path, dataset, **(preparation or {})) as (execution, _):
        ledger, members = participants(execution, declare_only=not register_peers)
        candidate, work = members[kind]
        if not register_peers:
            ledger.register(candidate, work=work)
        service = execution._services.journal_service
        lease = service._leases[candidate['origin']['allocation_id']]
        stages = tuple(stage for stage in execution._physical.stages if stage.stage_id == work.stage_id)
        run = execution._action.context
        assignment = WorkerAssignment('demiflow.dataflow_assignment.v3', run.ref.run_id, ledger.action_id,
            run.attempt, run.fence, execution._physical.plan_id, execution._physical.plan_revision, lease,
            execution._sealed, stages, (), (), (), (), execution._bounds)
        transport = WireLoopback(execution._store, service, execution._bounds)
        client = WorkerJournalClient(transport=transport, lease=lease, bounds=execution._bounds,
                                     action_id=ledger.action_id, assignment=assignment)
        client._grant_doc = dict(run_id=run.ref.run_id, attempt=run.attempt, fence=run.fence,
            scope_id='test-scope', controller_epoch=run.attempt, plan_revision=execution._physical.plan_revision)
        view = client.bind_work(work, assignment_epoch=1)
        original = execution._store.with_journal(view)
        store = original.scoped(None, bounds=execution._bounds,
            operator_candidate_id=operator_candidate_id(candidate, bounds=execution._bounds))
        try:
            yield execution, ledger, candidate, work, view, store, transport
        finally:
            store.close(); original.close()


def test_real_candidate_storage_borrows_p_without_creating_a_cut(tmp_path):
    with worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        before, amounts = _amounts(ledger.journal)
        plan = identity(['checkpoint-plan-reservation-v1', ledger.run['run_id'], ledger.action_id,
                         execution._physical.plan_id])
        ref = store.put(iter((b'original local saved image',)), max_bytes=256, media_type='application/octet-stream')
        assert _amounts(ledger.journal)[0] == before
        assert _amounts(ledger.journal)[1][plan] == amounts[plan] - ref.size_bytes
        assert ref == store.put(iter((b'original local saved image',)), max_bytes=256,
                               media_type='application/octet-stream')
        assert _amounts(ledger.journal)[0] == before
        assert set(wire.frames) == {'demiflow.runtime_wire.v15'}
        from demiflow.execution.journal.chunk_gc import require_unowned
        from demiflow.execution.journal.operator_storage import material_roots
        assert any(value['reference']['digest'] == ref.digest for value in material_roots(
            ledger.journal, max_document_bytes=execution._bounds.max_control_bytes))
        with ledger.journal._connection() as db:
            with pytest.raises(DataflowError, match='original owner'):
                require_unowned(db, ref.store_id, ref.digest)
            assert not db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_cut_key IS NOT NULL').fetchone()
            assert not db.execute('SELECT 1 FROM runtime_dataflow_staging WHERE operator_candidate_id IS NOT NULL '
                                  'AND (checkpoint_cut_key IS NOT NULL OR checkpoint_capture_id IS NOT NULL)').fetchone()
        candidate_id, _, _ = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(candidate_id)
        ledger.finish(candidate_id)
        with pytest.raises(DataflowError, match='FENCED'):
            store.put(iter((b'cannot save after confirmation',)), max_bytes=256, media_type='application/octet-stream')
        from demiflow.execution.storage.gc import collect_published_orphans
        store.close(); execution._store.close()
        before_gc = _amounts(ledger.journal)[1][plan]
        result = collect_published_orphans(execution._action, bounds=execution._bounds)
        assert result['blocked'] is None and result['removed'] >= 1
        assert not execution._store.inspect(ref)
        assert _amounts(ledger.journal)[1][plan] == before_gc + ref.size_bytes


def test_inflight_staging_prevents_saved_and_preserves_exact_cleanup(tmp_path):
    with worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        candidate_id = operator_candidate_id(candidate, bounds=execution._bounds)
        operation = identity('local physical scratch')
        owner, pending = staging_paths(store.root, store.store_id, operation)
        held = StagingLease.create(owner)
        command = ArtifactCommand(operation, 'begin_staging', None, store.store_id, 256,
                                  operator_candidate_id=candidate_id)
        before = _amounts(ledger.journal)[0]
        try:
            assert client.artifact(command).charged_bytes == 256
            with pytest.raises(DataflowError, match='unsettled original physical staging'):
                persist(execution, ledger, saved_value(candidate))
            after_material = _amounts(ledger.journal)[0]
            with pytest.raises(DataflowError, match='another original operator candidate'):
                client.artifact(replace(command, operation_id=identity('wrong cleanup'),
                    kind='release_staging', owner=operation, size_bytes=0, operator_candidate_id=None))
            assert _amounts(ledger.journal)[0] == after_material
            pending.unlink(missing_ok=True)
            assert client.artifact(replace(command, operation_id=identity('correct cleanup'),
                kind='release_staging', owner=operation, size_bytes=0)).charged_bytes == 0
            assert _amounts(ledger.journal)[0] == after_material
            candidate_id, _, _ = persist(execution, ledger, saved_value(candidate))
            assert ledger.confirm(candidate_id)
        finally:
            pending.unlink(missing_ok=True)
            held.remove(); held.close()


def test_candidate_staging_has_explicit_wire_and_cannot_borrow_chunk_or_cut():
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    command = ArtifactCommand('a'*64, 'begin_staging', None, 'store', 10, operator_candidate_id='b'*64)
    raw = encode_wire(command, type_name='ArtifactCommand', bounds=bounds)
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v15'
    assert decode_wire(raw, type_name='ArtifactCommand', bounds=bounds) == command
    frame['schema'] = 'demiflow.runtime_wire.v14'
    with pytest.raises(DataflowError, match='unsupported wire schema'):
        decode_wire(json.dumps(frame).encode(), type_name='ArtifactCommand', bounds=bounds)
    for changed in [dict(allocation_scope_id='c'*64), dict(checkpoint_id='cut', checkpoint_capture_id='c'*64),
                    dict(kind='pin')]:
        with pytest.raises(DataflowError, match='original registered candidate'):
            replace(command, **changed)


@contextmanager
def online_worker_store(tmp_path):
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from test_host_domain_proofs import declaration
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        with worker_store(tmp_path) as values:
            yield values


def test_online_gc_requires_retired_writer_owner_release_and_actual_reader_exit(tmp_path):
    from demiflow.execution.storage.operator_gc import collect_retired_operator_material
    with online_worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        raw = b'protected-reader' * (1 << 17)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        collect = lambda: collect_retired_operator_material(execution._action, bounds=execution._bounds)
        assert collect()['removed'] == 0  # Actual writer still owns the saved file.
        cid, head, _ = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(cid)
        assert collect()['removed'] == 0  # Confirmation has not finished the custody handoff.
        ledger.finish(cid)
        execution._store.retain(ref, owner='original-test-reader')
        assert collect()['removed'] == 0
        reader = store.read(ref, max_bytes=ref.size_bytes)
        try:
            assert next(reader)
            execution._store.release(ref, owner='original-test-reader')
            blocked = collect()
            assert blocked['blocked'] and blocked['removed'] == 0 and store.inspect(ref)
        finally:
            reader.close()
        plan = identity(['checkpoint-plan-reservation-v1', ledger.run['run_id'], ledger.action_id,
                         execution._physical.plan_id])
        before = _amounts(ledger.journal)[1][plan]
        result = collect()
        assert result['blocked'] is None and result['bytes'] == ref.size_bytes
        assert result['removed'] == 1 and not store.inspect(ref) and store.inspect(head)
        assert _amounts(ledger.journal)[1][plan] == before + ref.size_bytes
        assert collect()['removed'] == 0
        with ledger.journal._connection() as db:
            assert db.execute("SELECT mode,allocation_scope_id,root_revision,status "
                "FROM runtime_dataflow_gc").fetchall() == [('operator_object', None, None, 'done')]


@pytest.mark.parametrize('point', [
    'after_prepare', 'after_rename', 'after_quarantine', 'after_unlink', 'after_refund'])
def test_online_gc_reconciles_original_intent_and_returns_capacity_once(tmp_path, monkeypatch, point):
    from demiflow.execution.storage import gc
    from demiflow.execution.storage.operator_gc import collect_retired_operator_material
    with online_worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        ref = store.put(iter((b'original allocation',)), max_bytes=256, media_type='application/octet-stream')
        cid, head, _ = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(cid)
        ledger.finish(cid)
        plan = identity(['checkpoint-plan-reservation-v1', ledger.run['run_id'], ledger.action_id,
                         execution._physical.plan_id])
        before = _amounts(ledger.journal)[1][plan]
        observed = []
        def interrupt(actual):
            if actual == point:
                observed.append(actual)
                raise RuntimeError('interrupt original physical collector')
        with monkeypatch.context() as fault:
            fault.setattr(gc, '_fault', interrupt)
            first = collect_retired_operator_material(execution._action, bounds=execution._bounds)
            assert first['blocked'] and observed == [point]
        result = collect_retired_operator_material(execution._action, bounds=execution._bounds)
        assert result['blocked'] is None
        assert not store.inspect(ref) and store.inspect(head)
        assert _amounts(ledger.journal)[1][plan] == before + ref.size_bytes
        assert collect_retired_operator_material(execution._action, bounds=execution._bounds)['bytes'] == 0
        with ledger.journal._connection() as db:
            assert db.execute("SELECT status FROM runtime_dataflow_gc WHERE mode='operator_object'").fetchall() == [('done',)]


def test_compaction_preserves_unresolved_physical_charge_and_current_head(tmp_path, monkeypatch):
    import time
    from demiflow.execution.storage import gc
    from demiflow.execution.storage.operator_gc import collect_retired_operator_material
    with online_worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        ref = store.put(iter((b'old independent bytes',)), max_bytes=256, media_type='application/octet-stream')
        legacy = execution._store.put(iter((b'ordinary original bytes',)), max_bytes=256,
                                      media_type='application/octet-stream')
        cid, _, _ = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(cid)
        ledger.finish(cid)
        following = dict(candidate, version=2, expected_version=1)
        ledger.register(following, work=work)
        next_id, head, _ = persist(execution, ledger, saved_value(following))
        assert ledger.confirm(next_id)
        ledger.finish(next_id)
        with ledger.journal._connection() as db:
            charge, = db.execute('SELECT charge_id FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                                 (ref.store_id, ref.digest)).fetchone()
        first = ledger.compact_retired_metadata(deadline=time.monotonic() + 10)
        assert first['closures'] == 1 and first['staging'] == 0
        def interrupt(point):
            if point == 'after_unlink':
                raise OSError('original unlink reply lost')
        with monkeypatch.context() as fault:
            fault.setattr(gc, '_fault', interrupt)
            collected = collect_retired_operator_material(execution._action, bounds=execution._bounds)
            assert collected['blocked'] and collected['bytes'] == 0
        assert ledger.compact_retired_metadata(deadline=time.monotonic() + 10)['staging'] == 0
        with ledger.journal._connection() as db:
            assert db.execute('SELECT amount FROM runtime_reservations WHERE reservation_id=?',
                              (charge,)).fetchone() == (ref.size_bytes,)
            assert db.execute('SELECT operator_writer_retired FROM runtime_dataflow_staging WHERE reservation_id=?',
                              (charge,)).fetchone() == (1,)
        # Startup recovery reads the same charge/action and authenticated seal;
        # it has no active execution bounds or replacement GC identity.
        recovered = gc.recover_published_gc(ledger.journal, ledger.fence, deadline=time.monotonic() + 10)
        assert recovered['blocked'] is None and recovered['bytes'] == ref.size_bytes
        before = _amounts(ledger.journal)
        result = ledger.compact_retired_metadata(deadline=time.monotonic() + 10)
        assert result == dict(closures=0, staging=1, gc=1)
        assert _amounts(ledger.journal)[0] == before[0]
        assert store.inspect(head) and store.inspect(legacy) and not store.inspect(ref)
        with ledger.journal._connection() as db:
            assert not db.execute('SELECT 1 FROM runtime_dataflow_staging WHERE reservation_id=?', (charge,)).fetchone()
            assert not db.execute('SELECT 1 FROM runtime_dataflow_gc WHERE charge_id=?', (charge,)).fetchone()
        with pytest.raises(DataflowError, match='no original candidate'):
            ledger.confirm(cid)
