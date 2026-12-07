"""Real transport writes retain deduplicated bytes until actual body release."""
from contextlib import closing
from dataclasses import replace
import json
import time

import pytest

from demiflow.execution.contracts.dataflow import ArtifactCommand
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.operator_gc import collect_retired_operator_material
from test_checkpoint_capture_registration import _amounts
from test_operator_checkpoint_journal import persist, saved_value
from test_operator_checkpoint_storage import online_worker_store


def test_local_collection_keeps_bytes_reused_by_an_original_ordinary_writer(tmp_path):
    from demiflow.execution.journal.operator_gc import require_candidate
    with online_worker_store(tmp_path) as (execution, ledger, candidate, work, client, saved_store, wire):
        raw = b'same bytes in an independent save and an ordinary write'
        ref = saved_store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        with closing(execution._store.with_journal(client)) as original:
            assert original.put(iter((raw,)), max_bytes=len(raw), media_type=ref.media_type) == ref
            cid, _, _ = persist(execution, ledger, saved_value(candidate))
            assert ledger.confirm(cid)
            ledger.finish(cid)
            before = _amounts(ledger.journal)
            result = collect_retired_operator_material(execution._action, bounds=execution._bounds,
                deadline=time.monotonic() + 10)
            assert result['removed'] == 0 and original.inspect(ref)
            assert _amounts(ledger.journal) == before
            with ledger.journal._connection() as db:
                charge, = db.execute('SELECT charge_id FROM runtime_dataflow_objects '
                    'WHERE store_id=? AND digest=?', (ref.store_id, ref.digest)).fetchone()
                with pytest.raises(DataflowError, match='ordinary publication alias'):
                    require_candidate(db, charge_id=charge, store_id=ref.store_id,
                        digest=ref.digest, action_id=ledger.action_id)


def test_transport_purpose_is_versioned_and_cannot_borrow_checkpoint_or_kernel_authority():
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    command = ArtifactCommand('a'*64, 'begin_staging', None, 'store', 32, operator_delivery_id='b'*64)
    raw = encode_wire(command, type_name='ArtifactCommand', bounds=bounds)
    assert decode_wire(raw, type_name='ArtifactCommand', bounds=bounds) == command
    value = json.loads(raw)
    assert value['schema'] == 'demiflow.runtime_wire.v17'
    value['schema'] = 'demiflow.runtime_wire.v16'
    with pytest.raises(DataflowError, match='unsupported wire schema'):
        decode_wire(json.dumps(value).encode(), type_name='ArtifactCommand', bounds=bounds)
    for changed in (dict(operator_candidate_id='c'*64), dict(allocation_scope_id='c'*64),
                    dict(checkpoint_id='cut', checkpoint_capture_id='c'*64), dict(kind='pin')):
        with pytest.raises(DataflowError, match='original independent staging purpose'):
            replace(command, **changed)


@pytest.mark.parametrize('deduplicated', [False, True])
def test_original_transport_blocks_gc_until_real_release_and_reader_exit(tmp_path, deduplicated):
    with online_worker_store(tmp_path) as (execution, ledger, candidate, work, client, saved_store, wire):
        raw = b'actual held transfer' * (1 << 16)
        delivery = identity(['original-transport', work.work_id])
        collect = lambda: collect_retired_operator_material(execution._action, bounds=execution._bounds)
        plan = identity(['checkpoint-plan-reservation-v1', ledger.run['run_id'], ledger.action_id,
                         execution._physical.plan_id])
        if deduplicated:
            saved_store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
        with closing(execution._store.with_journal(client)) as original:
            with closing(original.scoped(None, bounds=execution._bounds, operator_delivery_id=delivery)) as transport:
                ref = transport.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
                assert 'demiflow.runtime_wire.v17' in wire.frames
                cid, head, _ = persist(execution, ledger, saved_value(candidate))
                assert ledger.confirm(cid)
                ledger.finish(cid)
                assert collect()['removed'] == 0
                from demiflow.execution.journal.operator_storage import material_roots
                assert any(item['reference']['digest'] == ref.digest for item in material_roots(
                    ledger.journal, max_document_bytes=execution._bounds.max_control_bytes))
                origin = tuple(candidate['origin'][key] for key in
                               ('allocation_id', 'boot_id', 'work_id', 'assignment_epoch'))
                for changed in (dict(delivery_id='c'*64, origin=origin),
                                dict(delivery_id=delivery, origin=(*origin[:3], origin[3] + 1))):
                    with pytest.raises(DataflowError, match='original settled transport writer'):
                        ledger.retire_transport_material(ref, **changed)
                with pytest.raises(DataflowError, match='physical exit'):
                    ledger.retire_exited_transports(deadline=time.monotonic() + 5)
                assert collect()['removed'] == 0
                reader = original.read(ref, max_bytes=ref.size_bytes)
                try:
                    assert next(reader)
                    ledger.retire_transport_material(ref, delivery_id=delivery, origin=origin)
                    ledger.retire_transport_material(ref, delivery_id=delivery, origin=origin)
                    blocked = collect()
                    assert blocked['blocked'] and blocked['removed'] == 0 and original.inspect(ref)
                finally:
                    reader.close()
                before = _amounts(ledger.journal)
                result = collect()
                assert result['blocked'] is None and result['bytes'] == ref.size_bytes
                assert result['removed'] == 1 and not original.inspect(ref) and original.inspect(head)
                after = _amounts(ledger.journal)
                assert after[0] == before[0] - (0 if deduplicated else ref.size_bytes)
                assert after[1][plan] == before[1][plan] + (ref.size_bytes if deduplicated else 0)
                assert collect()['removed'] == 0
                compacted = ledger.compact_retired_metadata(deadline=time.monotonic() + 5)
                assert compacted['staging'] >= 1
                with ledger.journal._connection() as db:
                    assert not db.execute('SELECT 1 FROM runtime_dataflow_staging WHERE operator_delivery_id=?',
                                          (delivery,)).fetchone()


def test_settlement_waits_for_actual_object_lock_without_republishing(tmp_path, monkeypatch):
    from threading import Thread
    from demiflow.execution.storage.lease import ObjectFileLease
    from test_runtime_v3_artifact_accounting import store_fixture, consumed
    with store_fixture(tmp_path) as (run, store, port):
        original, settlements, releases = port.artifact, [], []
        def artifact(command):
            if command.kind != 'settle_staging':
                return original(command)
            settlements.append(command.operation_id)
            lease = ObjectFileLease(path=store._object_path(command.ref),
                expected_size=command.ref.size_bytes, exclusive=True)
            def release():
                time.sleep(.05)
                lease.close()
                releases.append(True)
            thread = Thread(target=release)
            thread.start()
            try:
                return original(command)
            finally:
                thread.join(timeout=5)
                assert not thread.is_alive()
        monkeypatch.setattr(port, 'artifact', artifact)
        slots = store.open_file_slots
        ref = store.put(iter((b'settled exactly once',)), max_bytes=64, media_type='application/octet-stream')
        assert releases == [True] and len(settlements) == 1
        assert consumed(run) == ref.size_bytes and store.open_file_slots == slots
        held = ObjectFileLease(path=store._object_path(ref), expected_size=ref.size_bytes, exclusive=True)
        try:
            with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
                store.inspect(ref, deadline=time.monotonic() + .02)
            assert store.open_file_slots == slots
        finally:
            held.close()
        assert store.inspect(ref)



def test_original_publication_waits_for_winning_gc_without_rewriting_staged_bytes(tmp_path, monkeypatch):
    from threading import Event, Thread
    from demiflow.execution.storage import gc
    from demiflow.execution.journal.run_journal import RunJournal
    with online_worker_store(tmp_path) as (execution, ledger, candidate, work, client, saved_store, wire):
        raw = b'original saved bytes reused by a later ordinary publication'
        ref = saved_store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        cid, _, _ = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(cid)
        ledger.finish(cid)
        claimed, release = Event(), Event()
        results, retries, prepares = [], [], []
        fault, prepare = gc._fault, RunJournal.prepare_dataflow_staging
        def pause(point):
            if point == 'after_prepare':
                claimed.set()
                assert release.wait(5), 'Original publication did not reach the pending GC claim'
            return fault(point)
        def observe(journal, fence, reservation, value, **kwargs):
            if value == ref:
                prepares.append(reservation)
            try:
                return prepare(journal, fence, reservation, value, **kwargs)
            except DataflowError as error:
                if error.code == 'CAPACITY_PENDING' and value == ref:
                    retries.append(reservation)
                    release.set()
                raise
        monkeypatch.setattr(gc, '_fault', pause)
        monkeypatch.setattr(RunJournal, 'prepare_dataflow_staging', observe)
        thread = Thread(target=lambda: results.append(collect_retired_operator_material(
            execution._action, bounds=execution._bounds, max_objects=1)))
        thread.start()
        try:
            assert claimed.wait(5)
            with closing(execution._store.with_journal(client)) as original:
                chunks = []
                def once():
                    chunks.append(True)
                    yield raw
                assert original.put(once(), max_bytes=len(raw), media_type=ref.media_type) == ref
                assert b''.join(original.read(ref, max_bytes=len(raw))) == raw
                assert chunks == [True] and retries and len(set(prepares)) == 1
        finally:
            release.set()
            thread.join(5)
            assert not thread.is_alive()
        assert results[0]['removed'] == 1 and results[0]['blocked'] is None
        with ledger.journal._connection() as db:
            assert not db.execute("SELECT 1 FROM runtime_dataflow_gc WHERE status!='done'").fetchone()
            assert db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                              (ref.store_id, ref.digest)).fetchone() == (len(raw),)


def test_same_logical_delivery_never_retires_another_original_writer(tmp_path):
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from test_operator_checkpoint_storage import WireLoopback
    with online_worker_store(tmp_path) as (execution, ledger, candidate, work, client, saved_store, wire):
        original_assignment = client._root._grant_assignment
        lease = replace(original_assignment.lease, allocation_id='second-writer', boot_id='second-boot')
        service = execution._services.journal_service
        stage = next(stage for stage in original_assignment.stages if stage.stage_id == work.stage_id)
        service.register_worker(lease, stage.occurrences, work=work, assignment_epoch=2)
        transport = WireLoopback(execution._store, service, execution._bounds)
        physical = WorkerJournalClient(transport=transport, lease=lease, bounds=execution._bounds,
            action_id=ledger.action_id, assignment=replace(original_assignment, lease=lease))
        physical._grant_doc = dict(client._root._grant_doc)
        second_client = physical.bind_work(work, assignment_epoch=2)
        origin = tuple(candidate['origin'][key] for key in
                       ('allocation_id', 'boot_id', 'work_id', 'assignment_epoch'))
        delivery, raw = identity('stable logical delivery'), b'same content, distinct physical writers'
        with closing(execution._store.with_journal(client)) as first:
            with closing(first.scoped(None, bounds=execution._bounds, operator_delivery_id=delivery)) as purpose:
                ref = purpose.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
            ledger.retire_transport_material(ref, delivery_id=delivery, origin=origin)
            # A stable logical ID may recur on a new assignment. Its exact
            # writer purpose must protect the shared bytes independently.
            with closing(execution._store.with_journal(second_client)) as second:
                with closing(second.scoped(None, bounds=execution._bounds, operator_delivery_id=delivery)) as purpose:
                    assert purpose.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE) == ref
                ledger.retire_transport_material(ref, delivery_id=delivery, origin=origin)
                assert collect_retired_operator_material(execution._action, bounds=execution._bounds)['removed'] == 0
                ledger.retire_transport_material(ref, delivery_id=delivery,
                    origin=(lease.allocation_id, lease.boot_id, work.work_id, 2))
                result = collect_retired_operator_material(execution._action, bounds=execution._bounds)
                assert result['blocked'] is None and result['removed'] == 1
