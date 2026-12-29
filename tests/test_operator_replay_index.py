"""Real original storage, range ordering, typed custody and bounded replay."""
from dataclasses import asdict
import time

import pytest

from demiflow import data
from demiflow.execution.checkpoint.operator_recovery import OperatorRecoverySelection
from demiflow.execution.checkpoint.operator_replay_index import build_replay_index
from demiflow.execution.checkpoint.operator_workspace import OperatorVerificationWorkspace
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
from demiflow.execution.contracts.operator_replay_index import MEDIA, PAGE_ITEMS
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.operator_replay import OperatorReplay
from demiflow.execution.exchange.operator_replay_index import OperatorReplayIndex
from test_checkpoint_plan_storage import prepared, pure
from test_operator_checkpoint_journal import participants, output, persist, saved_value, cursor


def original(execution, count=24):
    ledger, members = participants(execution, declare_only=True)
    candidate, work = members['source']
    ledger.register(candidate, work=work)
    outputs = [output(execution, candidate, [i, i + count])[0] for i in range(count)]
    value = dict(outputs[0], coverage=[[0, 2 * count]],
                 segments=sorted((part for item in outputs for part in item['segments']),
                                 key=lambda part: part['segment_id']))
    receipt, _, _ = persist(execution, ledger, saved_value(candidate, outputs=[value],
                                                        cursor=cursor(candidate, 2 * count)))
    assert ledger.confirm(receipt)
    ledger.finish(receipt)
    return ledger, value['stream']


def workspace(execution):
    return OperatorVerificationWorkspace(capacity=execution._bounds.max_resident_bytes,
        bounds=execution._bounds, deadline=time.monotonic() + 30)


def frame(function, *args, **kwargs):
    return function(*args, **kwargs)


def test_interleaved_segments_page_exact_order_and_transfer_original_custody(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(48).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, stream = original(execution)
        held = []
        with workspace(execution).scope() as memory:
            with OperatorRecoverySelection(ledger, store=execution._store, owner='paged-restore',
                    workspace=memory, deadline=memory.deadline) as selection:
                pin = selection.pin_replay_page
                def watch(reference):
                    pin(reference)
                    held.append(len(selection._roots))
                monkeypatch.setattr(selection, 'pin_replay_page', watch)
                represented = [[0, 1], [8, 10], [33, 34]]
                index = build_replay_index(selection, stream=stream, represented=represented,
                                          store=execution._store, workspace=memory)
                assert len(index['roots']) <= 3 and max(held) <= 6
                assert len(selection._roots) == len(index['roots'])
                assert sum(item['count'] for item in index['roots']) == 44
                for root in index['roots']:
                    reference = ArtifactRef(**root['reference'])
                    ledger.journal.retain_artifact_closure(ledger.fence, reference, owner='current-work',
                        operation_id=identity(['current-work', asdict(reference)]), bounds=ledger.bounds)
            assert not selection.active and not selection._roots
        reads = []
        read = execution._store.read
        def track(reference, **kwargs):
            if reference.media_type == MEDIA:
                reads.append(reference.digest)
            return read(reference, **kwargs)
        monkeypatch.setattr(execution._store, 'read', track)
        reader = OperatorReplayIndex(index, store=execution._store, bounds=ledger.bounds, frame_call=frame)
        selected, rows, retained = [], [], []
        try:
            for item in reader:
                if not selected:
                    assert len(reads) <= index['roots'][0]['height'] + 1
                assert len(reader.page['entries']) <= PAGE_ITEMS
                selected.extend(range(*item['missing'][0]))
                retained.append(reader.retained_bytes)
                replay = OperatorReplay(item['descriptor'], stream=stream, represented=represented,
                    selected=item['missing'], store=execution._store, bounds=ledger.bounds)
                rows.extend((ordinal, record.inline['original']) for record, ordinal in replay)
        finally:
            reader.close()
        wanted = [i for i in range(48) if i not in (0, 8, 9, 33)]
        assert selected == wanted and rows == [(i, i) for i in wanted]
        assert max(retained) < 100000 and reader.page is None and not reader.stack
        with ledger.journal._connection() as db:
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='paged-restore'").fetchone()
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_dependencies').fetchone()[0] > 0
            assert db.execute("SELECT 1 FROM artifact_owner WHERE owner='current-work'").fetchone()


def test_missing_range_fails_before_a_restore_carrier_can_be_published(tmp_path):
    with prepared(tmp_path, data.range(48).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, stream = original(execution)
        with ledger.journal.execution_guard(ledger.fence) as db:
            db.execute('DELETE FROM runtime_operator_segment_ranges WHERE stream_id=? AND start=17',
                       (operator_stream_id(stream),))
        with workspace(execution).scope() as memory:
            with pytest.raises(DataflowError, match='lost or repeated required input'):
                with OperatorRecoverySelection(ledger, store=execution._store, owner='missing-range',
                        workspace=memory, deadline=memory.deadline) as selection:
                    build_replay_index(selection, stream=stream, represented=(),
                                       store=execution._store, workspace=memory)
            assert not selection.active and not selection._roots


def test_lost_parent_pin_reply_cleans_up_without_losing_original_outputs(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(48).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, stream = original(execution)
        retain, seen = ledger.journal.retain_artifact_closure, []
        def lost(fence, reference, **kwargs):
            result = retain(fence, reference, **kwargs)
            if reference.media_type == MEDIA:
                seen.append(kwargs['operation_id'])
                if len(seen) == 3:
                    raise ConnectionError('parent pin response lost')
            return result
        monkeypatch.setattr(ledger.journal, 'retain_artifact_closure', lost)
        with workspace(execution).scope() as memory:
            with pytest.raises(ConnectionError, match='parent pin response lost'):
                with OperatorRecoverySelection(ledger, store=execution._store, owner='lost-parent',
                        workspace=memory, deadline=memory.deadline) as selection:
                    build_replay_index(selection, stream=stream, represented=(),
                                       store=execution._store, workspace=memory)
        assert not selection.active and not selection._roots and len(seen) == 3
        with ledger.journal._connection() as db:
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='lost-parent'").fetchone()
            assert db.execute('SELECT count(*) FROM runtime_operator_segments').fetchone() == (24,)
            assert all(db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                                 (operation,)).fetchone() == ('released',) for operation in seen)


def test_derived_range_migration_preserves_original_head_and_order(tmp_path):
    from demiflow.execution.journal.operator_checkpoints import migrate
    with prepared(tmp_path, data.range(48).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, stream = original(execution)
        with ledger.journal.execution_guard(ledger.fence) as db:
            before = db.execute('SELECT unit_id,head_version,head_ref FROM runtime_operator_checkpoints').fetchall()
            db.execute('DROP TABLE runtime_operator_segment_ranges')
            migrate(db)
            migrate(db)  # Opening the journal again does not rebuild history.
            assert db.execute('SELECT unit_id,head_version,head_ref FROM runtime_operator_checkpoints').fetchall() == before
            assert db.execute('SELECT start,end FROM runtime_operator_segment_ranges WHERE stream_id=? ORDER BY start',
                (operator_stream_id(stream),)).fetchall() == [(i, i+1) for i in range(48)]


def test_parent_summary_mismatch_closes_the_original_page_reader(tmp_path):
    with prepared(tmp_path, data.range(48).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, stream = original(execution)
        with workspace(execution).scope() as memory:
            with OperatorRecoverySelection(ledger, store=execution._store, owner='bad-summary',
                    workspace=memory, deadline=memory.deadline) as selection:
                index = build_replay_index(selection, stream=stream, represented=(),
                                          store=execution._store, workspace=memory)
                index['roots'][0]['count'] -= 1
                reader = OperatorReplayIndex(index, store=execution._store, bounds=ledger.bounds, frame_call=frame)
                with pytest.raises(DataflowError, match='protected parent summary'):
                    next(reader)
                assert reader.closed and reader.page is None and not reader.stack


def test_page_read_rejects_unadmitted_raw_copies_before_storage_io():
    from test_runtime_v3_x import make_bounds
    from demiflow.execution.exchange.operator_replay_index import _load
    class NoRead:
        def read(self, *args, **kwargs):
            pytest.fail('Unadmitted replay page reached storage')
    reference = ArtifactRef(store_id='original', key='a'*64, digest='a'*64, size_bytes=8192, media_type=MEDIA)
    with pytest.raises(DataflowError) as failure:
        _load(reference, NoRead(), make_bounds(), resident_bytes=16384)
    assert failure.value.code == 'BUDGET_EXCEEDED'
