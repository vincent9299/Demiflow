"""Actual common commit facts, original publication, material and GC ownership."""
from dataclasses import replace
import sqlite3

import pytest

from demiflow.collect.document_publication import DocumentPublicationSink
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition, UnresolvedCommit
from demiflow.execution.storage.gc import collect_published_orphans
from demiflow.execution.storage.record_leaf import read_record_leaf
from test_document_write_target import target, text_request
from test_runtime_v3_artifact_accounting import store_fixture


def setup(store, port, declared, *, rows=1, resident=96 * 1024**2):
    bounds = replace(port._bounds, max_resident_bytes=resident, max_row_bytes=64*1024,
                     max_batch_bytes=256*1024, max_control_bytes=16384)
    return DocumentPublicationSink(declared, port._action, store, bounds, sink_id='documents', rows=rows)


def read_receipts(sink, receipt):
    data = receipt['data']
    return [thaw_record_value(record.inline) for record in read_record_leaf(sink.store, sink.bounds,
        ArtifactRef(**data['material_ref']), rows=data['rows'], origin=data['origin'], check_stop=sink.run.check_stop)]


def count_documents(declared):
    with sqlite3.connect(declared.library.index_path) as db:
        return db.execute('SELECT count(*) FROM documents').fetchone()[0]


def test_original_ack_material_survives_gc_before_downstream_and_is_readonly_reused(tmp_path, monkeypatch):
    declared = target(tmp_path, batch_rows=2)
    from demiflow.collect import document_index
    publish, calls = document_index.publish_prepared, []
    def observed(*args):
        calls.append(True)
        return publish(*args)
    monkeypatch.setattr(document_index, 'publish_prepared', observed)
    with store_fixture(tmp_path) as (run, store, port):
        sink = setup(store, port, declared, rows=2)
        coordinator = CommitCoordinator(port._action)
        rows = [{'request': text_request()}, {'request': dict(format='redirect',
            url='https://example.test/alias', target_url='https://example.test/doc')}]
        try:
            fact = coordinator.commit(1, outputs={'documents': (sink, iter(rows))},
                                      position=SourcePosition('original-members', 2))
            assert fact['status'] == 'acked' and calls == [True]
            receipt = fact['receipts']['documents']
        finally:
            sink.close()
        assert sink._pins == {}  # The original reliable facts took over both roots.
        store.close()
        gc = collect_published_orphans(port._action, bounds=port._bounds)
        assert gc['blocked'] is None
        results = read_receipts(sink, receipt)
        assert [row['status'] for row in results] == ['ok', 'redirect_registered']
        fresh = setup(store, port, declared, rows=2)
        assert coordinator.inspect_completed(fact, {'documents': fresh}) == fact
        assert coordinator.recover({'documents': fresh}) == [fact]
        assert read_receipts(fresh, receipt) == results
        assert calls == [True] and count_documents(declared) == 1


def test_publish_without_reliable_receipt_is_unknown_and_never_republished(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import commit
    from demiflow.collect import document_index
    declared = target(tmp_path)
    publish, calls = document_index.publish_prepared, []
    def observed(*args):
        calls.append(True)
        return publish(*args)
    def lost(name, commit_id):
        if name == 'after_sink_commit_before_receipt':
            raise OSError('original receipt reply was lost')
    monkeypatch.setattr(document_index, 'publish_prepared', observed)
    monkeypatch.setattr(commit, 'fault_point', lost)
    with store_fixture(tmp_path) as (run, store, port):
        sink = setup(store, port, declared)
        coordinator = CommitCoordinator(port._action)
        try:
            with pytest.raises(OSError, match='reply was lost'):
                coordinator.commit(1, outputs={'documents': (sink, iter([{'request': text_request()}]))},
                                   position=SourcePosition('original-members', 1))
        finally:
            sink.close()
        assert calls == [True] and count_documents(declared) == 1
        fact, = run.journal.execution_commits(port._action.action_id)
        assert fact['status'] == 'prepared' and fact['receipts'] == {}
        assert set(sink._pins) == {'receipt'}  # No fake ACK/physical release.
        store.close()
        assert collect_published_orphans(port._action, bounds=port._bounds)['blocked'] is None
        assert read_receipts(sink, sink._receipt)[0]['status'] == 'ok'
        monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
        fresh = setup(store, port, declared)
        with pytest.raises(UnresolvedCommit, match='first-dispatch'):
            coordinator.recover({'documents': fresh})
        assert calls == [True] and count_documents(declared) == 1


@pytest.mark.parametrize('mutation', ['missing', 'changed'])
def test_confirmed_material_corruption_does_not_repeat_business_publication(tmp_path, mutation):
    declared = target(tmp_path)
    with store_fixture(tmp_path) as (run, store, port):
        sink = setup(store, port, declared)
        coordinator = CommitCoordinator(port._action)
        try:
            fact = coordinator.commit(1, outputs={'documents': (sink, iter([{'request': text_request()}]))},
                                      position=SourcePosition('original-members', 1))
        finally:
            sink.close()
        ref = ArtifactRef(**fact['receipts']['documents']['data']['material_ref'])
        path = store._object_path(ref)
        if mutation == 'missing':
            path.unlink()
        else:
            raw = path.read_bytes()
            path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        with pytest.raises((DataflowError, FileNotFoundError)):
            coordinator.recover({'documents': setup(store, port, declared)})
        assert count_documents(declared) == 1


def test_original_memory_refusal_precedes_business_index_publication(tmp_path):
    declared = target(tmp_path)
    with store_fixture(tmp_path) as (run, store, port):
        sink = setup(store, port, declared, resident=2*1024**2)
        coordinator = CommitCoordinator(port._action)
        try:
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                coordinator.commit(1, outputs={'documents': (sink, iter([{'request': text_request()}]))},
                                   position=SourcePosition('original-members', 1))
        finally:
            sink.close()
        assert not __import__('pathlib').Path(declared.library.index_path).exists()
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_original_disk_capacity_refusal_precedes_publication_and_releases_only_closed_staging(tmp_path):
    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
    from test_runtime_v3_artifact_accounting import consumed
    declared = target(tmp_path)
    with store_fixture(tmp_path, ceiling=80*1024) as (run, store, port):
        prefix = store.put(iter([b'p' * 10000]), max_bytes=10000, media_type='application/octet-stream')
        sink = setup(store, port, declared)
        try:
            with pytest.raises(ExecutionBudgetExceeded):
                CommitCoordinator(port._action).commit(1,
                    outputs={'documents': (sink, iter([{'request': text_request()}]))},
                    position=SourcePosition('original-members', 1))
        finally:
            sink.close()
        assert not __import__('pathlib').Path(declared.library.index_path).exists()
        assert not list((store.root / store.store_id / 'staging').iterdir())
        assert sink._pins == {}
        assert consumed(run) < 80*1024  # Only actual immutable prepared bytes remain.
        assert b''.join(store.read(prefix, max_bytes=prefix.size_bytes)) == b'p' * 10000


def test_cold_original_run_uses_ack_material_without_opening_library_for_publication(tmp_path, monkeypatch):
    from demiflow.execution.pipeline.run_context import RunContext, RunAction
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.collect.document_library import DocumentLibrary
    declared = target(tmp_path)
    with store_fixture(tmp_path) as (run, store, port):
        sink = setup(store, port, declared)
        try:
            fact = CommitCoordinator(port._action).commit(1,
                outputs={'documents': (sink, iter([{'request': text_request()}]))},
                position=SourcePosition('original-members', 1))
        finally:
            sink.close()
        reference, action_id, declaration = run.ref, port._action.action_id, port._action.declaration
        store_root, store_id, bounds = store.root, store.store_id, sink.bounds
        store.close()
    def forbidden(*args, **kwargs):
        raise AssertionError('ACK recovery must not open the domain publication database')
    monkeypatch.setattr(DocumentLibrary, '_db', forbidden)
    from test_runtime_v3_real_seams import PreparationOnly
    with pytest.raises(PreparationOnly), RunContext.resume(reference) as resumed:
        action = RunAction(resumed, action_id, declaration)
        original = DriverArtifactPort(action, bounds=bounds)
        reopened = RunArtifactStore(root=store_root, store_id=store_id, journal=original, bounds=bounds)
        try:
            sink = DocumentPublicationSink(declared, action, reopened, bounds, sink_id='documents', rows=1)
            assert CommitCoordinator(action).recover({'documents': sink}) == [fact]
            assert read_receipts(sink, fact['receipts']['documents'])[0]['status'] == 'ok'
        finally:
            reopened.close()
        raise PreparationOnly()  # This component fixture did not finish its parent graph action.
