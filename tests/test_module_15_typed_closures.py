"""Actual typed bytes, original charges and bounded shared descriptor retirement."""
from contextlib import contextmanager
from dataclasses import asdict
import json
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal import artifact_closures as closures
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.planning.dataflow_policy import execution_limits, resolve_runtime_policy


@contextmanager
def stored(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    limits = execution_limits(dict(max_control_bytes=64 * 1024**2, timeout_s=60))
    journal.claim_execution(dict(run_id='run', limits=limits), 'fence')
    journal.bind_execution_action('fence', 'action', {})
    policy, bounds = resolve_runtime_policy({}, limits, provider='local')
    context = SimpleNamespace(journal=journal, directory=tmp_path, ref=SimpleNamespace(run_id='run'),
        fence='fence', limits=limits, deadline=time.time() + 60, started=time.monotonic())
    port = DriverArtifactPort(SimpleNamespace(context=context, action_id='action'), bounds=bounds)
    store = RunArtifactStore(root=tmp_path / '.dataflow-store', store_id=policy.store_id, journal=port, bounds=bounds)
    try:
        yield journal, store, bounds
    finally:
        store.close()


def put(store, raw, media='application/octet-stream'):
    return store.put(iter((raw,)), max_bytes=max(1, len(raw)), media_type=media)


def record_leaf(store, value, *, materials=()):
    """Use the actual original record carrier and explicit typed materials."""
    from dataclasses import replace
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.storage.segments import RECORDS_MEDIA
    from test_runtime_v3_x import make_record
    record = replace(make_record({'value': value}), material_refs=materials)
    return put(store, encode_frame(record, store._bounds), RECORDS_MEDIA)


def hold(journal, ref, bounds, owner, **kwargs):
    op = identity(['test-hold', owner, asdict(ref)])
    assert journal.retain_artifact_closure('fence', ref, owner=owner, operation_id=op,
        bounds=bounds, **kwargs).present is True
    return op


def release(journal, ref, owner):
    journal.release_artifact_closure('fence', ref, owner=owner, operation_id=identity(['test-release', owner, asdict(ref)]))


def test_reused_root_preserves_leaves_after_original_owner_retires(tmp_path, monkeypatch):
    with stored(tmp_path) as (journal, store, bounds):
        leaf = record_leaf(store, 'actual input')
        # This original typed block descriptor has one real child.
        root = put(store, json.dumps(dict(ref=asdict(leaf), count=1, bytes=leaf.size_bytes)).encode(), 'application/json')
        original = hold(journal, root, bounds, 'source')
        from demiflow.execution.storage.gc import _Trace
        with monkeypatch.context() as patch:
            patch.setattr(_Trace, '_read', lambda *a, **k: pytest.fail('complete reused bytes must not be reread'))
            first = hold(journal, root, bounds, 'receiver')
            second = hold(journal, root, bounds, 'next-receiver')
        with journal._connection() as db:
            assert db.execute('SELECT operation_id,count(*) FROM runtime_artifact_closure_members '
                'GROUP BY operation_id ORDER BY operation_id').fetchall() == sorted([(original, 2), (first, 1), (second, 1)])
            assert set(db.execute('SELECT operation_id,dependency_id FROM runtime_artifact_closure_dependencies')) == {
                (first, original), (second, original)}
        release(journal, root, 'source')
        with journal._connection() as db:
            assert closures.complete(db, original)
            assert closures.contains(db, first, store_id=leaf.store_id, digest=leaf.digest, key=leaf.key)
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='source'").fetchone()
        assert journal.artifact_owners(leaf, limit=8)[0]
        release(journal, root, 'receiver')
        assert journal.artifact_owners(leaf, limit=8)[0]
        release(journal, root, 'next-receiver')
        release(journal, root, 'next-receiver')
        assert journal.artifact_owners(leaf, limit=8)[0] == ()
        with journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_dependencies').fetchone() == (0,)
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members').fetchone() == (0,)
            assert db.execute('SELECT count(*) FROM runtime_dataflow_objects').fetchone() == (2,)


def test_evidence_does_not_reuse_material_subtree_or_hold_its_leaves(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        leaf = record_leaf(store, 'audited original input')
        root = put(store, json.dumps(dict(ref=asdict(leaf), count=1, bytes=leaf.size_bytes)).encode(), 'application/json')
        hold(journal, root, bounds, 'material')
        evidence = hold(journal, root, bounds, 'evidence', role='evidence')
        with journal._connection() as db:
            assert db.execute('SELECT member_count,dependency_count FROM runtime_artifact_closures '
                'WHERE operation_id=?', (evidence,)).fetchone() == (1, 0)
        release(journal, root, 'material')
        assert journal.artifact_owners(leaf, limit=8)[0] == ()
        assert journal.artifact_owners(root, limit=8)[0] == ('evidence',)


@pytest.mark.parametrize('paged', [False, True])
def test_interrupted_dependency_registration_replays_its_exact_original_plan(tmp_path, monkeypatch, paged):
    with stored(tmp_path) as (journal, store, bounds):
        ref = record_leaf(store, 'original root')
        hold(journal, ref, bounds, 'source')
        if paged:
            ref = put(store, json.dumps(dict(ref=asdict(ref), count=1, bytes=ref.size_bytes)).encode(), 'application/json')
            monkeypatch.setattr(closures, 'PAGE', 1)
        original = closures._index_bound
        with monkeypatch.context() as patch:
            def fail(*args):
                original(*args)
                raise RuntimeError('interrupted after dependency insert')
            patch.setattr(closures, '_index_bound', fail)
            with pytest.raises(RuntimeError, match='interrupted'):
                hold(journal, ref, bounds, 'receiver')
        with journal._connection() as db:
            assert db.execute("SELECT status FROM runtime_artifact_closures WHERE owner='receiver'").fetchone() == (
                ('registering',) if paged else None)
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='receiver'").fetchone()
        op = hold(journal, ref, bounds, 'receiver')
        with journal._connection() as db:
            assert closures.complete(db, op)


@pytest.mark.parametrize('nested', [False, True])
def test_reused_small_closure_commits_once_and_lost_reply_reuses_receipt(tmp_path, monkeypatch, nested):
    with stored(tmp_path) as (journal, store, bounds):
        leaf = record_leaf(store, 'original')
        original = hold(journal, leaf, bounds, 'source')
        root = (put(store, json.dumps(dict(ref=asdict(leaf), count=1, bytes=leaf.size_bytes)).encode(),
                    'application/json') if nested else leaf)
        guard, commits = journal.execution_guard, []
        @contextmanager
        def lost_reply(fence):
            with guard(fence) as db:
                yield db
            commits.append(True)
            raise RuntimeError('reply lost after durable commit')
        with monkeypatch.context() as patch:
            patch.setattr(journal, 'execution_guard', lost_reply)
            with pytest.raises(RuntimeError, match='reply lost'):
                hold(journal, root, bounds, 'receiver')
            # A committed reply retry must not start another write transaction.
            op = hold(journal, root, bounds, 'receiver')
        assert commits == [True]
        with journal._connection() as db:
            assert closures.complete(db, op)
            assert db.execute('SELECT dependency_id FROM runtime_artifact_closure_dependencies '
                'WHERE operation_id=?', (op,)).fetchall() == [(original,)]
            assert closures.contains(db, op, store_id=leaf.store_id, digest=leaf.digest, key=leaf.key)
        release(journal, leaf, 'source')
        assert journal.artifact_owners(leaf, limit=8)[0]
        release(journal, root, 'receiver')
        assert journal.artifact_owners(leaf, limit=8)[0] == ()


def test_reused_proof_retired_before_atomic_writer_cannot_gain_new_owner(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc
    with stored(tmp_path) as (journal, store, bounds):
        root = record_leaf(store, 'original')
        hold(journal, root, bounds, 'source')
        original = gc.hold_artifact_versions
        @contextmanager
        def retired(*args, **kwargs):
            release(journal, root, 'source')
            with original(*args, **kwargs):
                yield
        monkeypatch.setattr(gc, 'hold_artifact_versions', retired)
        with pytest.raises(DataflowError, match='dependency changed'):
            hold(journal, root, bounds, 'receiver')
        with journal._connection() as db:
            assert not db.execute("SELECT 1 FROM runtime_artifact_closures WHERE owner='receiver'").fetchone()
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='receiver'").fetchone()


def test_pending_association_preserves_original_scope_and_requires_exact_receipt(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        ref = put(store, b'cut material')
        op = hold(journal, ref, bounds, 'cut')
        # Model the original scope receipt; pending association must preserve it,
        # not re-read/reinterpret the root as a new chunk material publication.
        with journal.execution_guard('fence') as db:
            db.execute("UPDATE runtime_artifact_closures SET allocation_scope_id='original-scope' WHERE operation_id=?", (op,))
            db.execute("INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent) VALUES ('commit','action',1,'pending','{}')")
        assoc = identity(['pending-cut-hold-v1', 'action', 'cut', 'commit', 'original-scope', asdict(ref)])
        with pytest.raises(DataflowError, match='scope or identity'):
            journal.retain_artifact_closure('fence', ref, owner='cut', operation_id=assoc,
                bounds=bounds, pending_commit_id='commit')
        for _ in range(2):
            result = journal.retain_artifact_closure('fence', ref, owner='cut', operation_id=assoc,
                allocation_scope_id='original-scope', bounds=bounds, pending_commit_id='commit')
            assert (result.operation_id, result.present, result.charged_bytes) == (assoc, True, 0)
        with journal._connection() as db:
            assert db.execute('SELECT operation_id,pending_commit_id,pending_operation_id,allocation_scope_id '
                'FROM runtime_artifact_closures').fetchone() == (op, 'commit', assoc, 'original-scope')
        with pytest.raises(DataflowError, match='generation CAS'):
            release(journal, ref, 'cut')


def test_physical_version_replacement_cannot_receive_reused_proof(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        ref = put(store, b'original bytes')
        hold(journal, ref, bounds, 'source')
        replacement = store._objects / 'replacement'
        replacement.write_bytes(b'original bytes')
        replacement.replace(store._objects / ref.key)
        with pytest.raises(DataflowError, match='original typed closure'):
            hold(journal, ref, bounds, 'receiver')
        with journal._connection() as db:
            assert not db.execute("SELECT 1 FROM runtime_artifact_closures WHERE owner='receiver'").fetchone()


def test_nested_dependencies_retire_only_after_last_parent(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        leaf = record_leaf(store, 'shared leaf')
        a = hold(journal, leaf, bounds, 'a')
        root = put(store, json.dumps(dict(ref=asdict(leaf), count=1, bytes=leaf.size_bytes)).encode(), 'application/json')
        b = hold(journal, root, bounds, 'b')
        c = hold(journal, root, bounds, 'c')
        release(journal, leaf, 'a')
        release(journal, root, 'b')
        with journal._connection() as db:
            assert all(closures.complete(db, op) for op in (a, b, c))
        release(journal, root, 'c')
        with journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members').fetchone() == (0,)
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_dependencies').fetchone() == (0,)


def test_retirement_interruption_rolls_back_bounded_batch_without_refund(tmp_path, monkeypatch):
    with stored(tmp_path) as (journal, store, bounds):
        root = record_leaf(store, 'leaf')
        for index in range(64):
            root = record_leaf(store, index, materials=(root,))
        op = hold(journal, root, bounds, 'source')
        original, calls = closures.retirement_page, []
        with monkeypatch.context() as patch:
            # Keep both pages in the same original bounded transaction,
            # independent of filesystem speed or the live 10ms time quantum.
            now = time.monotonic()
            patch.setattr(closures, 'time', SimpleNamespace(monotonic=lambda: now))
            def interrupted(*args):
                calls.append(1)
                if len(calls) == 2:
                    raise RuntimeError('interrupted between original retirement pages')
                return original(*args)
            patch.setattr(closures, 'retirement_page', interrupted)
            with pytest.raises(RuntimeError, match='between original'):
                release(journal, root, 'source')
        with journal._connection() as db:
            assert len(calls) == 2
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members WHERE operation_id=?', (op,)).fetchone() == (65,)
            assert db.execute('SELECT count(*) FROM runtime_dataflow_objects').fetchone() == (65,)
        release(journal, root, 'source')
        with journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members').fetchone() == (0,)
            assert db.execute('SELECT count(*) FROM runtime_dataflow_objects').fetchone() == (65,)


def test_prepared_validation_keeps_full_pending_set_beyond_final_evidence(tmp_path):
    from demiflow.execution.journal.recovery_generations import _associated
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with stored(tmp_path) as (journal, store, bounds):
        final, extra = put(store, b'final evidence'), put(store, b'pending full input')
        for ref in (final, extra):
            hold(journal, ref, bounds, 'cut')
        with journal.execution_guard('fence') as db:
            db.execute("INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent) VALUES ('commit','action',1,'pending','{}')")
        image = SimpleNamespace(cut=SimpleNamespace(cut_id='cut'))
        for index, ref in enumerate((final, extra)):
            journal.retain_artifact_closure('fence', ref, owner='cut', bounds=bounds, pending_commit_id='commit',
                operation_id=identity(['pending-cut-hold-v1', 'action', 'cut', 'commit', None, asdict(ref)]))
            with journal._connection() as db:
                if index == 0:
                    with pytest.raises(RecoveryContractError, match='full material set'):
                        _associated(db, 'action', 'commit', image, (final,))
                else:
                    _associated(db, 'action', 'commit', image, (final,))


@pytest.mark.parametrize('fault', ['none', 'interrupted', 'replaced'])
def test_physical_version_page_holds_every_object_and_releases_on_partial_failure(tmp_path, fault):
    from demiflow.execution.contracts.errors import UnprovenGC
    from demiflow.execution.storage.gc import artifact_object_version, hold_artifact_versions
    from demiflow.execution.storage.lease import ObjectFileLease
    with stored(tmp_path) as (journal, store, bounds):
        refs = tuple(put(store, ('original-%d' % i).encode()) for i in range(3))
        versions = tuple((ref, artifact_object_version(journal, bounds, ref)) for ref in refs)
        baseline = store._file_state.used
        def expected():
            yield versions[0]
            if fault == 'interrupted':
                raise RuntimeError('interrupted physical guard page')
            if fault == 'replaced':
                replacement = store._objects / 'replacement'
                replacement.write_bytes(b'original-1')
                replacement.replace(store._objects / refs[1].key)
            yield from versions[1:]
        @contextmanager
        def outcome():
            if fault == 'none':
                yield
            else:
                error = RuntimeError if fault == 'interrupted' else UnprovenGC
                with pytest.raises(error):
                    yield
        with outcome():
            with hold_artifact_versions(journal, bounds, expected(), deadline=time.monotonic() + 10):
                assert store._file_state.used == baseline + len(refs) * store.READ_FILES
                for ref in refs:
                    with pytest.raises(DataflowError, match='live physical lease'):
                        ObjectFileLease(path=store._objects / ref.key, expected_size=ref.size_bytes, exclusive=True)
        assert store._file_state.used == baseline
        for ref in refs:
            lease = ObjectFileLease(path=store._objects / ref.key, expected_size=ref.size_bytes, exclusive=True)
            lease.close()
