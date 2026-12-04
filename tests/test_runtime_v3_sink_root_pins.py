"""Publication typed closures preserve native history and all descendant validation."""
from dataclasses import asdict
import json

import pytest

from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.gc import collect_published_orphans
from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA, block_chunks, tree_refs
from demiflow.execution.outputs.sinks import _DataflowArtifactSink
from demiflow.execution.contracts.recovery_contract import SourcePosition
from test_runtime_v3_artifact_accounting import store_fixture


def _prefix(store, bounds, *, count=8):
    from types import SimpleNamespace
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.contracts.record_codec import encode_frame
    from test_runtime_v3_d import make_record
    blocks = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p0', partitioned=False, reconcile_tail=True)
    raw = b''
    for i in range(count):
        record = make_record(i, {'value': i}, bounds)
        frame = encode_frame(record, bounds)
        blocks.append(record, frame)
        raw += frame
    return blocks, raw


def _append(blocks, index, bounds):
    from demiflow.execution.contracts.record_codec import encode_frame
    from test_runtime_v3_d import make_record
    record = make_record(index, {'value': index}, bounds)
    frame = encode_frame(record, bounds)
    blocks.append(record, frame)
    return frame


def _manifest(blocks, port):
    from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
    from demiflow.execution.contracts.recovery_contract import document
    from output_v4_fixtures import whole_work, combine
    work = whole_work(port._action.action_id, partition='p0')
    value = build_work_manifest(action_id=port._action.action_id, sink_id='test', work=work,
        partitions=blocks.manifest_partitions(), columns=['value'], schema_ref=None,
        non_mapping_values=False, bounds=port._bounds)
    raw = document(value, port._bounds.max_control_bytes)
    ref = blocks.store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    return combine([ref], [work], sink_id='test', store=blocks.store, bounds=port._bounds)


def _sink(store, port):
    return _DataflowArtifactSink(sink_id='test', store=store, action=port._action,
                                bounds=port._bounds, configuration={})


def _owners(run):
    with run.journal._connection() as db:
        return [(json.loads(raw)['digest'], owner) for raw, owner in db.execute(
            "SELECT root_document,owner FROM runtime_artifact_closures WHERE status='complete' ORDER BY root_document,owner").fetchall()]


def _gc(store, port):
    store.close()
    return collect_published_orphans(port._action, bounds=port._bounds)


@pytest.mark.parametrize('window', ['after_prepare_before_record', 'after_prepared', 'acked'])
def test_original_gc_traces_publication_root_before_record_and_through_commit(tmp_path, monkeypatch, window):
    with store_fixture(tmp_path) as (run, store, port):
        forest, expected = _prefix(store, port._bounds)
        manifest = _manifest(forest, port)
        root = ArtifactRef(**manifest['partitions'][0]['data_ref'])
        descendants = tuple(tree_refs(store, root, port._bounds))
        garbage = store.put(iter([b'not reachable']), max_bytes=20, media_type='application/octet-stream')
        sink = _sink(store, port)

        def interrupt(point, commit_id):
            if point == window:
                raise RuntimeError('publication reply lost')

        with monkeypatch.context() as patch:
            patch.setattr('demiflow.execution.checkpoint.commit.fault_point', interrupt)
            if window == 'acked':
                CommitCoordinator(port._action).commit(1, outputs={'test': (sink, manifest)},
                    position=SourcePosition('fixture', forest.rows))
            else:
                with pytest.raises(RuntimeError, match='reply lost'):
                    CommitCoordinator(port._action).commit(1, outputs={'test': (sink, manifest)},
                        position=SourcePosition('fixture', forest.rows))
        facts = run.journal.execution_commits(port._action.action_id)
        assert len(facts) == 1
        assert facts[0]['status'] == {'after_prepare_before_record': 'pending',
                                     'after_prepared': 'prepared', 'acked': 'acked'}[window]
        pins = _owners(run)
        assert len(pins) == 1 and pins[0][1] == facts[0]['commit_id']
        assert all(ref.digest != pins[0][0] for ref in descendants)
        if window == 'after_prepare_before_record':
            assert facts[0]['prepared'] is None  # Only the original owner root can protect these bytes.
        forest.close()
        result = _gc(store, port)
        assert result['removed'] >= 1 and result['bytes'] >= garbage.size_bytes and result['blocked'] is None
        assert not store.inspect(garbage)
        assert all(store.inspect(ref) for ref in descendants)
        assert b''.join(block_chunks(store, root, port._bounds)) == expected
        assert run.journal.execution_commits(port._action.action_id) == facts


def test_each_historical_cut_keeps_one_root_and_original_bytes_after_gc(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        forest, prefix = _prefix(store, port._bounds, count=4)
        sink = _sink(store, port)
        first = _manifest(forest, port)
        coordinator = CommitCoordinator(port._action)
        old = coordinator.commit(1, outputs={'test': (sink, first)}, position=SourcePosition('fixture', 4))
        suffix = _append(forest, 4, port._bounds)
        second = _manifest(forest, port)
        current = coordinator.commit(2, outputs={'test': (sink, second)}, position=SourcePosition('fixture', 5))
        assert len(_owners(run)) == 2
        assert old['status'] == current['status'] == 'acked'
        # Aborting a committed publication cannot release even its root pin.
        sink.abort(current['prepared']['sinks']['test'], coordinator._context(current['commit_id']))
        assert len(_owners(run)) == 2
        forest.close()
        result = _gc(store, port)
        assert result['blocked'] is None
        for manifest, expected in ((first, prefix), (second, prefix + suffix)):
            root = ArtifactRef(**manifest['partitions'][0]['data_ref'])
            assert b''.join(block_chunks(store, root, port._bounds)) == expected
        assert run.journal.execution_commits(port._action.action_id) == [old, current]


@pytest.mark.parametrize('target,mutation', [('leaf', 'tamper'), ('index', 'tamper'),
                                              ('leaf', 'missing'), ('index', 'missing')])
def test_prepare_still_rejects_changed_or_missing_old_prefix(tmp_path, target, mutation):
    with store_fixture(tmp_path) as (run, store, port):
        forest, _ = _prefix(store, port._bounds)
        manifest = _manifest(forest, port)
        root = ArtifactRef(**manifest['partitions'][0]['data_ref'])
        refs = tuple(tree_refs(store, root, port._bounds))
        ref = next(ref for ref in refs if (ref.media_type == RECORDS_MEDIA) == (target == 'leaf'))
        path = store._object_path(ref)
        if mutation == 'missing':
            path.unlink()
        else:
            raw = path.read_bytes()
            path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])  # Same size; requires the original digest check.
        coordinator = CommitCoordinator(port._action)
        with pytest.raises((DataflowError, FileNotFoundError)):
            coordinator.commit(1, outputs={'test': (_sink(store, port), manifest)},
                               position=SourcePosition('fixture', forest.rows))
        facts = run.journal.execution_commits(port._action.action_id)
        assert len(facts) == 1 and facts[0]['status'] == 'pending'
        assert facts[0]['prepared'] is None and not facts[0]['receipts']
        assert _owners(run) == []
        store.close()


def test_abort_releases_only_current_typed_closure_preserving_independent_pins(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        forest, _ = _prefix(store, port._bounds)
        manifest = _manifest(forest, port)
        root = ArtifactRef(**manifest['partitions'][0]['data_ref'])
        refs = tuple(tree_refs(store, root, port._bounds))
        sink, coordinator = _sink(store, port), CommitCoordinator(port._action)
        context = coordinator._context('current-commit')
        for ref in refs:
            store.retain(ref, owner='independent-history-reader')
        prepared = sink.prepare(manifest, context)
        assert len(_owners(run)) == 1
        sink.abort(prepared, context)
        sink.abort(prepared, context)
        assert _owners(run) == []
        forest.close()
        result = _gc(store, port)
        assert result['blocked'] is None
        assert all(store.inspect(ref) for ref in refs)
        for ref in refs:
            store.release(ref, owner='independent-history-reader')
        assert _gc(store, port)['removed'] >= len(refs)
        assert not store.inspect(root)


def test_previously_checked_leaf_is_revalidated_after_same_size_edit(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        forest, _ = _prefix(store, port._bounds, count=4)
        sink = _sink(store, port)
        manifest = _manifest(forest, port)
        coordinator = CommitCoordinator(port._action)
        prior = coordinator.commit(1, outputs={'test': (sink, manifest)}, position=SourcePosition('fixture', 4))
        root = ArtifactRef(**manifest['partitions'][0]['data_ref'])
        leaf = next(ref for ref in tree_refs(store, root, port._bounds) if ref.media_type == RECORDS_MEDIA)
        _append(forest, 4, port._bounds)
        current = _manifest(forest, port)
        path = store._object_path(leaf)
        original = path.read_bytes()
        path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
        with pytest.raises(DataflowError) as corruption:
            coordinator.commit(2, outputs={'test': (sink, current)}, position=SourcePosition('fixture', 5))
        assert corruption.value.code == 'CORRUPT_ARTIFACT'
        first, second = run.journal.execution_commits(port._action.action_id)
        assert first == prior and second['status'] == 'pending' and not second['receipts']
        store.close()
