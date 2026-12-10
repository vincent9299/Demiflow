"""A v4 publication protects cumulative, delta and material roots in original GC."""
from dataclasses import asdict

import pytest

from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, SourcePosition
from demiflow.execution.outputs.sinks import _DataflowArtifactSink
from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
from demiflow.execution.storage.gc import collect_published_orphans, material_closure_members
from test_runtime_v3_artifact_accounting import store_fixture
from test_output_combine_v4 import blocks, add, prepared, whole, combine, publication, delta, rows


def pair(store, bounds):
    refs = []
    for values in ([0, 1], [0, 1, 2, 3]):
        writer = blocks(store, bounds)
        try:
            add(writer, values, bounds)
            refs.append(prepared(writer, whole(), store, bounds))
        finally:
            writer.close()
    first = combine(refs[:1], [whole()], store, bounds)
    return combine(refs[1:], [whole()], store, bounds, publication(first, store, bounds))


@pytest.mark.parametrize('window', ['after_prepare_before_record', 'acked'])
def test_v4_original_commit_and_gc_keep_delta_only_boundary_leaf(tmp_path, monkeypatch, window):
    with store_fixture(tmp_path) as (run, store, port):
        bounds = port._bounds
        combined = pair(store, bounds)
        changed = delta(combined, store, bounds)
        delta_ref = ArtifactRef(**combined['delta_ref'])
        boundary = ArtifactRef(**changed['partitions'][0]['data_ref'])
        cumulative = ArtifactRef(**combined['partitions'][0]['data_ref'])
        assert boundary != cumulative
        sink = _DataflowArtifactSink(sink_id='sink', store=store, action=port._action, bounds=bounds, configuration={})
        def interrupt(point, commit_id):
            if point == window:
                raise RuntimeError('v4 publication reply lost')
        with monkeypatch.context() as patch:
            patch.setattr('demiflow.execution.checkpoint.commit.fault_point', interrupt)
            if window == 'acked':
                CommitCoordinator(port._action).commit(1, outputs={'sink': (sink, combined)}, position=SourcePosition('fixture', 4))
            else:
                with pytest.raises(RuntimeError, match='reply lost'):
                    CommitCoordinator(port._action).commit(1, outputs={'sink': (sink, combined)}, position=SourcePosition('fixture', 4))
        facts = run.journal.execution_commits(port._action.action_id)
        assert facts[-1]['status'] == ('acked' if window == 'acked' else 'pending')
        store.close()
        from demiflow.execution.storage.staging import recover_staging
        recover_staging(port._action, bounds=bounds)
        collected = collect_published_orphans(port._action, bounds=bounds)
        assert collected['blocked'] is None
        assert store.inspect(delta_ref) and store.inspect(boundary) and store.inspect(cumulative)
        assert rows(combined, store, bounds) == [0, 1, 2, 3]
        assert rows(changed, store, bounds) == [2, 3]
        assert run.journal.execution_commits(port._action.action_id) == facts


@pytest.mark.parametrize('fault', ['nested-cumulative', 'foreign-sink', 'extra-field', 'missing-data'])
def test_v4_cannot_pin_a_cumulative_or_foreign_or_broken_delta(tmp_path, fault):
    with store_fixture(tmp_path) as (run, store, port):
        bounds = port._bounds
        combined = pair(store, bounds)
        changed = delta(combined, store, bounds)
        if fault == 'nested-cumulative':
            changed = combined
        elif fault == 'foreign-sink':
            changed['sink_id'] = 'other'
        elif fault == 'extra-field':
            changed['fake_commit'] = 'yes'
        else:
            store._object_path(ArtifactRef(**changed['partitions'][0]['data_ref'])).unlink()
        if fault != 'missing-data':
            raw = document(changed, bounds.max_control_bytes)
            replacement = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
            combined = dict(combined, delta_ref=asdict(replacement))
        root = publication(combined, store, bounds)
        with pytest.raises(DataflowError, match='closure'):
            material_closure_members(run, bounds, (root,))
