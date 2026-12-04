"""Only original native ACK bytes authenticate retained private output files."""
from copy import deepcopy
from dataclasses import asdict, replace
from hashlib import sha256

import pytest

from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition, document
from demiflow.execution.outputs.manifests import COMBINED_SCHEMA, MANIFEST_MEDIA
from demiflow.execution.outputs.sinks import _DataflowArtifactSink
from demiflow.execution.outputs.write_history import confirmed_private_artifact_reference
from test_module_12_followthrough import _output_store


@pytest.fixture
def original(tmp_path):
    with _output_store(tmp_path) as (run, store, port):
        action = port._action
        # The actual native sink owns publication/marker IO and original journal
        # commit/ACK. The body is an existing bounded artifact in the same store.
        from demiflow.execution.storage.segments import RECORDS_MEDIA
        body = store.put(iter(()), max_bytes=1, media_type=RECORDS_MEDIA)
        manifest = dict(schema=COMBINED_SCHEMA, kind='delta', action_id=action.action_id,
            sink_id='out', columns=[], schema_ref=None, non_mapping_values=False,
            partitions=[dict(partition_id='part', rows=0, bytes=0, data_ref=asdict(body),
                block_partition=None, frontier=dict(work_id=None, stage_id=None, chunk=None))],
            total_rows=0, total_bytes=0, delta_ref=None, final=False)
        raw = document(manifest)
        delta = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
        manifest = dict(manifest, kind='cumulative', delta_ref=asdict(delta), final=True)
        sink = _DataflowArtifactSink(sink_id='out', store=store, action=action,
                                    bounds=store._bounds, configuration={})
        fact = CommitCoordinator(action).commit(1, outputs={'out': (sink, manifest)},
                                               position=SourcePosition('source', 0))
        page = run.journal.native_recovery_material_page(run.fence, kind='private_artifacts',
                                                         bounds=store._bounds)
        row = next(row for row in page['items'] if row['path'].endswith(fact['commit_id'] + '.json'))
        yield run, action, store._bounds, fact, row


def test_original_ack_marker_projection_is_readonly_and_does_not_recreate_sink(original, monkeypatch):
    run, action, bounds, commit, row = original
    before = run.journal.execution_commit(commit['commit_id'])
    marker = run.directory / row['path']
    raw = marker.read_bytes()
    def forbidden(*args, **kwargs):
        raise AssertionError('History cannot recreate a writer')
    monkeypatch.setattr(_DataflowArtifactSink, '__init__', forbidden)
    expected = confirmed_private_artifact_reference(row, declaration=action.declaration,
                                                    commit=commit, bounds=bounds)
    assert expected == dict(path=row['path'], bytes=len(raw), sha256=sha256(raw).hexdigest())
    assert row['protected'] == 0
    assert marker.read_bytes() == raw
    assert run.journal.execution_commit(commit['commit_id']) == before


@pytest.mark.parametrize('change', ['pending', 'another_commit', 'staging', 'unknown_format'])
def test_unconfirmed_or_unknown_private_files_remain_unproven(original, change):
    _, action, bounds, original_commit, original_row = original
    commit, row = deepcopy(original_commit), dict(original_row)
    if change == 'pending':
        commit['status'] = 'prepared'
    elif change == 'another_commit':
        row['commit_id'] = 'another-commit'
    elif change == 'staging':
        row['path'] += '.staging'
    else:
        commit['prepared']['sinks']['out'] = {'custom': 'same path is not proof'}
    assert confirmed_private_artifact_reference(row, declaration=action.declaration,
                                                commit=commit, bounds=bounds) is None


@pytest.mark.parametrize('change', ['receipt', 'size', 'publication_digest', 'participants', 'workspace'])
def test_original_private_receipt_contradictions_and_bounds_are_not_admitted(original, change):
    _, action, bounds, original_commit, original_row = original
    commit, row = deepcopy(original_commit), dict(original_row)
    if change == 'receipt':
        commit['receipts']['out']['data']['rows'] += 1
    elif change == 'size':
        row['bytes'] += 1
    elif change == 'publication_digest':
        commit['prepared']['sinks']['out']['ref']['digest'] = 'f' * 64
    elif change == 'participants':
        commit['intent']['sinks'].append('another')
    else:
        bounds = replace(bounds, max_resident_bytes=1024)
    with pytest.raises(DataflowError):
        confirmed_private_artifact_reference(row, declaration=action.declaration,
                                             commit=commit, bounds=bounds)
