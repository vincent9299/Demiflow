"""Run source proofs share their native read window, live set and absolute deadline."""
from dataclasses import replace
from types import SimpleNamespace as NS
import time
import pytest
from demiflow.execution.checkpoint import history
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_module_13_contract_requirements import bounds
from test_runtime_v3_d import env


def test_private_json_read_admits_decoded_heap_before_any_io(tmp_path, monkeypatch):
    import hashlib
    from demiflow.execution.contracts.record_codec import raw_workspace
    from demiflow.execution.storage import reading
    raw = b'{"a":[' + b'0,' * 100 + b'0]}'
    digest = hashlib.sha256(raw).hexdigest()
    (tmp_path / 'state').mkdir()
    path = tmp_path / 'state' / (digest + '.json')
    path.write_bytes(raw)
    ref = dict(path='state/' + path.name, bytes=len(raw), sha256=digest)
    read_peak = 2 * len(raw) + 65536
    peak = raw_workspace(raw, typed=False) + 65536
    deadline, seen = time.monotonic() + 30, []
    original = reading.read_plan_artifact
    def read(directory, reference, **kw):
        seen.append(kw)
        assert kw['deadline'] == deadline and callable(kw['check_read'])
        return original(directory, reference, **kw)
    monkeypatch.setattr(reading, 'read_plan_artifact', read)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        history._source_recovery_carrier(tmp_path, ref,
            bounds=replace(bounds(), max_resident_bytes=read_peak - 1), deadline=deadline, max_bytes=10000)
    assert not seen
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        history._source_recovery_carrier(tmp_path, ref,
            bounds=replace(bounds(), max_resident_bytes=peak - 1), deadline=deadline, max_bytes=10000)
    assert len(seen) == 1  # Actual bytes were read; no JSON tree was admitted.
    seen.clear()
    assert history._source_recovery_carrier(tmp_path, ref,
        bounds=replace(bounds(), max_resident_bytes=peak), deadline=deadline, max_bytes=10000) == {'a': [0] * 101}
    assert len(seen) == 1
    path.write_bytes(raw.replace(b'0', b'1', 1))
    with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
        history._source_recovery_carrier(tmp_path, ref,
            bounds=bounds(), deadline=deadline, max_bytes=10000)


def test_private_json_expired_deadline_never_opens_its_carrier(monkeypatch):
    from demiflow.execution.storage import reading
    monkeypatch.setattr(reading, 'read_plan_artifact', lambda *a, **kw: pytest.fail('expired I/O'))
    with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
        history._source_recovery_carrier('/unused', {'bytes': 10},
            bounds=bounds(), deadline=time.monotonic() - 1, max_bytes=100)


@pytest.mark.parametrize('failure', [None, 'unknown', 'deadline', 'budget'])
def test_private_publication_uses_remaining_binary_proof_window(tmp_path, monkeypatch, failure):
    from demiflow.execution.storage import artifact_proof
    monkeypatch.setattr(history, '_source_recovery_carrier', lambda *a, **k: pytest.fail('binary treated as JSON'))
    row = dict(path='materializations/action/output/part.pkl', bytes=123,
        reference_commit_id='commit', commit_id='commit')
    state = dict(states={}, private_refs={row['path']: ('commit', 123, 'a' * 64)},
        deadline=time.monotonic() + 30, live_image={'original': 'x' * 2048})
    context, calls = NS(directory=tmp_path), []
    def verify(run, path, size, sha256, *, bounds, retained, deadline):
        calls.append((run, path, size, sha256, bounds, retained, deadline))
        if failure == 'unknown':
            raise OSError('original read still unknown')
    monkeypatch.setattr(artifact_proof, 'verify_artifact', verify)
    b = bounds()
    if failure == 'budget':
        b = replace(b, max_resident_bytes=1024)
    if failure == 'deadline':
        state['deadline'] = time.monotonic() - 1
    if failure:
        with pytest.raises(OSError if failure == 'unknown' else DataflowError):
            history._source_recovery_disposed(context, 'private_artifacts', row, state, b, ())
        assert bool(calls) == (failure == 'unknown')
    else:
        assert history._source_recovery_disposed(context, 'private_artifacts', row, state, b, ()) is True
        run, path, size, digest, workspace, retained, deadline = calls[0]
        assert run is context and path == tmp_path / row['path']
        assert (size, digest) == (123, 'a' * 64)
        assert 0 < workspace.max_resident_bytes < b.max_resident_bytes // 16
        assert retained == 0 and deadline == state['deadline']
    assert state['private_refs'][row['path']] == ('commit', 123, 'a' * 64)


def test_actual_binary_publication_checks_bytes_and_retry_without_decoding(tmp_path):
    import hashlib
    from demiflow.execution.storage.artifact_proof import ArtifactProofs
    raw = b'\x80\x04\xff\x00' * 32768
    path = tmp_path / 'materializations/action/output/part.pkl'
    path.parent.mkdir(parents=True)
    path.write_bytes(raw)
    row = dict(path=path.relative_to(tmp_path).as_posix(), bytes=len(raw),
        reference_commit_id='commit', commit_id='commit')
    verifier = ArtifactProofs()
    context = NS(directory=tmp_path, artifact_proof_verifier=lambda: verifier)
    state = dict(states={}, private_refs={row['path']: ('commit', len(raw), hashlib.sha256(raw).hexdigest())},
        deadline=time.monotonic() + 30, live_image={'original': 'x' * 4096})
    assert history._source_recovery_disposed(context, 'private_artifacts', row, state, bounds(), ())
    path.write_bytes(b'x' * len(raw))
    with pytest.raises(DataflowError) as corrupted:
        history._source_recovery_disposed(context, 'private_artifacts', row, state, bounds(), ())
    assert corrupted.value.code == 'CORRUPT_ARTIFACT'
    path.write_bytes(raw)
    assert history._source_recovery_disposed(context, 'private_artifacts', row, state, bounds(), ())


def test_boundary_graph_authentication_requests_only_confirmed_plan(monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal import sealed_plans
    from test_d14_boundary_proof import fixture
    _, _, graph, physical, _, _, _ = fixture()
    calls = []
    def load(directory, action_id, **kw):
        calls.append((directory, action_id, kw))
        return dict(graph=graph, physical=physical)
    monkeypatch.setattr(sealed_plans, 'load_execution_plan', load)
    coordinator = object.__new__(DataflowCheckpointCoordinator)
    coordinator._action = NS(context=NS(directory='/original', deadline=time.time()+30), action_id='action')
    coordinator._physical = physical
    coordinator._last_image, coordinator._pending = None, {}
    assert coordinator._boundary_graph() is graph
    directory, action, kw = calls[0]
    assert (directory, action, kw['purpose']) == ('/original', 'action', 'confirmed_results')
    assert 0 < kw['bounds'].max_resident_bytes < physical.bounds.max_resident_bytes
    assert 0 < kw['deadline']-time.monotonic() <= 30


def test_actual_large_native_fact_is_rejected_before_decoding_at_remaining_window(env, monkeypatch):
    from demiflow.execution.contracts.recovery_contract import SourcePosition
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    class Sink:
        sink_id = 'sink'
        receipt = None
        def prepare(self, blocks, context):
            return {}
        def inspect(self, prepared, context):
            return self.receipt
        def commit(self, prepared, context):
            self.receipt = dict(commit_id=context.commit_id, sink_id=self.sink_id,
                status='committed', data={'many_nodes': [0] * 3000})
            return self.receipt
        def abort(self, prepared, context):
            pytest.fail('already committed output aborted')
    CommitCoordinator(env.action).commit(1, outputs={'sink': (Sink(), ())},
        position=SourcePosition('input', 1))
    monkeypatch.setattr(_ReadonlyJournal, '_commit', staticmethod(
        lambda *a: pytest.fail('oversized fact decoded before admission')))
    monkeypatch.setattr(history, '_source_recovery_publication', lambda *a: pytest.fail('unproved publication'))
    state = dict(deadline=time.monotonic() + 30, acks={}, states={}, snapshot=('entry',))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        history._source_recovery_commits(env.run, NS(action_ids=(env.action.action_id,)), state,
            replace(bounds(), max_resident_bytes=8 * 1024**2))
    assert not state['acks']


def test_already_authenticated_latest_fact_is_decoded_without_identity_or_commit_rescan(env, monkeypatch):
    import json
    from demiflow.execution.checkpoint.coordinator import _whole_cut_id
    from demiflow.execution.contracts.dataflow import CutRequest, RecoveryImage, RECOVERY_IMAGE_SCHEMA
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    run, action = env.run, env.action
    b = bounds()
    cut = CutRequest(_whole_cut_id(run.ref.run_id, action.action_id, run.attempt, run.fence, 0, 0, 1),
        1, 0, 0, (), True, schema='demiflow.dataflow_cut_request.v4',
        work_specs={}, work_assignments={}, chunk_frontiers={}, handoff_completions={})
    image = RecoveryImage(identity([run.ref.run_id, action.action_id, 1]), cut, (), {}, (),
        schema=RECOVERY_IMAGE_SCHEMA)
    carrier = dict(schema='demiflow.dataflow_cut.v6', run_id=run.ref.run_id,
        action_id=action.action_id, attempt=run.attempt, fence=run.fence, plan_id='a' * 64,
        image=json.loads(encode_wire(image, type_name='RecoveryImage', bounds=b)), residency=None)
    reference = StateArtifacts(run).put('dataflow-cut-v3', carrier)
    # The page port has already authenticated this fact at the caller seam.
    # This test exercises its reuse and the actual bounded carrier/DTO reader;
    # native pending/ACK transitions are exercised independently below.
    fact = dict(action_id=action.action_id, commit_id=image.commit_id, sequence=1, status='acked',
        intent={'states': ['dataflow-cut-v3'], 'sinks': []}, receipts={},
        prepared={'state': {'dataflow-cut-v3': reference}, 'sinks': {}})
    for method in ('recovery_identity', 'iter_execution_commits', 'execution_commits'):
        monkeypatch.setattr(run.journal, method, lambda *a: pytest.fail('unbounded second read'))
    restored = history._checkpoint_image_from_fact(run.journal, run.directory, action.action_id, fact,
        max_bytes=b.max_control_bytes, bounds=b, deadline=time.monotonic() + 30,
        expected_plan_id='a' * 64, run_identity={'run_id': run.ref.run_id})
    assert restored == image
    with pytest.raises(DataflowError, match='FENCED'):
        history._checkpoint_image_from_fact(run.journal, run.directory, action.action_id, fact,
            max_bytes=b.max_control_bytes, bounds=b, deadline=time.monotonic() + 30,
            expected_plan_id='b' * 64, run_identity={'run_id': run.ref.run_id})


@pytest.mark.parametrize('fault', [None, 'pending', 'nonadvancing', 'wrong_scope'])
def test_source_recovery_pages_share_budget_and_deadline_without_rescan(monkeypatch, fault):
    deadline, calls = time.monotonic() + 30, []
    def page(fence, scope, *, after_sequence, bounds, deadline):
        calls.append((scope, after_sequence, bounds.max_resident_bytes, deadline))
        if after_sequence >= 2:
            return None
        n = 0 if fault == 'nonadvancing' else after_sequence + 1
        return dict(action_id='foreign' if fault == 'wrong_scope' else scope,
            commit_id=identity(['run', scope, n]), sequence=n,
            status='prepared' if fault == 'pending' else 'acked',
            prepared={'state': {}}, receipts={}, intent={})
    def generation(action, *, bounds, deadline):
        calls.append(('generation', 0, bounds.max_resident_bytes, deadline))
        return None
    journal = NS(native_recovery_commit_scopes=lambda *a, **k: ('action',),
        native_recovery_commit_page=page, recovery_generation=generation,
        iter_execution_commits=lambda *a: pytest.fail('unbounded fact scan'),
        execution_commits=lambda *a: pytest.fail('whole history read'))
    context = NS(journal=journal, fence='fence')
    snapshot = NS(action_ids=('action',))
    state = dict(deadline=deadline, acks={}, states={}, snapshot=('entry',))
    monkeypatch.setattr(history, '_source_recovery_publication', lambda *a: None)
    monkeypatch.setattr(history, 'latest_checkpoint_image', lambda *a, **k: pytest.fail('second fact scan'))
    if fault:
        with pytest.raises(DataflowError, match='CAPACITY_PENDING' if fault == 'pending' else 'CORRUPT_ARTIFACT'):
            history._source_recovery_commits(context, snapshot, state, bounds())
    else:
        history._source_recovery_commits(context, snapshot, state, bounds())
        assert len(state['acks']) == 2 and 'current_action' not in state
        assert calls[1][2] < calls[0][2]
    assert calls and all(c[3] == deadline and 0 < c[2] < bounds().max_resident_bytes // 16 for c in calls)



def test_expired_source_recovery_never_reads_a_fact():
    context = NS(journal=None)
    with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
        history._source_recovery_commits(context, NS(action_ids=('action',)),
            {'deadline': time.monotonic() - 1}, bounds())



def test_actual_native_source_gate_retries_same_snapshot_after_pending_commit(env, monkeypatch):
    from demiflow.execution.checkpoint import commit as native
    from demiflow.execution.contracts.recovery_contract import SourcePosition
    owner = CommitCoordinator(env.action)
    def stop(point, commit_id):
        if point == 'after_prepared':
            raise OSError('prepared before publication')
    with monkeypatch.context() as fault:
        fault.setattr(native, 'fault_point', stop)
        with pytest.raises(OSError, match='prepared before publication'):
            owner.commit(1, outputs={}, states={'state': {'original': True}},
                         position=SourcePosition('input', 1))
    b = bounds()
    snapshot = history.capture_run_source_recovery(env.run, bounds=b)
    assert snapshot.failure is None
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        history.assert_run_source_recovery(env.run, snapshot=snapshot, bounds=b)
    recovered, = owner.recover({})
    assert recovered['status'] == 'acked'
    history.assert_run_source_recovery(env.run, snapshot=snapshot, bounds=b)
    with pytest.raises(DataflowError, match='FENCED'):
        history.assert_run_source_recovery(env.run,
            snapshot=replace(snapshot, fence='foreign'), bounds=b)
