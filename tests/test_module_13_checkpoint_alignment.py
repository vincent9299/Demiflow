"""Checkpoint custody and history failures preserve the original durable facts."""
from dataclasses import replace

import pytest

from demiflow.execution.checkpoint import coordinator as checkpoint
from demiflow.execution.checkpoint import history
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition
from test_checkpoint_capture_registration import _coordinator, _contribution
from test_checkpoint_receipt_preflight import receipt_driver
from test_checkpoint_saved_boundary import saved_boundary
from test_release_work_authority import _bound_worker
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_d import make_adapter, SINK_ID
from test_runtime_v3_w import _checkpoint_manifest


def test_failed_initialization_does_not_claim_action(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (store, service, _, work, _, _):
        def unavailable(*args, **kwargs):
            raise OSError('state adapter unavailable')
        with monkeypatch.context() as broken:
            broken.setattr(checkpoint, 'StateArtifacts', unavailable)
            # Keep the traceback alive: weak ownership alone cannot clean up a
            # partially initialized instance retained by the caller's exception.
            with pytest.raises(OSError, match='state adapter unavailable') as failure:
                _coordinator(store, service, work)
        coordinator = _coordinator(store, service, work)
        assert failure.value.__traceback__ is not None
        with pytest.raises(DataflowError, match='already has a live'):
            checkpoint.DataflowCheckpointCoordinator(service._action, coordinator._physical, store=store)
        assert coordinator.close()


@pytest.mark.parametrize('failure', ['incomplete', 'charged', 'lost_reply'])
def test_final_root_requires_complete_retain_receipt_before_prepare_record(tmp_path, monkeypatch, failure):
    with saved_boundary(tmp_path, rows=({'value': 4},)) as (
            coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        driver = receipt_driver(coordinator, registration, value)
        pending = coordinator._pending[value.cut_id]
        original_roots = set(pending.owned_refs)
        retain = type(store).retain_closure
        uncertain = []
        def interrupted(current, ref, *, owner):
            reply = retain(current, ref, owner=owner)
            if owner == value.cut_id and ref not in original_roots:
                uncertain.append(ref)
                if failure == 'lost_reply':
                    raise OSError('retain reply lost after durable acquisition')
                return replace(reply, present=None) if failure == 'incomplete' else replace(reply, charged_bytes=1)
            return reply
        with monkeypatch.context() as broken:
            broken.setattr(type(store), 'retain_closure', interrupted)
            with pytest.raises((DataflowError, OSError)):
                coordinator.commit(value.cut_id, sinks={SINK_ID:
                    make_adapter(service._action, coordinator._physical, store)},
                    preflight_receipts=driver._preflight_publication_receipts)
        assert uncertain and all(pending.owned_refs[ref] is None for ref in uncertain)
        assert all(service._journal.recoverable_driver_closure(ref, owner=value.cut_id) for ref in uncertain)
        fact, = service._journal.execution_commits(service._action.action_id)
        assert fact['status'] == 'pending' and fact['prepared'] is None and not fact['receipts']
        assert original_roots <= pending.owned_refs.keys()
        coordinator.abort_pending(registration.request, reason='retention was not confirmed')


def test_completion_reference_counts_towards_candidate_metadata_limit(tmp_path, monkeypatch):
    with saved_boundary(tmp_path) as (coordinator, _, _, _, value, _, _):
        value = replace(value, schema='demiflow.dataflow_cut_contribution.v4', local_boundary_ref=None)
        monkeypatch.setattr(checkpoint, '_MAX_CONTRIBUTION_REFS', 1)
        coordinator._validate_contribution_bounds(value)  # sink
        with pytest.raises(DataflowError, match='reference count'):
            coordinator._validate_contribution_bounds(replace(value, completion_ref=value.sinks[SINK_ID]))


def test_contribution_control_budget_is_checked_before_digest_or_retention(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work)
        physical = coordinator._physical
        try:
            cut = coordinator.begin(final=False, checkpoint_storage_bytes=65536,
                work_specs={work.work_id: work}, work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
                completed_work={}, chunk_frontiers={}, handoff_completions={})
            value = replace(_contribution({'cut_id': cut.cut_id}, lease, work), boot_id=lease.boot_id)
            coordinator._physical = replace(coordinator._physical,
                bounds=replace(coordinator._physical.bounds, max_control_bytes=128))
            def forbidden(*args, **kwargs):
                raise AssertionError('unbounded contribution reached serialization')
            monkeypatch.setattr(checkpoint, '_contribution_digest', forbidden)
            with pytest.raises(DataflowError, match='control byte budget'):
                coordinator.contribute(value)
            assert not coordinator._pending[cut.cut_id].owned_refs
            assert not coordinator._pending[cut.cut_id].contributions
        finally:
            coordinator._physical = physical
            coordinator.close()


@pytest.mark.parametrize('method', ['abort', 'close'])
def test_legacy_buffer_cleanup_failure_remains_retryable(tmp_path, monkeypatch, method):
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work)
        cut = coordinator.begin(final=False, checkpoint_storage_bytes=65536)
        refs = tuple(store.put(iter((body,)), max_bytes=len(body), media_type='application/octet-stream')
                     for body in (b'left', b'right'))
        coordinator.contribute(replace(_contribution({'cut_id': cut.cut_id}, lease, work, buffers=refs),
                                       schema='demiflow.dataflow_cut_contribution.v3',
                                       work_id=None, allocation_id=None, assignment_epoch=None))
        seen = []
        def release(current, ref, *, owner):
            seen.append(ref)
            if ref == refs[0]:
                raise OSError('buffer cleanup not confirmed')
        with monkeypatch.context() as broken:
            broken.setattr(type(store), 'release', release)
            with pytest.raises(ExceptionGroup, match='cleanup remains owned'):
                coordinator.abort(cut.cut_id, reason='stop') if method == 'abort' else coordinator.close()
        assert set(seen) == set(refs) and cut.cut_id in coordinator._pending
        # close can retry cleanup even after it has stopped accepting new work.
        with monkeypatch.context() as fixed:
            fixed.setattr(type(store), 'release', lambda current, ref, *, owner: seen.append(ref))
            assert coordinator.close()
        assert len(seen) == 4 and not coordinator._pending


def test_corrupt_latest_checkpoint_is_not_reported_as_absent(tmp_path):
    with store_fixture(tmp_path) as (run, _, port):
        manifest = _checkpoint_manifest()
        manifest.update(run_id=run.ref.run_id, action_id=port._action.action_id)
        fact = CommitCoordinator(port._action).commit(1, outputs={}, states={'state': manifest},
            position=SourcePosition('input', 1))
        reference = fact['prepared']['state']['state']
        (run.directory / reference['path']).write_bytes(b'corrupt')
        with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
            history.latest_checkpoint_image(run.journal, run.directory, port._action.action_id, max_bytes=65536)


def test_latest_current_image_reads_only_its_original_acked_carrier(tmp_path, monkeypatch):
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    with saved_boundary(tmp_path) as (coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        driver = receipt_driver(coordinator, registration, value)
        expected = coordinator.commit(value.cut_id, sinks={SINK_ID:
            make_adapter(service._action, coordinator._physical, store)},
            preflight_receipts=driver._preflight_publication_receipts)
        context = service._action.context
        reader = _ReadonlyJournal(context.directory)
        def forbidden(*args, **kwargs):
            raise AssertionError('read-only history traversed material or acquired execution authority')
        monkeypatch.setattr(type(store), 'read', forbidden)
        monkeypatch.setattr(type(store), 'inspect', forbidden)
        monkeypatch.setattr(service._journal, 'execution_guard', forbidden)
        assert history.latest_checkpoint_image(reader, context.directory, service._action.action_id,
            max_bytes=coordinator._physical.bounds.max_control_bytes) == expected
        # Original ACK identity is checked even when the carrier bytes decode.
        original = history._read_carrier
        monkeypatch.setattr(history, '_read_carrier', lambda *args, **kwargs:
            dict(original(*args, **kwargs), action_id='foreign'))
        with pytest.raises(DataflowError, match='original ACK carrier'):
            history.latest_checkpoint_image(reader, context.directory, service._action.action_id,
                max_bytes=coordinator._physical.bounds.max_control_bytes)


def test_old_manifest_does_not_invent_eof_or_finality():
    image = history._translate_manifest(_checkpoint_manifest(), {'sequence': 1, 'commit_id': 'a' * 64})
    assert not image.cut.final and not image.source_vector[0].end_of_input


@pytest.mark.parametrize('change', ['duplicate_progress', 'duplicate_source', 'effect_id', 'sink_id', 'missing_state'])
def test_old_manifest_never_discards_or_fabricates_missing_recovery_evidence(change):
    manifest = _checkpoint_manifest()
    if change == 'duplicate_progress':
        manifest['source_progress'].append(dict(manifest['source_progress'][0]))
    elif change == 'duplicate_source':
        manifest['participants']['sources'].append(dict(manifest['participants']['sources'][0]))
    elif change == 'effect_id':
        manifest['inflight'] = [{'request_key': 'request', 'status': 'known_completed', 'effect_ref': 'd' * 64}]
    elif change == 'sink_id':
        manifest['sink_receipts'] = [{'sink_id': 'out', 'commit_id': 'd' * 64, 'receipt_ref': 'receipt'}]
    else:
        manifest['operator_states'] = [{'occurrence_id': 'operator', 'state_ref': None}]
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        history._translate_manifest(manifest, {'sequence': 1, 'commit_id': 'a' * 64})


@pytest.mark.parametrize('finalize', [False, True])
def test_native_commit_prepares_sinks_before_sealing_final_state(tmp_path, monkeypatch, finalize):
    from types import MappingProxyType
    from demiflow.data.datasink import Datasink
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    with store_fixture(tmp_path) as (run, store, port):
        order = []
        class Sink(Datasink):
            receipt = None
            def prepare(self, blocks, context):
                order.append('prepare')
                return {'actual': blocks}
            def inspect(self, prepared, context):
                return self.receipt
            def commit(self, prepared, context):
                order.append('publish')
                self.receipt = dict(commit_id=context.commit_id, sink_id='sink', status='committed', data=prepared)
                return self.receipt
            def abort(self, prepared, context):
                raise AssertionError('successful publication aborted')
        put = StateArtifacts.put
        def state(current, *args, **kwargs):
            order.append('state')
            return put(current, *args, **kwargs)
        monkeypatch.setattr(StateArtifacts, 'put', state)
        def finished(context, prepared):
            order.append('finalize')
            with pytest.raises(TypeError):
                prepared['sink']['actual'] = 'changed'
            return MappingProxyType({'state': MappingProxyType({'actual': prepared['sink']['actual']})})
        fact = CommitCoordinator(port._action).commit(1, outputs={'sink': (Sink(), 'original')},
            position=SourcePosition('input', 1), states={'state': {'placeholder': True}},
            finalize_states=finished if finalize else None)
        assert fact['status'] == 'acked'
        assert order == (['prepare', 'finalize', 'state', 'publish'] if finalize else ['prepare', 'state', 'publish'])
        restored = StateArtifacts(run).read(fact['prepared']['state']['state'])
        assert restored == ({'actual': 'original'} if finalize else {'placeholder': True})


def test_chunk_model_membership_uses_original_work_stage(tmp_path):
    from demiflow.execution.contracts.dataflow import FitJobStage, ValueEdge
    from demiflow.execution.contracts.recovery_contract import identity
    from test_chunk_cut_contract import image
    with _bound_worker(tmp_path) as (store, service, _, work, _, _):
        coordinator = _coordinator(store, service, work)
        physical = coordinator._physical
        candidate = image()
        chunk_work, = candidate.cut.work_specs.values()
        stage = replace(physical.stages[0], stage_id=chunk_work.stage_id, partitions=(chunk_work.partition_id,))
        coordinator._physical = replace(physical, stages=(stage,),
            jobs=(FitJobStage('fit', 'e' * 64),),
            value_edges=(ValueEdge('fit', 'manifest', chunk_work.stage_id, 'model', 'model_manifest', 1),))
        try:
            digest = 'd' * 64
            bindings = {occ: digest for occ in stage.occurrences}
            for occurrence in bindings:
                service._journal.bind_source(coordinator._fence,
                    identity(['prediction', service._action.action_id, occurrence]), {'model_digest': digest})
            with pytest.raises(DataflowError, match='model membership'):
                coordinator._verify_model_bindings({}, candidate.contributions, work_specs=candidate.cut.work_specs)
            coordinator._verify_model_bindings(bindings, candidate.contributions, work_specs=candidate.cut.work_specs)
            with pytest.raises(DataflowError, match='sealed work stage'):
                coordinator._verify_model_bindings(bindings, candidate.contributions, work_specs={})
        finally:
            coordinator._physical = physical
            coordinator.close()


@pytest.mark.parametrize('failure', ['completion', 'register_reply'])
def test_failed_begin_closes_original_storage_and_stops_same_attempt_retry(tmp_path, monkeypatch, failure):
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work)
        original = service._journal.register_checkpoint_storage
        registered = []
        def register(*args, **kwargs):
            key = original(*args, **kwargs)
            registered.append(key)
            if failure == 'register_reply':
                raise OSError('registered storage response lost')
            return key
        monkeypatch.setattr(service._journal, 'register_checkpoint_storage', register)
        completed = {}
        if failure == 'completion':
            completed[work.work_id] = store.put(iter((b'not a completion',)), max_bytes=16,
                                               media_type='application/octet-stream')
        with pytest.raises((DataflowError, OSError)):
            coordinator.begin(final=False, checkpoint_storage_bytes=65536,
                work_specs={work.work_id: work}, work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
                completed_work=completed, chunk_frontiers={}, handoff_completions={})
        assert registered and coordinator._closed and not coordinator._pending
        assert coordinator.close()
        with pytest.raises(DataflowError, match='closed'):
            coordinator.begin(final=False, checkpoint_storage_bytes=65536)
