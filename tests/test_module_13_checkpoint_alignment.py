"""Checkpoint custody and history failures preserve the original durable facts."""
from dataclasses import replace

import pytest

from demiflow.execution.checkpoint import coordinator as checkpoint
from demiflow.execution.checkpoint import history
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition
from test_checkpoint_capture_registration import _coordinator, _contribution
from test_module_13_native_fixture import receipt_driver
from test_checkpoint_saved_boundary import saved_boundary
from test_module_13_native_fixture import _bound_worker
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_d import make_adapter, SINK_ID
from test_runtime_v3_w import _checkpoint_manifest
from test_physical_history_projection import original


def _known_work(work, lease):
    return dict(work_specs={work.work_id: work},
        work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
        completed_work={}, chunk_frontiers={}, handoff_completions={})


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


@pytest.mark.parametrize('reserved', [None, 65536])
def test_transaction_every_begin_path_preserves_one_owned_candidate(tmp_path, reserved):
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work, checkpoint_storage_bytes=reserved)
        try:
            membership = _known_work(work, lease)
            original = coordinator.begin(final=False, checkpoint_storage_bytes=reserved, **membership)
            with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
                coordinator.begin(final=False, checkpoint_storage_bytes=reserved, **membership)
            assert coordinator._sequence == original.sequence
            assert tuple(coordinator._pending) == (original.cut_id,)
            assert coordinator._pending[original.cut_id].request is original
        finally:
            coordinator.close()


def test_begin_cannot_reopen_participant_only_execution(tmp_path):
    with _bound_worker(tmp_path) as (store, service, _, work, _, _):
        coordinator = _coordinator(store, service, work)
        try:
            with pytest.raises(TypeError, match='required keyword-only'):
                coordinator.begin(final=False)
            with pytest.raises(DataflowError, match='explicit logical work maps'):
                coordinator.begin(final=False, work_specs=None, work_assignments=None,
                    completed_work=None, chunk_frontiers=None, handoff_completions=None)
            assert not coordinator._pending and coordinator._sequence == 0
        finally:
            coordinator.close()


def test_transaction_empty_final_candidate_uses_original_completed_scope_without_new_capture(tmp_path):
    from demiflow.execution.contracts.dataflow import RecoveryImage, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_participant_id
    from demiflow.execution.contracts.recovery_contract import identity
    from test_work_completion_contract import completion
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work, checkpoint_storage_bytes=65536)
        run = service._action.context
        try:
            cut = coordinator.begin(final=False, checkpoint_storage_bytes=65536, **_known_work(work, lease))
            done = completion(run_id=run.ref.run_id, action_id=service._action.action_id,
                attempt=run.attempt, fence=run.fence, plan_id=coordinator._physical.plan_id,
                stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
                participant_id=compute_participant_id(work.stage_id, work.partition_id),
                allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=3)
            raw = encode_wire(done, type_name='WorkCompletion', bounds=coordinator._physical.bounds)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
            value = replace(_contribution({'cut_id': cut.cut_id}, lease, work), completion_ref=ref)
            previous = RecoveryImage(identity([run.ref.run_id, service._action.action_id, cut.sequence]),
                cut, (value,), {}, (), schema='demiflow.dataflow_recovery_image.v5',
                completed_work={work.work_id: ref}, material_roots=(ref,))
            coordinator.abort(cut.cut_id, reason='finish unit fixture candidate')
            # Supply the previously authenticated image at 13's internal trust
            # boundary. This tests new P registration, not native ACK production.
            coordinator._last_image, coordinator._last_acked_sequence = previous, cut.sequence
            assert run.journal.ensure_checkpoint_plan_capacity(run.fence, service._action.action_id,
                physical_digest=coordinator._physical.plan_id)
            final = coordinator.begin(final=True, participants=(), work_specs={}, work_assignments={},
                completed_work={}, chunk_frontiers={}, handoff_completions={}, checkpoint_storage_bytes=65536)
            pending = coordinator._pending[final.cut_id]
            assert pending.inherited == (value,) and not pending.captures
            binding = service._journal.source_binding(pending.storage_key)
            unit, = binding['logical_units']
            assert (unit['stage_id'], unit['partition_id']) == (work.stage_id, work.partition_id)
            with pytest.raises(DataflowError, match='cannot acquire a new capture'):
                coordinator.register_capture(final.cut_id, logical_unit=(work.stage_id, work.partition_id),
                    works={work.work_id: work}, assignments={}, completed={work.work_id: done})
        finally:
            coordinator.close()


@pytest.mark.parametrize('failure', ['incomplete', 'charged', 'lost_reply'])
def test_transaction_final_root_requires_complete_retain_receipt_before_prepare_record(tmp_path, monkeypatch, failure):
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
        assert uncertain and set(uncertain) <= pending.uncertain_refs
        assert not set(uncertain) & pending.owned_refs.keys()
        assert all(service._journal.recoverable_driver_closure(ref, owner=value.cut_id) for ref in uncertain)
        fact, = service._journal.execution_commits(service._action.action_id)
        assert fact['status'] == 'pending' and fact['prepared'] is None and not fact['receipts']
        assert original_roots <= pending.owned_refs.keys()
        coordinator.abort_pending(registration.request, reason='retention was not confirmed')


def test_transaction_completion_reference_counts_towards_candidate_metadata_limit(tmp_path, monkeypatch):
    with saved_boundary(tmp_path) as (coordinator, _, _, _, value, _, _):
        value = replace(value, schema='demiflow.dataflow_cut_contribution.v4', local_boundary_ref=None)
        monkeypatch.setattr(checkpoint, '_MAX_CONTRIBUTION_REFS', 1)
        coordinator._validate_contribution_bounds(value)  # sink
        with pytest.raises(DataflowError, match='reference count'):
            coordinator._validate_contribution_bounds(replace(value, completion_ref=value.sinks[SINK_ID]))


def test_transaction_contribution_control_budget_is_checked_before_digest_or_retention(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work, checkpoint_storage_bytes=65536)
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


@pytest.mark.parametrize('failure', ['before_release', 'lost_reply', 'unconfirmed_reply'])
@pytest.mark.parametrize('method', ['abort', 'close'])
def test_transaction_candidate_root_cleanup_continues_and_retries_only_unknown_roots(tmp_path, monkeypatch, failure, method):
    with saved_boundary(tmp_path, rows=({'value': 4},)) as (
            coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        pending = coordinator._pending[value.cut_id]
        roots = set(pending.owned_refs)
        assert len(roots) > 1
        release = type(store).release_closure
        seen = []

        def interrupted(current, ref, *, owner):
            seen.append(ref)
            if len(seen) == 1:
                if failure != 'before_release':
                    reply = release(current, ref, owner=owner)
                    if failure == 'unconfirmed_reply':
                        return replace(reply, present=True)
                raise OSError('candidate root release is unknown')
            return release(current, ref, owner=owner)

        with monkeypatch.context() as broken:
            broken.setattr(type(store), 'release_closure', interrupted)
            with pytest.raises(ExceptionGroup, match='cleanup remains owned'):
                if method == 'abort':
                    coordinator.abort(value.cut_id, reason='stop')
                else:
                    coordinator.close()
        assert set(seen) == roots
        unknown = seen[0]
        assert set(pending.owned_refs) == {unknown}
        assert value.cut_id in coordinator._pending
        for ref in roots - {unknown}:
            assert not service._journal.recoverable_driver_closure(ref, owner=value.cut_id)
        assert bool(service._journal.recoverable_driver_closure(unknown, owner=value.cut_id)) == (
            failure == 'before_release')
        retried = []

        def retry(current, ref, *, owner):
            retried.append(ref)
            return release(current, ref, owner=owner)

        with monkeypatch.context() as restored:
            restored.setattr(type(store), 'release_closure', retry)
            assert coordinator.close()
        assert retried == [unknown]
        assert not coordinator._pending
        assert not service._journal.recoverable_driver_closure(unknown, owner=value.cut_id)


@pytest.mark.parametrize('method', ['abort', 'close'])
def test_legacy_buffer_cleanup_failure_remains_retryable(tmp_path, monkeypatch, method):
    from demiflow.execution.contracts.dataflow import CutRequest
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work)
        # Exercise defensive cleanup of an existing old pending object, without
        # reopening a removed participant-only execution entry point.
        cut = CutRequest('d' * 64, 1, 0, 0, coordinator._participants, False)
        coordinator._pending[cut.cut_id] = checkpoint._PendingCut(cut)
        refs = tuple(store.put(iter((body,)), max_bytes=len(body), media_type='application/octet-stream')
                     for body in (b'left', b'right'))
        value = replace(_contribution({'cut_id': cut.cut_id}, lease, work, buffers=refs),
                        schema='demiflow.dataflow_cut_contribution.v3',
                        work_id=None, allocation_id=None, assignment_epoch=None)
        coordinator._pending[cut.cut_id].contributions[value.participant_id] = value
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


@pytest.mark.parametrize('retired_queue', [None, {}, {'pending': ['original-unknown-effect']}])
def test_transaction_history_rejects_retired_queue_without_erasing_original_carrier(tmp_path, retired_queue):
    import copy
    import json
    from demiflow.execution.contracts.dataflow import RecoveryImage
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.recovery_contract import identity
    with saved_boundary(tmp_path) as (coordinator, registration, _, _, value, _, service):
        run, action = service._action.context, service._action
        commit_id = identity([run.ref.run_id, action.action_id, registration.request.sequence])
        image = RecoveryImage(commit_id, registration.request, (value,), {}, value.sources,
            schema='demiflow.dataflow_recovery_image.v5', resume_work_ids=(value.work_id,),
            material_roots=tuple(coordinator._contribution_roots(value)))
        carrier = dict(schema='demiflow.dataflow_cut.v5', run_id=run.ref.run_id,
            action_id=action.action_id, attempt=run.attempt, fence=run.fence,
            plan_id=coordinator._physical.plan_id, native_queue=retired_queue,
            image=json.loads(encode_wire(image, type_name='RecoveryImage', bounds=coordinator._physical.bounds)),
            residency=None)
        original = copy.deepcopy(carrier)
        # A pure historical decoder test: current writers correctly refuse to
        # create ACKs containing retired queue state, so do not bypass that gate.
        fact = dict(status='acked', action_id=action.action_id, commit_id=commit_id,
            sequence=registration.request.sequence, intent=dict(states=[checkpoint._CUT_STATE_KEY], sinks=[]),
            prepared=dict(state={checkpoint._CUT_STATE_KEY: {}}, sinks={}), receipts={})
        def read():
            return history._sealed_image(carrier, fact, {'run_id': run.ref.run_id}, action.action_id,
                                         coordinator._physical.bounds.max_control_bytes)
        if retired_queue is None:
            assert read() == image
        else:
            with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY.*Retired queue'):
                read()
        assert carrier == original


def test_transaction_latest_current_image_reads_only_its_original_acked_carrier(tmp_path, monkeypatch):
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
def test_transaction_failed_begin_closes_original_storage_and_stops_same_attempt_retry(tmp_path, monkeypatch, failure):
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work, checkpoint_storage_bytes=65536)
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
            coordinator.begin(final=False, checkpoint_storage_bytes=65536, **_known_work(work, lease))


@pytest.mark.parametrize('reply_kind', ['complete', 'foreign_operation', 'partial'])
def test_pending_handoff_preserves_each_original_scope_and_checks_receipt(reply_kind):
    """Consumer protocol test only; 14/15 integration remains separately required."""
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactReply, CutRequest
    from demiflow.execution.contracts.recovery_contract import identity
    from test_runtime_v3_d import make_bounds
    ref = ArtifactRef('a' * 64, 1, 'run', 'a' * 64, 'application/octet-stream')
    other = replace(ref, digest='b' * 64, key='b' * 64)
    request = CutRequest('c' * 64, 1, 0, 0, (), False)
    pending = checkpoint._PendingCut(request)
    original = ArtifactReply('d' * 64, True, 0)
    for root, scope in ((ref, None), (other, 'original-chunk-scope')):
        pending.owned_refs[root] = checkpoint._RetainedRoot(root, request.cut_id, scope, original)
    calls = []
    def retain(fence, root, *, owner, operation_id, allocation_scope_id, bounds, pending_commit_id):
        calls.append((root, allocation_scope_id, pending_commit_id, operation_id))
        assert fence == 'fence' and owner == request.cut_id
        return ArtifactReply('e' * 64 if reply_kind == 'foreign_operation' else operation_id,
                             reply_kind != 'partial', 0)
    coordinator = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    coordinator._action = SimpleNamespace(action_id='action')
    coordinator._fence = 'fence'
    coordinator._physical = SimpleNamespace(bounds=make_bounds())
    coordinator._commit = SimpleNamespace(journal=SimpleNamespace(retain_artifact_closure=retain))
    if reply_kind != 'complete':
        with pytest.raises(DataflowError, match='handoff is not complete'):
            coordinator._associate_pending_material(pending, 'f' * 64)
        assert not pending.pending_receipts
        assert set(pending.owned_refs) == {ref, other}
        return
    coordinator._associate_pending_material(pending, 'f' * 64)
    assert [(root, scope) for root, scope, _, _ in calls] == [(ref, None), (other, 'original-chunk-scope')]
    from dataclasses import asdict
    assert all(op == identity(['pending-cut-hold-v1', 'action', request.cut_id, commit_id, scope, asdict(root)])
               for root, scope, commit_id, op in calls)
    assert set(pending.pending_receipts) == {ref, other}
    pending.uncertain_refs.add(replace(ref, digest='0' * 64, key='0' * 64))
    with pytest.raises(DataflowError, match='unconfirmed material custody'):
        coordinator._associate_pending_material(pending, 'f' * 64)
    assert len(calls) == 2


def test_old_physical_resume_check_uses_only_authenticated_readonly_projection(original, monkeypatch):
    from contextlib import closing
    from demiflow.execution.contracts import dataflow_codec as codec
    from demiflow.execution.seal.history import load_v3_binding
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    from demiflow.execution.storage.objects import readonly_run_store
    root, action_id, marker, raw = original
    binding = load_v3_binding(marker['run_id'], root, action_id, marker)
    construct = codec._construct_payload
    def no_executable_plan(payload, name):
        assert name not in {'StageSpec', 'PhysicalDataflow'}
        return construct(payload, name)
    monkeypatch.setattr(codec, '_construct_payload', no_executable_plan)
    with closing(readonly_run_store(root, store_id=binding.original_plan_ref.store_id, bounds=sealed_read_bounds())) as store:
        report = history.validate_resume_compatibility(binding, store=store)
    assert not report.supported
    assert any('no verified current-runtime adapter' in reason for reason in report.reasons)


def test_durable_frontier_callback_carries_only_frozen_original_work_identity(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import residency
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work)
        try:
            cut = coordinator.begin(final=False, work_specs={work.work_id: work},
                work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
                completed_work={}, chunk_frontiers={}, handoff_completions={})
            contribution = _contribution({'cut_id': cut.cut_id}, lease, work)
            state = object()
            monkeypatch.setattr(residency, 'frontier', lambda *args, **kwargs: state)
            observed = []
            def proof(cut_id, partition, actual, *, work_id, assignment_epoch):
                observed.append((cut_id, partition, actual, work_id, assignment_epoch))
            def check(value):
                residency.prove_durable_contributions(coordinator._physical, cut,
                    {value.participant_id: value}, store=store, bounds=coordinator._physical.bounds,
                    transform_occurrences=frozenset(), prove_frontier=proof)
            with pytest.raises(DataflowError, match='frozen work owner'):
                check(replace(contribution, assignment_epoch=4))
            assert not observed
            check(contribution)
            assert observed == [(cut.cut_id, work.partition_id, state, work.work_id, 3)]
        finally:
            coordinator.close()


@pytest.mark.parametrize('invalid', [None, 'completed_assignment', 'foreign_attempt', 'wrong_work_key'])
def test_transaction_local_capture_uses_completed_evidence_owner_without_current_assignment(tmp_path, invalid):
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
    from test_work_completion_contract import completion
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work, checkpoint_storage_bytes=65536)
        context = service._action.context
        try:
            done = completion(run_id=context.ref.run_id, action_id=service._action.action_id,
                attempt=context.attempt, fence=context.fence, plan_id=coordinator._physical.plan_id,
                stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
                participant_id=compute_participant_id(work.stage_id, work.partition_id),
                allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=3)
            cut = coordinator.begin(final=False, checkpoint_storage_bytes=65536, **_known_work(work, lease))
            assignments = {}
            if invalid == 'completed_assignment':
                assignments[work.work_id] = (lease.allocation_id, lease.boot_id, 4)
            elif invalid == 'foreign_attempt':
                done = replace(done, attempt=context.attempt + 1)
            elif invalid == 'wrong_work_key':
                done = replace(done, action_id='another-action', work_id=compute_whole_work_id(
                    'another-action', done.plan_revision, work.stage_id, work.partition_id))
            def register():
                return coordinator.register_capture(cut.cut_id,
                    logical_unit=(work.stage_id, work.partition_id), works={work.work_id: work},
                    assignments=assignments, completed={work.work_id: done})
            if invalid is not None:
                with pytest.raises(DataflowError):
                    register()
                assert not coordinator._pending[cut.cut_id].captures
                return
            registration = register()
            assert register() is registration
            assert registration.request.work_assignments[work.work_id] == (
                lease.allocation_id, lease.boot_id, 3)
            binding = service._journal.source_binding(registration.capture_id)
            assert binding['works'] == []
            proof, = binding['completed']
            assert proof['work_id'] == work.work_id and proof['completion']['kind'] == 'inline'
            # No saver or worker execution authority was created for completion.
            assert not coordinator._pending[cut.cut_id].captured_events
            assert not coordinator._pending[cut.cut_id].saved_captures
        finally:
            coordinator.close()


def test_transaction_repeated_registration_finishes_interrupted_completion_adoption(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA, CutContribution
    from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_participant_id
    from test_work_completion_contract import completion
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        coordinator = _coordinator(store, service, work, checkpoint_storage_bytes=65536)
        run = service._action.context
        try:
            done = completion(run_id=run.ref.run_id, action_id=service._action.action_id,
                attempt=run.attempt, fence=run.fence, plan_id=coordinator._physical.plan_id,
                stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
                participant_id=compute_participant_id(work.stage_id, work.partition_id),
                allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=3)
            raw = encode_wire(done, type_name='WorkCompletion', bounds=coordinator._physical.bounds)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
            cut = coordinator.begin(final=False, checkpoint_storage_bytes=65536, **_known_work(work, lease))
            value = CutContribution(schema='demiflow.dataflow_cut_contribution.v4',
                cut_id=cut.cut_id, participant_id=done.participant_id, boot_id=done.boot_id,
                sources=(), operator_states={}, channels={}, buffers=(), effects=(), sinks={}, final=False,
                work_id=work.work_id, allocation_id=done.allocation_id, assignment_epoch=3, completion_ref=ref)
            attempts = []
            def adoption(current, cut_id, completion_ref):
                assert current is coordinator and cut_id == cut.cut_id and completion_ref == ref
                attempts.append(completion_ref)
                if len(attempts) == 1:
                    raise OSError('completion adoption interrupted')
                return value
            # Isolate registration's retry contract. Material adoption itself is
            # separately verified with the real typed provider in integration.
            monkeypatch.setattr(checkpoint.DataflowCheckpointCoordinator, 'contribute_completion', adoption)
            def register():
                return coordinator.register_capture(cut.cut_id,
                    logical_unit=(work.stage_id, work.partition_id), works={work.work_id: work},
                    assignments={}, completed={work.work_id: ref})
            with pytest.raises(OSError, match='adoption interrupted'):
                register()
            pending = coordinator._pending[cut.cut_id]
            original, = pending.captures.values()
            assert service._journal.source_binding(original.capture_id) is not None
            assert original.capture_id not in pending.saved_captures
            assert register() is original
            assert attempts == [ref, ref]
            assert pending.saved_captures[original.capture_id] == (value,)
        finally:
            coordinator.close()


@pytest.mark.parametrize('fault', [None, 'foreign_attempt', 'wrong_digest', 'unregistered', 'finalized'])
def test_driver_completed_store_requires_exact_registered_inline_completion(fault):
    import threading
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from test_chunk_contract import work, done, policy
    from test_chunk_cut_contract import cut
    from test_runtime_v3_x import make_bounds
    bounds, completed = make_bounds(), done()
    original = replace(work(completed.chunk), source_split_ids=())
    request = cut(original, handoff_completions={original.work_id: completed},
        work_assignments={original.work_id: (completed.allocation_id, completed.boot_id, completed.assignment_epoch)})
    pending = checkpoint._PendingCut(request)
    pending.storage_key = 'original-cut-purpose'
    capture_id = 'e' * 64
    pending.captures[capture_id] = checkpoint.CaptureRegistration(capture_id, 'business', request,
        (original.stage_id, original.partition_id), frozenset((original.work_id,)))
    proof = dict(kind='inline', digest=wire_digest(completed, 'WorkCompletion', bounds))
    binding = {'completed': [dict(work_id=original.work_id, completion=proof)]}
    observed, borrowed = [], object()
    def borrow(key):
        observed.append(key)
        return borrowed
    coordinator = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    coordinator._closed, coordinator._fence = False, completed.fence
    coordinator._lock = threading.RLock()
    coordinator._action = NS(action_id=completed.action_id, context=NS(
        ref=NS(run_id=completed.run_id), attempt=completed.attempt, fence=completed.fence,
        journal=NS(source_binding=lambda key: binding if key == capture_id else None)))
    coordinator._physical = NS(plan_id=completed.plan_id, bounds=bounds,
        chunk_policies={completed.chunk.domain_id: policy()})
    coordinator._pending, coordinator._store = {request.cut_id: pending}, NS(for_checkpoint=borrow)
    if fault == 'foreign_attempt':
        completed = replace(completed, attempt=completed.attempt + 1)
    elif fault == 'wrong_digest':
        proof['digest'] = '0' * 64
    elif fault == 'unregistered':
        pending.captures.clear()
    elif fault == 'finalized':
        pending.chunk_projection = object()
    if fault is not None:
        with pytest.raises(DataflowError, match='FENCED'):
            coordinator.completed_capture_store(capture_id, completion=completed)
        assert not observed
    else:
        assert coordinator.completed_capture_store(capture_id, completion=completed) is borrowed
        assert coordinator.completed_capture_store(capture_id, completion=completed) is borrowed
        assert observed == [pending.storage_key]
        assert not pending.contributions and not pending.captured_events and not pending.driver_completed


def test_transaction_prepared_carrier_root_projection_preserves_material_and_evidence_roles(tmp_path):
    import json
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import RecoveryImage
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    with saved_boundary(tmp_path) as (coordinator, registration, _, _, value, store, service):
        from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
        from test_work_completion_contract import completion
        run = service._action.context
        work = registration.request.work_specs[value.work_id]
        done = completion(run_id=run.ref.run_id, action_id=service._action.action_id,
            attempt=run.attempt, fence=run.fence, plan_id=coordinator._physical.plan_id,
            stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
            participant_id=value.participant_id, allocation_id=value.allocation_id,
            boot_id=value.boot_id, assignment_epoch=value.assignment_epoch, sinks=value.sinks)
        raw = encode_wire(done, type_name='WorkCompletion', bounds=coordinator._physical.bounds)
        audit = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        value = replace(value, schema='demiflow.dataflow_cut_contribution.v4',
                        local_boundary_ref=None, completion_ref=audit)
        material = tuple(value.sinks.values())
        image = RecoveryImage('c' * 64, registration.request, (value,), {}, value.sources,
            schema='demiflow.dataflow_recovery_image.v5', completed_work={value.work_id: audit},
            material_roots=material, evidence_refs=(audit,))
        carrier = dict(schema='demiflow.dataflow_cut.v6', run_id=run.ref.run_id,
            action_id=service._action.action_id, attempt=run.attempt, fence=run.fence,
            plan_id=coordinator._physical.plan_id,
            image=json.loads(encode_wire(image, type_name='RecoveryImage', bounds=coordinator._physical.bounds)),
            residency=None)
        # No ACK, journal fact, fake coordinator or live store is passed to this
        # pure projection. The caller has independently authenticated the carrier.
        assert history.checkpoint_material_roots(carrier, bounds=coordinator._physical.bounds) == (material, (audit,))
        from demiflow.execution.checkpoint.residency import finite_metadata
        carrier['residency'] = finite_metadata(active_stages=('stage',), completed_stages=(),
            phase_done=False, finite_seals={'channel': audit}, satisfied_splits=())
        with pytest.raises(DataflowError, match='declared material role'):
            history.checkpoint_material_roots(carrier, bounds=coordinator._physical.bounds)


def test_legacy_carrier_projects_only_typed_slots_never_cursor_business_json():
    import json
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import ArtifactRef, CutRequest, CutContribution, SourceCursor
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    material = ArtifactRef('a' * 64, 8, 'store', 'a' * 64, 'application/octet-stream')
    lookalike = ArtifactRef('b' * 64, 8, 'store', 'b' * 64, 'application/octet-stream')
    cursor = SourceCursor('d' * 64, {'ordinary_business_value': asdict(lookalike)}, 0, False, None, (material,))
    cut = CutRequest('c' * 64, 1, 0, 0, ('worker',), False)
    value = CutContribution(cut.cut_id, 'worker', 'boot', (cursor,), {}, {}, (), (), {}, False)
    def payload(value, kind):
        return json.loads(encode_wire(value, type_name=kind, bounds=bounds))['payload']
    carrier = dict(schema='demiflow.dataflow_cut.v3', cut=payload(cut, 'CutRequest'),
        contributions=[payload(value, 'CutContribution')], **{'dataflow.sources.v3': [payload(cursor, 'SourceCursor')]})
    assert history.checkpoint_material_roots(carrier, bounds=bounds) == ((material,), ())
    with pytest.raises(DataflowError, match='unexpected fields'):
        history.checkpoint_material_roots({**carrier, 'unregistered_material': asdict(lookalike)}, bounds=bounds)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        history.checkpoint_material_roots(carrier, bounds=replace(bounds, max_control_bytes=64))


@pytest.mark.parametrize('carrier', [
    {'schema': 'unknown-checkpoint'},
    _checkpoint_manifest(),
])
def test_unprojectable_native_material_blocks_full_gc(carrier):
    from test_runtime_v3_x import make_bounds
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY.*complete typed material'):
        history.checkpoint_material_roots(carrier, bounds=make_bounds())


def _dynamic_chunk_capture_case():
    """Exercise 13 admission with real DTOs and an observed native reply boundary."""
    import threading
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.contracts.local_boundary import checkpoint_logical_unit_id
    from test_chunk_contract import chunk, work, policy, frontier
    from test_chunk_cut_contract import cut
    from test_runtime_v3_x import make_bounds
    old = replace(work(), source_split_ids=())
    current = replace(work(chunk(1)), source_split_ids=())
    source = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(
        'action-1', 0, 'source-stage', 'source-part'), 'source-stage', 'source-part',
        ('b' * 64,), ())
    from test_runtime_v3_d import make_graph, make_physical
    from test_module_13_input_gap_contracts import FakeStore
    from demiflow.execution.contracts.dataflow import SourceSplit, SourceSnapshot
    store=FakeStore();graph=make_graph('action-1',kinds=('source','terminal'))
    graph=replace(graph,nodes=tuple(replace(node,occurrence_id=occ) for node,occ in
        zip(graph.nodes,('d'*64,'e'*64))),edges=(),sources=('d'*64,),terminals=('e'*64,))
    physical=make_physical('action-1',graph,store,plan_revision=0,bounds=make_bounds())
    stages=(replace(physical.stages[0],stage_id='source-stage',partitions=('source-part',),occurrences=('d'*64,)),
        replace(physical.stages[0],stage_id=old.stage_id,partitions=(old.partition_id,),occurrences=('e'*64,)))
    cp = policy(occurrences=('d' * 64, 'e' * 64))
    before = frontier()
    request = cut(old, source, chunk_frontiers={cp.domain_id: before})
    pending = checkpoint._PendingCut(request)
    pending.storage_key = 'f' * 64
    for stage in stages:
        for part in stage.partitions:
            key = checkpoint_logical_unit_id(plan_revision=0, stage_id=stage.stage_id, partition_id=part)
            pending.logical_units[key] = dict(stage_id=stage.stage_id, partition_id=part)
    bindings, attempts, fail = {}, [], []
    def register(fence, *, cut_key, capture_key, binding, bounds):
        attempts.append(binding)
        previous = bindings.setdefault(capture_key, binding)
        if previous != binding:
            raise DataflowError('FENCED', 'Native registration changed its original binding')
        if fail:
            fail.pop()
            raise OSError('original native reply lost')
    coordinator = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    coordinator._closed, coordinator._fence, coordinator._route_epoch = False, 'fence', 0
    coordinator._lock, coordinator._last_image = threading.RLock(), None
    coordinator._action = NS(action_id='action-1', context=NS(ref=NS(run_id='run'),
        attempt=1, fence='fence', journal=NS(register_checkpoint_capture=register)))
    coordinator._physical = replace(physical,schema='demiflow.physical_dataflow.v7',stages=stages,
        chunk_policies={cp.domain_id:cp},checkpoint_storage_bytes=65536,
        sources=(SourceSnapshot('d'*64,'range',{'count':100},True,'seek',None),),
        splits=(SourceSplit('b'*64,'d'*64,{}, {},None,'local'),))
    coordinator._store=store
    coordinator._pending = {request.cut_id: pending}
    def admit(value, observed):
        return coordinator.register_capture(request.cut_id, logical_unit=(value.stage_id, value.partition_id),
            works={value.work_id: value}, assignments={value.work_id: ('allocation', 'boot', 3)}, completed={},
            chunk_frontiers={cp.domain_id: observed}, handoff_completions={})
    return coordinator, pending, old, current, source, before, admit, bindings, attempts, fail


def test_chunk_units_freeze_actual_work_and_preserve_terminal_context():
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    c, pending, old, current, source, before, admit, bindings, attempts, _ = _dynamic_chunk_capture_case()
    delivery = replace(before, next_chunk_ordinal=1, released_position=(0, 1), head_output_rows=1)
    terminal = admit(current, delivery)
    assert terminal.work_ids == {current.work_id}
    assert set(terminal.request.work_specs) == {current.work_id}
    assert old.work_id not in terminal.request.work_specs
    assert pending.initial_request.work_specs[old.work_id] == old
    with pytest.raises(DataflowError, match='logical scope'):
        c._require_capture_scope(pending)
    later = replace(delivery, next_chunk_ordinal=2, released_position=(0, 2), head_output_rows=0,
                    source_cursors=(current.chunk.end_cursor,))
    upstream = admit(source, later)
    assert upstream.work_ids == {source.work_id}
    assert set(upstream.request.work_specs) == {current.work_id, source.work_id}
    assert terminal.request is not upstream.request
    fixed = upstream.request.chunk_frontiers[before.domain_id]
    assert (fixed.next_chunk_ordinal, fixed.released_position, fixed.head_output_rows) == (1, (0, 1), 1)
    assert fixed.source_cursors == later.source_cursors
    assert terminal.request.chunk_frontiers[before.domain_id].source_cursors == ()
    c._require_capture_scope(pending)
    assert admit(current, delivery) is terminal
    assert pending.request is upstream.request  # Old registration retry cannot roll back newer context.
    assert bindings[terminal.capture_id]['request_digest'] == wire_digest(
        terminal.request, 'CutRequest', c._physical.bounds)
    assert [value['work_id'] for value in bindings[upstream.capture_id]['works']] == [source.work_id]
    with pytest.raises(DataflowError, match='retry changed'):
        admit(old, delivery)
    assert len(attempts) == 3


def test_later_gap_receiver_keeps_immutable_native_context_and_original_business_boundary(monkeypatch):
    """Retry the original native registration with actual v8 frozen gap facts."""
    from demiflow.execution.contracts.dataflow import thaw_json
    from test_module_13_input_gap_contracts import gap_fixture
    c,pending,works,boundary,gap,original,_,_,bindings=gap_fixture(monkeypatch)
    request=pending.request
    business={key:value for key,value in pending.captures.items() if value.role=='business'}
    pending.captures.pop(original.capture_id)
    bindings.pop(original.capture_id)
    journal=c._action.context.journal
    native=journal.register_checkpoint_capture
    attempts=[];fail=[True]
    def register_native(fence, **kw):
        attempts.append(kw['binding'])
        native(fence,**kw)
        if fail:
            fail.pop();raise OSError('original native reply lost')
    journal.register_checkpoint_capture=register_native
    current=works['c']
    def register():
        return c._register_material_capture(pending,(current.stage_id,current.partition_id),
            {current.work_id:current},{current.work_id:('later-allocation','later-boot',4)},gap)
    with pytest.raises(OSError,match='native reply lost'):register()
    assert original.capture_id not in pending.captures
    result=register()
    assert result.request is None and result.work_ids=={current.work_id}
    assert result.native_binding['cut_id']==request.cut_id
    assert result.native_binding['works'][0]['assignment_epoch']==4
    assert thaw_json(result.native_binding)==bindings[result.capture_id]
    assert register() is result and pending.request is request
    assert all(pending.captures[key] is value for key,value in business.items())
    with pytest.raises(TypeError):result.native_binding['gap']['route_epoch']=2
    changed=thaw_json(gap);changed['start_range']['blocks'][0]['rows']=[[0,1]]
    with pytest.raises(DataflowError):
        c._register_material_capture(pending,(current.stage_id,current.partition_id),
            {current.work_id:current},{current.work_id:('later-allocation','later-boot',4)},changed)
    pending.local_boundaries[current.work_id]=boundary
    before=len(attempts)
    with pytest.raises(DataflowError,match='unfinished frozen downstream'):register()
    assert len(attempts)==before


def test_natural_completion_preserves_earlier_members_of_same_capture(tmp_path, monkeypatch):
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import WorkerEvent, WORK_COMPLETION_MEDIA, thaw_json
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V3
    from test_chunk_contract import done
    from test_chunk_cut_contract import image

    c, pending, old, current, _, before, _, _, _, _ = _dynamic_chunk_capture_case()
    completed = (done(old.chunk), done(current.chunk))
    c._physical = replace(c._physical, plan_id=completed[0].plan_id)
    with store_fixture(tmp_path) as (_, store, _):
        c._store = store
        refs, contributions = {}, {}
        for value in completed:
            raw = encode_wire(value, type_name='WorkCompletion', bounds=c._physical.bounds)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
            refs[value.work_id] = ref
            template = image().contributions[0]
            contributions[ref] = replace(template, work_id=value.work_id,
                participant_id=value.participant_id, allocation_id=value.allocation_id,
                boot_id=value.boot_id, assignment_epoch=value.assignment_epoch,
                sources=(), chunk=value.chunk, completion_ref=ref,
                local_boundary_ref=replace(template.local_boundary_ref, media_type=LOCAL_BOUNDARY_MEDIA_V3))

        def adopted(owner, cut_id, ref):
            # Isolate this module's capture retirement bookkeeping after its
            # completion adoption. Registration and events still authenticate
            # the real immutable completion bytes and original work owner.
            assert owner is c and cut_id == pending.request.cut_id
            return contributions[ref]

        monkeypatch.setattr(checkpoint.DataflowCheckpointCoordinator, 'contribute_completion', adopted)
        def register():
            return c.register_capture(pending.request.cut_id,
                logical_unit=(old.stage_id, old.partition_id),
                works={old.work_id: old, current.work_id: current},
                assignments={current.work_id: ('allocation', 'boot', 3)},
                completed={old.work_id: refs[old.work_id]},
                chunk_frontiers={before.domain_id: before},
                handoff_completions={old.work_id: refs[old.work_id]})
        registration = register()
        assert pending.saved_captures[registration.capture_id] == (contributions[refs[old.work_id]],)
        value = completed[1]
        event = WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_completed', '1' * 64,
            value.run_id, value.attempt, value.fence, value.allocation_id, value.boot_id,
            value.plan_revision, 'scope', 1, None, dict(cut_id=pending.request.cut_id,
                capture_id=registration.capture_id, completion_ref=asdict(refs[value.work_id])),
            value.work_id, value.assignment_epoch)
        for _ in range(2):
            assert c.contribute_completed_capture(event) is contributions[refs[current.work_id]]
            assert register() is registration
            assert {item.work_id: item for item in pending.saved_captures[registration.capture_id]} == {
                old.work_id: contributions[refs[old.work_id]],
                current.work_id: contributions[refs[current.work_id]]}
        before_rejection = pending.saved_captures[registration.capture_id]
        with pytest.raises(DataflowError, match='FENCED'):
            c.contribute_completed_capture(replace(event, assignment_epoch=4, payload=thaw_json(event.payload)))
        assert pending.saved_captures[registration.capture_id] == before_rejection


def test_lost_chunk_registration_reply_keeps_exact_request_without_authority():
    c, pending, _, current, source, before, admit, bindings, attempts, fail = _dynamic_chunk_capture_case()
    with pytest.raises(DataflowError, match='terminal delivery'):
        admit(source, before)
    assert not pending.capture_plans and not bindings
    initial = pending.request
    fail.append(True)
    with pytest.raises(OSError, match='reply lost'):
        admit(current, before)
    assert len(bindings) == len(pending.capture_plans) == 1
    assert not pending.captures and pending.request is initial
    with pytest.raises(DataflowError, match='registration remains unconfirmed'):
        admit(source, before)
    registration = admit(current, before)
    assert attempts[0] == attempts[1]
    assert registration.request is pending.request
    admit(source, before)
    c._require_capture_scope(pending)


@pytest.mark.parametrize('fault', [None, 'different_digest', 'wrong_owner', 'captured_first', 'changed_native'])
def test_active_capture_completion_uses_same_driver_save_and_immutable_registration(fault):
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from test_chunk_contract import done
    c, pending, _, current, _, before, admit, bindings, _, _ = _dynamic_chunk_capture_case()
    registration = admit(current, before)
    completed = done(current.chunk)
    c._physical = replace(c._physical, plan_id=completed.plan_id)
    c._action.context.journal.source_binding = bindings.get
    borrowed, calls = object(), []
    def borrow(key):
        calls.append(key)
        return borrowed
    c._store = NS(for_checkpoint=borrow)
    event = WorkerEvent('demiflow.dataflow_event.v6', 'checkpoint_completed', '1' * 64,
        completed.run_id, completed.attempt, completed.fence, completed.allocation_id,
        completed.boot_id, 0, 'scope', 1, None, dict(cut_id=pending.request.cut_id,
        capture_id=registration.capture_id, completion_digest=wire_digest(completed, 'WorkCompletion', c._physical.bounds)),
        completed.work_id, completed.assignment_epoch)
    captured = replace(event, schema='demiflow.dataflow_event.v4', kind='checkpoint_captured', payload=dict(
        cut_id=pending.request.cut_id, capture_id=registration.capture_id, boundary_digest='2' * 64,
        output_frontier=dict(work_id=completed.work_id, outputs=[])))
    if fault == 'different_digest':
        event = replace(event, payload=dict(event.payload, completion_digest='0' * 64))
    elif fault == 'wrong_owner':
        event = replace(event, assignment_epoch=4)
    elif fault == 'captured_first':
        c.observe_captured(captured)
    elif fault == 'changed_native':
        bindings[registration.capture_id]['request_digest'] = '0' * 64
    if fault is not None:
        with pytest.raises(DataflowError, match='FENCED'):
            c.bind_completed_capture(event, completion=completed)
        assert not pending.completed_captures and not calls
        return
    with pytest.raises(DataflowError, match='inline completion registration'):
        c.completed_capture_store(registration.capture_id, completion=completed)
    request = c.bind_completed_capture(event, completion=completed)
    assert c.bind_completed_capture(event, completion=completed) is request
    assert request.handoff_completions[completed.work_id] == completed
    assert registration.request.handoff_completions == {}
    assert pending.captures[registration.capture_id] is registration
    assert bindings[registration.capture_id]['completed'] == []
    assert len(bindings[registration.capture_id]['works']) == 1
    assert c.completed_capture_store(registration.capture_id, completion=completed) is borrowed
    assert c.completed_capture_store(registration.capture_id, completion=completed) is borrowed
    assert calls == [pending.storage_key]
    assert not pending.contributions and not pending.driver_completed  # No fabricated saver exit.
    with pytest.raises(DataflowError, match='adopted natural completion'):
        c.observe_captured(captured)
    with pytest.raises(DataflowError, match='original driver saver binding'):
        c.contribute_completed_capture(event)


@pytest.mark.parametrize('fault', [None, 'logical_budget', 'record_id', 'source_position'])
def test_reliable_source_proof_checks_actual_records_beyond_forest_statistics(fault):
    from demiflow.execution.checkpoint.chunk_projection import _Material
    from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit, SourceCursor, WorkChunk
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.contracts.record_codec import frame_parts
    from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA
    from test_runtime_v3_s import FakeStore, make_bounds
    from test_runtime_v3_d import make_graph, make_physical, make_record
    from test_chunk_contract import policy
    bounds, store = make_bounds(), FakeStore()
    graph = make_graph('action')
    physical = make_physical('action', graph, store, partitions=('source',), bounds=bounds)
    source = physical.stages[0].occurrences[0]
    snapshot = SourceSnapshot(source, 'range', {'count': 2}, True, 'seek', None)
    locator = dict(start=0, end=2)
    split = SourceSplit(identity([source, locator]), source, locator, {'next': 0}, None, 'local')
    position = {'next': 1 if fault == 'source_position' else 0}
    record = replace(make_record(0, {'id': 0}, bounds), source_position=position,
        record_id='e' * 64 if fault == 'record_id' else identity([source, split.split_id, position]))
    size, parts = frame_parts(record, bounds)
    try:
        ref = store.put(parts, max_bytes=size, media_type=RECORDS_MEDIA)
    finally:
        parts.close()
    forest = SegmentForest(store, bounds)
    forest.append(ref, rows=1)
    root = forest.seal()
    cp = policy(occurrences=physical.stages[0].occurrences, source_split_ids=(split.split_id,),
                max_input_bytes=1 if fault == 'logical_budget' else record.encoded_bytes)
    assert forest.bytes > cp.max_input_bytes  # Reliable representation legitimately grows.
    start = SourceCursor(split.split_id, {'next': 0}, 0, False, None, ())
    chunk = WorkChunk('demiflow.work_chunk.v1', cp.domain_id, 0, 0, root, start,
        replace(start, offset={'next': 1}, next_sequence=1), 1, forest.bytes, False)
    physical = replace(physical, schema='demiflow.physical_dataflow.v7', sources=(snapshot,), splits=(split,),
        checkpoint_storage_bytes=65536, chunk_policies={cp.domain_id: cp})
    proof = _Material(store, bounds)
    if fault is None:
        proof.source(chunk, physical=physical, retained=())
        assert len(proof.verified_sources) == 1
        proof.source(chunk, physical=physical, retained=())
        assert len(proof.verified_sources) == 1
    else:
        with pytest.raises(DataflowError, match='logical bytes|range or identity|ordered range'):
            proof.source(chunk, physical=physical, retained=())
        assert not proof.verified_sources


def test_whole_completed_boundary_projects_and_inherits_v7_without_rewriting_history():
    from demiflow.execution.contracts.dataflow import ArtifactRef, CutContribution, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
    from test_work_completion_contract import completion, cut_for
    def ref(key, media='application/json'):
        return ArtifactRef(key * 64, 1, 'store', key * 64, media)
    original = ref('a', 'application/vnd.demiflow.completed_boundary.v1')
    state, saved = ref('b'), ref('c', 'application/x-demiflow-local-boundary-v4')
    completed_ref = ref('d', WORK_COMPLETION_MEDIA)
    value = completion(schema='demiflow.work_completion.v2', boundary_ref=original, operator_states={'kernel': state})
    cut = cut_for(value)
    contribution = CutContribution(cut.cut_id, value.participant_id, value.boot_id,
        (), value.operator_states, {}, (), (), {}, True, schema='demiflow.dataflow_cut_contribution.v7',
        work_id=value.work_id, allocation_id=value.allocation_id, assignment_epoch=value.assignment_epoch,
        completion_ref=completed_ref, local_boundary_ref=saved)
    coordinator = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    image = coordinator._project_whole_image('e' * 64, cut, (contribution,), (), {}, None, None)
    assert image.schema == 'demiflow.dataflow_recovery_image.v7'
    assert set(image.material_roots) == {state, saved, completed_ref}
    coordinator._last_image, coordinator._participants = image, (value.participant_id,)
    final = replace(cut, cut_id='f' * 64, sequence=cut.sequence + 1, participants=(),
                    work_specs={}, work_assignments={})
    inherited = coordinator._inherit_whole_participants(final, None)
    assert inherited == (contribution,)
    again = coordinator._project_whole_image('0' * 64, final, inherited, (), {}, None, None)
    assert again.schema == image.schema and again.contributions[0] is contribution
    assert again.contributions[0].cut_id == cut.cut_id  # Exact prior ACK, no fake new capture.
    legacy_value = completion(partition_id='partition-2',
        work_id=compute_whole_work_id(value.action_id, 0, value.stage_id, 'partition-2'),
        participant_id=compute_participant_id(value.stage_id, 'partition-2'))
    legacy_cut = cut_for(legacy_value)
    legacy = replace(contribution, schema='demiflow.dataflow_cut_contribution.v4',
        cut_id=legacy_cut.cut_id, participant_id=legacy_value.participant_id, work_id=legacy_value.work_id,
        operator_states={}, local_boundary_ref=None, completion_ref=ref('1', WORK_COMPLETION_MEDIA))
    old = coordinator._project_whole_image('2' * 64, legacy_cut, (legacy,), (), {}, None, None)
    assert old.schema == 'demiflow.dataflow_recovery_image.v5'
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        coordinator._project_whole_image('3' * 64, cut, (contribution, legacy), (), {}, None, None)


@pytest.mark.parametrize("planned_capture", [True, False])
def test_whole_completion_consumer_keeps_verified_boundary_and_same_p_across_retain_retry(monkeypatch, planned_capture):
    """13 orchestration at 11's verified return and 14's receipt boundaries."""
    import threading
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts import local_boundary as local
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire, wire_digest, compute_whole_work_id, compute_participant_id
    from demiflow.execution.exchange import local_capture
    from test_runtime_v3_s import FakeStore, make_bounds
    from test_runtime_v3_d import make_graph, make_physical
    from test_work_completion_contract import completion, cut_for
    bounds, store = make_bounds(), FakeStore()
    graph = make_graph('action-1', kinds=('terminal',))
    physical = make_physical('action-1', graph, store, partitions=('p0',), plan_revision=0, bounds=bounds)
    state = store.put(iter((b'{}',)), max_bytes=2, media_type='application/json')
    original = store.put(iter((b'{}',)), max_bytes=2, media_type='application/vnd.demiflow.completed_boundary.v1')
    value = completion(schema='demiflow.work_completion.v2', boundary_ref=original,
        operator_states={'kernel': state}, plan_id=physical.plan_id, stage_id='stage-0', partition_id='p0',
        work_id=compute_whole_work_id('action-1', 0, 'stage-0', 'p0'),
        participant_id=compute_participant_id('stage-0', 'p0'))
    request = cut_for(value)
    pending = checkpoint._PendingCut(request)
    pending.storage_key = 'f' * 64 if planned_capture else None
    raw = encode_wire(value, type_name='WorkCompletion', bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
    borrowed, calls, held = NS(put=store.put, read=store.read, inspect=store.inspect), [], set()
    store.for_checkpoint = lambda key: borrowed
    selected_store = borrowed if planned_capture else store
    def verified(completed, *, cut, work, graph, physical, store, bounds):
        assert completed == value and store is selected_store and work.work_id == value.work_id
        calls.append(completed)
        boundary = dict(schema='demiflow.local_boundary.v4', cut_id=cut.cut_id, work_id=value.work_id,
            plan_revision=0, inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=['kernel'],
            prefix=dict(inputs=[], outputs=[], output_positions=[]),
            completed_digest=wire_digest(value, 'WorkCompletion', bounds))
        raw = local.encode_local_boundary(boundary, bounds=bounds)
        saved = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-local-boundary-v4')
        digest = local.local_boundary_digest(**{key: boundary[key] for key in
            ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs', 'prefix', 'completed_digest')},
            state_digests={'kernel': state.digest}, bounds=bounds)
        return saved, local.decode_local_boundary(raw, bounds=bounds), digest
    monkeypatch.setattr(local_capture, 'bind_completed_boundary', verified, raising=False)
    c = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    c._closed, c._fence, c._lock = False, value.fence, threading.RLock()
    c._action = NS(action_id=value.action_id, context=NS(ref=NS(run_id=value.run_id), attempt=1, fence=value.fence))
    c._physical, c._store, c._pending = physical, store, {request.cut_id: pending}
    monkeypatch.setattr(type(c), '_boundary_graph', lambda self: graph)
    failures = [True]
    def retain(self, candidate, root):
        if failures:
            failures.pop()
            raise OSError('original retain interrupted')
        held.add(root)
    monkeypatch.setattr(type(c), '_retain_pending_root', retain)
    with pytest.raises(OSError, match='retain interrupted'):
        c.contribute_completion(request.cut_id, ref)
    assert not pending.contributions and len(calls) == 1
    saved = pending.completion_contributions[value.participant_id]
    assert saved.schema == 'demiflow.dataflow_cut_contribution.v7'
    assert saved.operator_states == value.operator_states and saved.local_boundary_ref is not None
    assert value.work_id in pending.local_boundaries
    assert c.contribute_completion(request.cut_id, ref) is saved
    assert len(calls) == 1 and held == {ref, saved.local_boundary_ref, state}
    assert not pending.captured_events and not pending.driver_completed


@pytest.mark.parametrize('changed', [False, True])
def test_absent_terminal_inherits_only_unchanged_original_ack_delivery(changed):
    from test_chunk_cut_contract import image
    c, pending, _, _, source, before, admit, bindings, _, _ = _dynamic_chunk_capture_case()
    # _last_image is 13's authenticated ACK trust boundary. This component
    # checks that admission cannot change that delivery fact or invent an owner.
    c._last_image = image()
    pending.logical_units = {key: value for key, value in pending.logical_units.items()
                             if value['stage_id'] == source.stage_id}
    observed = replace(before, next_chunk_ordinal=1) if changed else before
    if changed:
        with pytest.raises(DataflowError, match='terminal delivery boundary'):
            admit(source, observed)
        assert not pending.captures and not bindings
    else:
        registration = admit(source, observed)
        assert registration.work_ids == {source.work_id}
        assert set(registration.request.work_specs) == {source.work_id}
        delivery = registration.request.chunk_frontiers[before.domain_id]
        original = c._last_image.chunk_frontiers[before.domain_id]
        assert (delivery.next_chunk_ordinal, delivery.head_output_rows, delivery.released_position) == (
            original.next_chunk_ordinal, original.head_output_rows, original.released_position)
        c._require_capture_scope(pending)
        assert len(bindings) == 1  # No invented terminal capture or WorkerEvent.


@pytest.mark.parametrize('rows', [0, 2])
def test_real_whole_completion_proof_keeps_original_terminal_output_through_final_inheritance(monkeypatch, rows):
    """Real 11/12/16 readers verify 13's proof inputs, including nonempty output."""
    from dataclasses import asdict
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts import local_boundary as local
    from demiflow.execution.contracts.dataflow import CutContribution, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire, wire_digest
    from demiflow.execution.exchange.local_capture import persist_completion_boundary, bind_completed_boundary
    from test_module_11_whole_boundary import original, completion
    from output_v4_fixtures import write_rows
    from test_runtime_v3_k import FakeStore
    items = list(original())
    # This component store supplies the real bounded writer's scratch API.
    items[1] = FakeStore()
    bounds, store, graph, physical, cut, work, facts = items
    facts['store'] = store
    sink_id = graph.nodes[0].kernel.configuration.get('sink_id', graph.nodes[0].kernel.kind)
    manifest = write_rows([{'v': value} for value in range(rows)], action_id=graph.action_id,
        sink_id=sink_id, work=work, store=store, bounds=bounds)
    output = facts['outputs'][0]
    output.update(rows=rows, end_output=rows, data_ref=asdict(manifest) if rows else None)
    output['output_id'] = local.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    done = replace(completion(items, persist_completion_boundary(**facts)), sinks={sink_id: manifest})
    local_ref, boundary, digest = bind_completed_boundary(done, cut=cut, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
    contribution = CutContribution(cut.cut_id, done.participant_id, done.boot_id, (), {}, {}, (), (),
        done.sinks, False, schema='demiflow.dataflow_cut_contribution.v7', work_id=work.work_id,
        allocation_id=done.allocation_id, assignment_epoch=done.assignment_epoch,
        completion_ref=ref, local_boundary_ref=local_ref)
    c = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    c._physical, c._store, c._last_boundary_proof = physical, store, None
    c._action = NS(action_id=graph.action_id, context=NS(ref=NS(run_id=done.run_id), attempt=done.attempt))
    monkeypatch.setattr(type(c), '_boundary_graph', lambda self: graph)
    pending = checkpoint._PendingCut(cut)
    pending.contributions[done.participant_id] = contribution
    pending.local_boundaries[work.work_id] = boundary
    pending.boundary_digests[work.work_id] = digest
    proof = c._prove_local_candidate(pending)
    assert proof.completed_digests[work.work_id] == wire_digest(done, 'WorkCompletion', bounds)
    assert not pending.captured_events
    image = c._project_whole_image('1' * 64, cut, (contribution,), (), {}, None, None)
    assert c._verify_confirmed_boundaries(image).completed_digests == proof.completed_digests
    c._last_boundary_proof = proof
    final = replace(cut, cut_id='2' * 64, sequence=cut.sequence + 1, final=True,
                    participants=(), work_specs={}, work_assignments={})
    inherited = checkpoint._PendingCut(final)
    inherited.inherited = (contribution,)
    assert c._prove_local_candidate(inherited).completed_digests == proof.completed_digests
    image = c._project_whole_image('3' * 64, final, (contribution,), (), {}, None, None)
    assert c._verify_confirmed_boundaries(image).completed_digests == proof.completed_digests
    assert image.contributions[0] is contribution and contribution.cut_id == cut.cut_id


@pytest.mark.parametrize('storage_bytes,register,residency_kind,handoff', [
    (None, False, 'finite', None), (1 << 20, False, 'finite', None),
    (1 << 20, True, 'finite', None), (None, False, 'durable', None),
    (1 << 20, True, 'finite', 'after_prepared'),
    (1 << 20, True, 'finite', 'after_sink_commit_before_receipt'),
    (1 << 20, True, 'finite', 'missing_close_proof'),
    (1 << 20, True, 'finite', 'retirement_reply_lost'),
])
def test_transaction_native_whole_v2_completion_uses_original_p_ack_and_recovery(
        tmp_path, monkeypatch, storage_bytes, register, residency_kind, handoff):
    """Actual 13/14/15 candidate custody and original ACK, without a live capture."""
    from demiflow.execution.contracts import local_boundary as local
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, encode_wire, compute_participant_id
    from demiflow.execution.exchange.local_capture import persist_completion_boundary
    from demiflow.execution.checkpoint.residency import finite_metadata
    from test_module_13_native_fixture import _bound_worker
    from test_checkpoint_capture_registration import _coordinator, _membership
    from test_work_completion_contract import completion
    from test_runtime_v3_d import make_adapter, SINK_ID
    from output_v4_fixtures import write_rows
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        c = _coordinator(store, service, work, checkpoint_storage_bytes=storage_bytes)
        try:
            physical, graph, run = c._physical, c._boundary_graph(), service._action.context
            bounds = physical.bounds
            manifest = write_rows([{'v': 7}, {'v': 8}], action_id=graph.action_id, sink_id=SINK_ID,
                work=work, store=store, bounds=bounds)
            output = dict(output_id='0' * 64, occurrence_id=graph.terminals[0],
                partition_id=work.partition_id, output_port='main', start_output=0, end_output=2,
                rows=2, data_ref=artifact_reference_fields(manifest), input_slices=[], blocks=[])
            output['output_id'] = local.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
            boundary = persist_completion_boundary(work=work, inputs=[], outputs=[output],
                pending_inputs=[], gaps=[], prefix=dict(inputs=[], outputs=[], output_positions=[]),
                state_ids=[], store=store, bounds=bounds)
            done = completion(schema='demiflow.work_completion.v2', boundary_ref=boundary,
                run_id=run.ref.run_id, action_id=graph.action_id, attempt=run.attempt, fence=run.fence,
                plan_id=physical.plan_id, stage_id=work.stage_id, partition_id=work.partition_id,
                work_id=work.work_id, participant_id=compute_participant_id(work.stage_id, work.partition_id),
                allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=3,
                sinks={SINK_ID: manifest})
            raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
            assert store.retain_closure(ref, owner='original-natural-producer').present is True
            residency = finite_metadata(active_stages=(work.stage_id,), completed_stages=(),
                phase_done=True, satisfied_splits=(), finite_seals={}, pending_partitions=())
            if residency_kind == 'durable':
                from demiflow.execution.checkpoint.residency import durable_metadata, DURABLE_SCHEMA
                residency = durable_metadata(physical, schema=DURABLE_SCHEMA, epoch=0,
                    active_stages=(work.stage_id,), active_partitions=(work.partition_id,),
                    visited=set(), completed=set(), phase_done=True, finite_seals={},
                    satisfied_splits=(), deliveries={}, edge_eoi=(), satisfied_inputs=(), bounds=bounds)
            cut = c.begin(final=False, checkpoint_storage_bytes=storage_bytes,
                          residency=residency, **_membership(work, lease))
            pending = c._pending[cut.cut_id]
            if storage_bytes is not None:
                with pytest.raises(DataflowError, match='scope lacks registered captures'):
                    c._require_capture_scope(pending)
            if not register:
                c.contribute_completion(cut.cut_id, ref)
                value = pending.completion_contributions[done.participant_id]
            else:
                registered = c.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
                    works={work.work_id: work}, assignments={}, completed={work.work_id: ref})
                value, = pending.saved_captures[registered.capture_id]
            assert not pending.captured_events
            assert value.completion_ref == ref and value.local_boundary_ref is not None
            sink = make_adapter(service._action, physical, store)
            if handoff:
                from demiflow.execution.checkpoint import commit as commit_module
                fault = handoff if handoff in ('after_prepared', 'after_sink_commit_before_receipt') else 'after_prepared'
                def interrupted(where, commit_id):
                    if where == fault:
                        raise OSError('original preparation interrupted')
                with monkeypatch.context() as crash:
                    crash.setattr(commit_module, 'fault_point', interrupted)
                    with pytest.raises(OSError, match='original preparation interrupted'):
                        c.commit(cut.cut_id, sinks={SINK_ID: sink})
                original = c
                original_roots = set(pending.owned_refs)
                assert original_roots
                with pytest.raises(DataflowError, match='has not physically stopped'):
                    original.close(driver_service=service)
                with pytest.raises(DataflowError, match='changed its original driver service'):
                    original.close(driver_service=object())
                _discard_original_unsubmitted_fixture_worker(service, lease)
                service.close(deadline_ms=1000)
                assert service.physically_stopped()
                assert not original.close(driver_service=None if handoff == 'missing_close_proof' else service)
                assert original._pending[cut.cut_id] is pending
                assert all(run.journal.recoverable_driver_closure(item, owner=cut.cut_id)
                           for item in original_roots)
                c = checkpoint.DataflowCheckpointCoordinator(service._action, physical, store=store)
                assert c._previous_owner is original
                assert not c.should_checkpoint(progress_rows=0, pending_work_count=1,
                    elapsed_ms=physical.policy.checkpoint_interval_ms, policy=physical.policy, pressure=True)
                with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
                    c.begin(final=False, **_membership(work, lease))
                if handoff == 'missing_close_proof':
                    with pytest.raises(DataflowError, match='exact physical handoff'):
                        c.recover(sinks={SINK_ID: sink})
                    assert original._pending[cut.cut_id] is pending
                    # The real generation CAS already adopted ACK roots. The
                    # original cleanup obligations/purpose still survive; no
                    # fabricated saver exit may retire them.
                    assert set(pending.owned_refs) == original_roots
                    assert run.journal.source_binding(pending.storage_key) is not None
                    assert run.journal.recovery_generation(graph.action_id) is not None
                    assert not original.close(driver_service=service)
                if handoff == 'retirement_reply_lost':
                    native_cleanup = type(run.journal).cleanup_checkpoint_storage
                    def lost_reply(journal, *args, **kwargs):
                        result = native_cleanup(journal, *args, **kwargs)
                        if cut.cut_id in result['retired']:
                            raise OSError('original retirement reply lost')
                        return result
                    with monkeypatch.context() as lost:
                        lost.setattr(type(run.journal), 'cleanup_checkpoint_storage', lost_reply)
                        with pytest.raises(OSError, match='original retirement reply lost'):
                            c.recover(sinks={SINK_ID: sink})
                    assert original._pending[cut.cut_id] is pending
                    assert run.journal.source_binding(pending.storage_key) is None
                image = c.recover(sinks={SINK_ID: sink})
                assert run.journal.execution_commit(image.commit_id)['status'] == 'acked'
                assert not original._pending and c._previous_owner is None
                assert run.journal.source_binding(pending.storage_key) is None
                assert not any(run.journal.recoverable_driver_closure(item, owner=cut.cut_id)
                               for item in original_roots)
                assert c.recover(sinks={SINK_ID: sink}) == image
                return
            image = c.commit(cut.cut_id, sinks={SINK_ID: sink})
            assert image.schema == 'demiflow.dataflow_recovery_image.v7'
            assert c.confirmed_source_window_usage(image) == ()  # This sealed work has no source splits.
            assert service._journal.execution_commit(image.commit_id)['status'] == 'acked'
            if register:
                assert service._journal.source_binding(registered.capture_id) is None
            assert ref in image.material_roots and value.local_boundary_ref in image.material_roots
            assert c.recover(sinks={SINK_ID: sink}) == image
            assert c.assert_source_window_recovery(c._last_image) is None
            with pytest.raises(DataflowError, match='exact latest verified ACK'):
                c.assert_source_window_recovery(None)
            if residency_kind == 'durable':
                with pytest.raises(DataflowError, match='prior-attempt ACK'):
                    c.assert_recovered_parked_custody(c._last_image, c.residency)
                recovered_run_ref, store_id = run.ref, store.store_id
                # Keep this actual durable ACK for the following real new
                # run entry. No perproducer exit or credit fact is invented.
            else:
                if storage_bytes is not None:
                    assert run.journal.ensure_checkpoint_plan_capacity(run.fence, service._action.action_id,
                        physical_digest=physical.plan_id)
                final = c.begin(final=True, participants=(), work_specs={}, work_assignments={},
                    completed_work={}, chunk_frontiers={}, handoff_completions={}, checkpoint_storage_bytes=storage_bytes)
                final_image = c.commit(final.cut_id, sinks={SINK_ID: sink})
                assert final_image.contributions == image.contributions
                with pytest.raises(DataflowError, match='exact latest verified ACK'):
                    c.confirmed_source_window_usage(image)
                assert c.recover(sinks={SINK_ID: sink}) == final_image
                if storage_bytes is None:
                    snapshot = history.capture_run_source_recovery(run, bounds=bounds)
                    assert snapshot.failure is None
                    store.release_closure(ref, owner='original-natural-producer')
                    _discard_original_unsubmitted_fixture_worker(service, lease)
                    c.close()
                    # Persistent real ACK roles and their shared descriptors
                    # must remain readable and must not block run recovery.
                    assert history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds) is None
                    # The original receipt projection is insufficient without
                    # reading its immutable actual file, including older ACKs.
                    page = run.journal.native_recovery_material_page(run.fence,
                        kind='private_artifacts', bounds=bounds)
                    receipt = next(item for item in page['items'] if item['commit_id'] == image.commit_id)
                    path = run.directory / receipt['path']
                    raw = path.read_bytes()
                    try:
                        path.write_bytes(b'x' + raw[1:])
                        with pytest.raises(DataflowError, match='digest differs'):
                            history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds)
                    finally:
                        path.write_bytes(raw)
        finally:
            c.close()
    if residency_kind == 'durable':
        _resume_parked_custody_after_original_entry(recovered_run_ref, physical, store_id, image)


def _resume_parked_custody_after_original_entry(run_ref, physical, store_id, old_image):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from test_runtime_v3_real_seams import PreparationOnly
    # The original entry and actual ACK are real. This fixture has an empty
    # parked delivery window; nonempty producer/consumer custody remains an
    # exchange integration check, not simulated here by a made-up receipt.
    with pytest.raises(PreparationOnly):
        with RunContext.resume(run_ref) as run:
            dataset = data.from_items([])
            request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                                          kind='take', arguments={'limit': 1})
            port = DriverArtifactPort(request.action, bounds=physical.bounds)
            store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id=store_id,
                                     journal=port, bounds=physical.bounds)
            c = checkpoint.DataflowCheckpointCoordinator(request.action, physical, store=store)
            try:
                sink = make_adapter(request.action, physical, store)
                image = c.recover(sinks={SINK_ID: sink})
                prior = c.residency
                assert image == old_image and image is not old_image
                assert c._last_image_origin[1] < run.attempt
                assert c.assert_recovered_parked_custody(image, prior) is None
                with pytest.raises(DataflowError, match='exact recovered image'):
                    c.assert_recovered_parked_custody(old_image, prior)
                with pytest.raises(DataflowError, match='exact recovered image'):
                    c.assert_recovered_parked_custody(image, dict(prior))
                prior['epoch'] += 1
                with pytest.raises(DataflowError, match='changed after verification'):
                    c.assert_recovered_parked_custody(image, prior)
                prior['epoch'] -= 1
                ready = run._execution_control_ready
                try:
                    run._execution_control_ready = False
                    with pytest.raises(RecoveryContractError, match='recovered original resources'):
                        c.assert_recovered_parked_custody(image, prior)
                finally:
                    run._execution_control_ready = ready
                assert c.assert_recovered_parked_custody(image, prior) is None
            finally:
                c.close()
                store.close()
            raise PreparationOnly()


def test_ordinary_no_p_capture_keeps_original_saver_authority_through_ack_and_recovery(tmp_path):
    from demiflow.execution.contracts.dataflow import thaw_json
    from test_checkpoint_capture_registration import _amounts
    with saved_boundary(tmp_path, rows=({'value': 4},), storage_bytes=None) as (
            c, registration, captured, saved, value, store, service):
        pending = c._pending[value.cut_id]
        cut_key = pending.storage_key
        root = service._journal.source_binding(cut_key)
        assert root['schema'] == 'demiflow.checkpoint_storage.v2' and root['reserved_bytes'] is None
        assert cut_key not in _amounts(service._journal)[1]
        assert service._journal.source_binding(registration.capture_id)['cut_key'] == cut_key
        with pytest.raises(DataflowError, match='registered original owner'):
            c.observe_captured(replace(captured, attempt=captured.attempt + 1, payload=thaw_json(captured.payload)))
        c.observe_captured(captured)
        c.contribute_saved(registration.capture_id, value, event=saved)
        driver = receipt_driver(c, registration, value)
        sink = make_adapter(service._action, c._physical, store)
        image = c.commit(value.cut_id, sinks={SINK_ID: sink},
                         preflight_receipts=driver._preflight_publication_receipts)
        assert service._journal.execution_commit(image.commit_id)['status'] == 'acked'
        assert service._journal.source_binding(cut_key) is None
        assert service._journal.source_binding(registration.capture_id) is None
        assert cut_key not in _amounts(service._journal)[1]
        assert store.inspect(value.local_boundary_ref)
        assert value.local_boundary_ref in image.material_roots
        assert c.recover(sinks={SINK_ID: sink}) == image


@pytest.mark.parametrize('carrier', ['completion', 'wire', 'frontier'])
def test_source_window_durable_carriers_keep_their_original_typed_material_roots(tmp_path, carrier):
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.contracts.worker_frontier import worker_frontier_source_window_usage
    from demiflow.execution.exchange.local_capture import persist_completion_boundary
    from demiflow.execution.storage.gc import _Trace
    from test_work_completion_contract import completion, cut_for
    from test_worker_frontier_materials import frontier
    with store_fixture(tmp_path) as (run, store, _):
        if carrier == 'frontier':
            value = dict(frontier(), schema='demiflow.worker-frontier.v7', source_window_usage=[],
                         metrics={'node': {'rows_output': 1}})
            assert worker_frontier_source_window_usage(value, bounds=store._bounds) == ()
            raw, media, children = document(value, store._bounds.max_state_bytes), 'application/json', ()
        else:
            original = completion()
            work = cut_for(original).work_specs[original.work_id]
            boundary = persist_completion_boundary(work=work, store=store, bounds=store._bounds,
                inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[],
                prefix=dict(inputs=[], outputs=[], output_positions=[]))
            value = replace(original, schema='demiflow.work_completion.v3',
                            boundary_ref=boundary, source_window_usage=())
            raw = encode_wire(value, type_name='WorkCompletion', bounds=store._bounds)
            media = WORK_COMPLETION_MEDIA if carrier == 'completion' else 'application/json'
            children = (boundary,)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=media)
        actual = _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(ref,))
        assert actual == {(item.store_id, item.digest) for item in (ref, *children)}


def test_finite_phase_keeps_all_eight_logical_partitions_across_two_instance_waves():
    from types import SimpleNamespace as NS
    from demiflow.execution.checkpoint.residency import finite_metadata, participants_for, validate_recovered_residency
    physical = NS(stages=(NS(stage_id='source', partitions=tuple(f'p{i}' for i in range(8))),),
                  splits=(), exchanges=())
    ids = participants_for(physical, ('source',))
    coordinator = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    coordinator._physical, coordinator._participants, coordinator._last_image = physical, ids, None
    previous = ()
    for wave in range(4):
        residency = finite_metadata(active_stages=('source',), completed_stages=(),
            phase_done=False, satisfied_splits=(), finite_seals={},
            pending_partitions=physical.stages[0].partitions[wave * 2 + 2:])
        assert residency['schema'] == 'demiflow.finite_residency.v2'
        assert history._carrier_residency_roots(residency) == ()
        cut = NS(cut_id=f'cut-{wave}', sequence=wave + 1, final=False,
                 participants=ids[wave * 2:wave * 2 + 2])
        if wave < 3:
            with pytest.raises(DataflowError, match='pending membership'):
                coordinator._inherit_whole_participants(cut, dict(residency, phase_complete=True))
            with pytest.raises(DataflowError, match='pending membership'):
                coordinator._inherit_whole_participants(cut, dict(residency, pending_partitions=[]))
        inherited = coordinator._inherit_whole_participants(cut, residency)
        assert inherited == previous
        fresh = tuple(NS(cut_id=cut.cut_id, participant_id=key, work_id=f'work-{key}')
                      for key in cut.participants)
        all_contributions = inherited + fresh
        image = NS(schema='demiflow.dataflow_recovery_image.v7', cut=cut, commit_id=f'commit-{wave}',
                   contributions=all_contributions,
                   completed_work={c.work_id: f'original-{c.work_id}' for c in all_contributions})
        current = dict(residency, phase_complete=wave == 3)
        validate_recovered_residency(physical, cut, all_contributions, current,
                                    current_commit=image.commit_id, image=image)
        if wave < 3:
            with pytest.raises(DataflowError, match='pending membership'):
                validate_recovered_residency(physical, cut, all_contributions,
                    dict(current, phase_complete=True), current_commit=image.commit_id, image=image)
            with pytest.raises(DataflowError, match='dispatched and pending work'):
                validate_recovered_residency(physical, cut, all_contributions,
                    dict(current, pending_partitions=[]), current_commit=image.commit_id, image=image)
        coordinator._last_image, previous = image, all_contributions
    assert len(previous) == 8 and len({c.cut_id for c in previous}) == 4
    incomplete = NS(**{**vars(image), 'completed_work': {
        key: value for key, value in image.completed_work.items() if key != previous[-1].work_id}})
    with pytest.raises(DataflowError, match='natural completion'):
        validate_recovered_residency(physical, cut, previous, current,
                                    current_commit=image.commit_id, image=incomplete)
    cut.final = True
    validate_recovered_residency(physical, cut, previous, current,
                                current_commit=image.commit_id, image=image)
    with pytest.raises(DataflowError, match='cannot join'):
        coordinator._inherit_whole_participants(cut, current)


def test_finite_wave_cannot_omit_or_inherit_a_previously_unfinished_work():
    from types import SimpleNamespace as NS
    from demiflow.execution.checkpoint.residency import finite_metadata, participants_for, validate_recovered_residency
    physical = NS(stages=(NS(stage_id='source', partitions=('p0', 'p1', 'p2')),), splits=(), exchanges=())
    ids = participants_for(physical, ('source',))
    unfinished = NS(cut_id='old-cut', participant_id=ids[0], work_id='unfinished')
    coordinator = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    coordinator._physical, coordinator._participants = physical, ids
    coordinator._last_image = NS(schema='demiflow.dataflow_recovery_image.v7',
                                 contributions=(unfinished,), completed_work={})
    residency = finite_metadata(active_stages=('source',), completed_stages=(),
        phase_done=False, satisfied_splits=(), finite_seals={}, pending_partitions=('p0', 'p2'))
    cut = NS(cut_id='new-cut', sequence=2, final=False, participants=(ids[1],))
    with pytest.raises(DataflowError, match='omitted unfinished work'):
        coordinator._inherit_whole_participants(cut, residency)
    fresh = NS(cut_id=cut.cut_id, participant_id=ids[1], work_id='new-work')
    image = NS(cut=cut, commit_id='new-commit', contributions=(unfinished, fresh), completed_work={})
    with pytest.raises(DataflowError, match='dispatched and pending work'):
        validate_recovered_residency(physical, cut, image.contributions, residency,
                                    current_commit=image.commit_id, image=image)
    cut.participants = (ids[0], ids[1])
    residency['pending_partitions'] = ['p2']
    assert coordinator._inherit_whole_participants(cut, residency) == ()


@pytest.mark.parametrize('pending', [['foreign'], ['p1', 'p1'], ['p1', {'ref': 'invented'}]])
def test_finite_wave_rejects_foreign_duplicate_or_nonidentity_pending(pending):
    from types import SimpleNamespace as NS
    from demiflow.execution.checkpoint.residency import finite_metadata, finite_pending_participants
    physical = NS(stages=(NS(stage_id='source', partitions=('p0', 'p1')),))
    residency = finite_metadata(active_stages=('source',), completed_stages=(),
        phase_done=False, satisfied_splits=(), finite_seals={}, pending_partitions=())
    residency['pending_partitions'] = pending
    with pytest.raises(DataflowError, match='pending membership'):
        finite_pending_participants(physical, residency, error_code='FENCED')
    if pending != ['foreign']:
        with pytest.raises(DataflowError, match='pending partitions'):
            history._carrier_residency_roots(residency)


def _source_usage_capture_case():
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from demiflow.execution.contracts.execution_shares import (
        SourceWindowGrant, SourceWindowUsage, encode_source_window_usage)
    from demiflow.execution.contracts.recovery_contract import identity
    c, pending, old, _, source, before, admit, _, _, _ = _dynamic_chunk_capture_case()
    admit(old, before)
    registered = admit(source, before)
    usage = (SourceWindowUsage(SourceWindowGrant('2', 4, 1024), 2, 512),
             SourceWindowUsage(SourceWindowGrant('10', 4, 1024), 1, 256))
    event = WorkerEvent('demiflow.dataflow_event.v7', 'checkpoint_captured', identity('source-captured'),
        'run', 1, 'fence', 'allocation', 'boot', 0, 'scope', 1, None,
        dict(cut_id=pending.request.cut_id, capture_id=registered.capture_id,
             boundary_digest='a' * 64, output_frontier=dict(work_id=source.work_id, outputs=[]),
             source_window_usage=encode_source_window_usage(usage, bounds=c._physical.bounds)), source.work_id, 3)
    return c, pending, source, usage, event


def test_source_stop_use_requires_original_capture_and_never_supplies_an_ack():
    from demiflow.execution.contracts.dataflow import thaw_json
    c, pending, work, usage, event = _source_usage_capture_case()
    with pytest.raises(DataflowError, match='frozen stop-use fact'):
        c.sealed_source_window_usage(pending.request.cut_id)
    with pytest.raises(DataflowError, match='registered original owner'):
        c.observe_captured(replace(event, assignment_epoch=4, payload=thaw_json(event.payload)))
    assert c.observe_captured(event)['source_window_usage'] == usage
    assert c.observe_captured(event)['source_window_usage'] == usage
    expected_owner = ('run', 1, 'fence', 'action-1', 'allocation', 'boot', work.work_id, 3)
    assert c.sealed_source_window_usage(pending.request.cut_id) == tuple((expected_owner, value) for value in usage)
    assert not pending.contributions  # Original event has not proved a saved body.
    with pytest.raises(DataflowError, match='exact latest verified ACK'):
        c.confirmed_source_window_usage(pending.request)
    changed = thaw_json(event.payload)
    changed['source_window_usage'][0]['consumed_rows'] = 1
    with pytest.raises(DataflowError, match='changed its fixed event'):
        c.observe_captured(replace(event, payload=changed))


def test_old_capture_has_unknown_source_usage_and_cannot_seal_a_new_grant():
    from demiflow.execution.contracts.dataflow import thaw_json
    c, pending, _, _, event = _source_usage_capture_case()
    payload = thaw_json(event.payload)
    del payload['source_window_usage']
    c.observe_captured(replace(event, schema='demiflow.dataflow_event.v4', payload=payload))
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        c.sealed_source_window_usage(pending.request.cut_id)


@pytest.mark.parametrize('fault', [None, 'unfinished', 'false_eoi', 'old', 'wrong_split', 'no_saved_boundary'])
def test_source_usage_reader_checks_actual_frontier_bytes_and_original_membership(tmp_path, fault):
    from types import SimpleNamespace as NS
    from test_worker_frontier_materials import frontier
    from demiflow.execution.contracts.dataflow import SourceCursor
    from demiflow.execution.contracts.execution_shares import encode_source_window_usage
    from demiflow.execution.contracts.recovery_contract import identity, document
    c, _, work, usage, _ = _source_usage_capture_case()
    value = frontier()
    value.update(splits=list(work.source_split_ids), metrics={'node': {'rows_output': 1}})
    if fault == 'old':
        value['schema'] = 'demiflow.worker-frontier.v6'
    else:
        value.update(schema='demiflow.worker-frontier.v7',
                     source_window_usage=encode_source_window_usage(usage, bounds=c._physical.bounds))
    if fault == 'wrong_split':
        value['splits'] = ['foreign-split']
    if fault == 'unfinished':
        value['splits'] = []
    with store_fixture(tmp_path) as (_, store, _):
        c._store = store
        raw = document(value, c._physical.bounds.max_state_bytes)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
        # This unit exercises only the bounded material reader. Candidate-wide
        # local-boundary authentication is covered by the native saved tests.
        from demiflow.execution.contracts.dataflow import CutContribution
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id
        from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V2
        missing = fault == 'no_saved_boundary'
        contribution = CutContribution(identity('reader-cut'), compute_participant_id(work.stage_id, work.partition_id),
            'boot', (SourceCursor(work.source_split_ids[0], {'next': 2}, 2,
                fault not in ('unfinished', 'false_eoi'), None, ()),),
            {identity(['worker-frontier', work.partition_id]): ref}, {}, (), (), {}, False,
            schema='demiflow.dataflow_cut_contribution.v4' if missing else 'demiflow.dataflow_cut_contribution.v5',
            work_id=work.work_id, allocation_id='allocation', assignment_epoch=3,
            local_boundary_ref=None if missing else replace(ref, media_type=LOCAL_BOUNDARY_MEDIA_V2))
        if fault in (None, 'unfinished'):
            assert c._material_source_window_usage(work, contribution, ('run', 1, 'fence')) == usage
        else:
            with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY|original work splits'):
                c._material_source_window_usage(work, contribution, ('run', 1, 'fence'))


@pytest.mark.parametrize('active', [False, True])
@pytest.mark.parametrize('fault', [None, 'wrong_attempt', 'unregistered', 'foreign_boundary'])
def test_source_eof_driver_adoption_keeps_original_reference_and_chunk_lane(monkeypatch, active, fault):
    """13 registration protocol with actual 11/16 bytes; native ACK is a separate gate."""
    import threading
    from dataclasses import asdict
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key, encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
    from demiflow.execution.contracts.recovery_contract import identity
    from test_module_11_source_completion import original_source
    done, expected, request, document, args = original_source()
    request = replace(request, plan_revision=done.plan_revision)
    work, store = args['work'], args['store']
    if active:
        request = replace(request, handoff_completions={})
    pending = checkpoint._PendingCut(request)
    pending.storage_key = checkpoint_storage_key(done.action_id, request.cut_id)
    capture_id = identity('original-source-capture')
    capture = checkpoint.CaptureRegistration(capture_id, 'business', request,
        (work.stage_id, work.partition_id), frozenset((work.work_id,)))
    pending.captures[capture_id] = capture
    native = dict(request_digest=wire_digest(request, 'CutRequest', args['bounds']),
        works=[dict(work_id=work.work_id, work_digest=wire_digest(work, 'PartitionWork', args['bounds']),
            allocation_id=done.allocation_id, boot_id=done.boot_id, assignment_epoch=done.assignment_epoch,
            allocation_scope_id=None)] if active else [],
        completed=[] if active else [dict(work_id=work.work_id,
            completion=dict(kind='artifact', ref=asdict(expected.completion_ref)))])
    c = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    c._closed, c._fence, c._lock = False, done.fence, threading.RLock()
    c._physical, c._store, c._last_image = args['physical'], store, None
    c._pending, c._operator_complete = {request.cut_id: pending}, set()
    c._action = NS(action_id=done.action_id, context=NS(ref=NS(run_id=done.run_id),
        attempt=done.attempt, fence=done.fence, journal=NS(source_binding=lambda key: native if key == capture_id else None)))
    borrowed, roots = [], set()
    def borrow(key):
        borrowed.append(key)
        return store
    monkeypatch.setattr(store, 'for_checkpoint', borrow, raising=False)
    monkeypatch.setattr(checkpoint.DataflowCheckpointCoordinator, '_boundary_graph', lambda self: args['graph'])
    monkeypatch.setattr(checkpoint.DataflowCheckpointCoordinator, '_retain_pending_root',
                        lambda self, candidate, ref: roots.add(ref))
    if active:
        event = WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_completed', identity('source-completed'),
            done.run_id, done.attempt, done.fence, done.allocation_id, done.boot_id, done.plan_revision,
            'scope', 1, None, dict(cut_id=request.cut_id, capture_id=capture_id,
                completion_ref=asdict(expected.completion_ref)), work.work_id, done.assignment_epoch)
        saved_request = c.bind_completed_capture(event, completion=done)
        assert saved_request.handoff_completions[work.work_id] == expected.completion_ref
        assert not capture.request.handoff_completions
    with pytest.raises(DataflowError, match='original registered driver save'):
        c.contribute_completion(request.cut_id, expected.completion_ref)
    if fault == 'wrong_attempt':
        done = replace(done, attempt=done.attempt + 1)
    elif fault == 'unregistered':
        pending.captures.clear()
    if fault in ('wrong_attempt', 'unregistered'):
        with pytest.raises(DataflowError, match='FENCED'):
            c.completed_capture_store(capture_id, completion=done)
        assert not borrowed and not pending.contributions
        return
    assert c.completed_capture_store(capture_id, completion=done) is store
    assert borrowed == [pending.storage_key]
    assert not pending.contributions and not pending.saved_captures
    boundary_ref = expected.local_boundary_ref
    if fault == 'foreign_boundary':
        raw = encode_local_boundary(dict(document, cut_id=identity('foreign-cut')), bounds=args['bounds'])
        boundary_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA_V3)
        with pytest.raises(DataflowError):
            c.contribute_completed_boundary(capture_id, done, boundary_ref=boundary_ref)
        assert not pending.contributions and not pending.saved_captures
        return
    value = c.contribute_completed_boundary(capture_id, done, boundary_ref=boundary_ref)
    assert value == expected
    assert value.schema == 'demiflow.dataflow_cut_contribution.v6' and value.chunk is None
    assert value.sources == done.sources and value.completion_ref == expected.completion_ref
    assert pending.local_boundaries[work.work_id]['chunk_state']['completed_digest'] is None
    assert pending.saved_captures[capture_id] == (value,)
    assert {boundary_ref, expected.completion_ref} <= roots
    assert c.contribute_completed_boundary(capture_id, done, boundary_ref=boundary_ref) is value
    assert c.contribute_completion(request.cut_id, expected.completion_ref) is value
    assert c._read_boundary_completion(value) == done
    assert c.sealed_source_window_usage(request.cut_id)[0][0] == (
        done.run_id, done.attempt, done.fence, done.action_id, done.allocation_id,
        done.boot_id, done.work_id, done.assignment_epoch)
    # A later attempt's rewrapped source EOF retains W but cannot mint a grant.
    c._action.context.attempt += 1
    assert c._source_window_usage_rows((done.run_id, done.attempt + 1, 'new-fence'),
        pending.request, (value,)) == ()


def test_acknowledged_source_eof_inherits_exact_completion_without_resuming_or_refunding(monkeypatch):
    """Read actual 11/16 wrappers at 13's already authenticated prior-ACK boundary."""
    from types import SimpleNamespace as NS
    from demiflow.execution.checkpoint import chunk_sources, chunk_inheritance
    from demiflow.execution.contracts.dataflow import ChunkFrontier, RecoveryImage
    from demiflow.execution.contracts.recovery_contract import identity
    from test_module_11_source_completion import original_source
    done, value, old, _, args = original_source()
    domain, = args['physical'].chunk_policies
    frontier = ChunkFrontier('demiflow.chunk_frontier.v1', domain, 1, 0, done.sources,
        (), {}, True, (), 0, (1, 0), {})
    old = replace(old, plan_revision=done.plan_revision, chunk_frontiers={domain: frontier})
    image = RecoveryImage(identity('source-ack'), old, (value,), {}, done.sources,
        schema='demiflow.dataflow_recovery_image.v6', completed_work={done.work_id: value.completion_ref},
        chunk_frontiers=old.chunk_frontiers, resume_work_ids=(), material_roots=(value.local_boundary_ref,
            value.completion_ref, done.boundary_ref), evidence_refs=(), drained_outputs=())
    c = object.__new__(checkpoint.DataflowCheckpointCoordinator)
    c._physical, c._store, c._last_image = args['physical'], args['store'], image
    c._action = NS(action_id=done.action_id, context=NS(ref=NS(run_id=done.run_id), attempt=done.attempt + 1))
    monkeypatch.setattr(checkpoint.DataflowCheckpointCoordinator, '_boundary_graph', lambda self: args['graph'])
    roots = set()
    monkeypatch.setattr(checkpoint.DataflowCheckpointCoordinator, '_retain_pending_root',
                        lambda self, pending, ref: roots.add(ref))
    assert chunk_sources.select(c, {}, old.chunk_frontiers) == (value,)
    assert chunk_inheritance.select(c, {}, old.chunk_frontiers) == {}  # EOF has no compute output.
    new = replace(old, cut_id=identity('next-source-wrapper'), sequence=old.sequence + 1)
    pending = checkpoint._PendingCut(new)
    pending.inherited = (value,)
    values, boundaries, _ = chunk_sources.project(c, pending, store=args['store'])
    inherited, = values
    assert inherited.completion_ref == value.completion_ref and inherited.sources == value.sources
    assert inherited.cut_id == new.cut_id and inherited.local_boundary_ref != value.local_boundary_ref
    assert boundaries[done.work_id]['chunk_state']['completed_digest'] is None
    assert c._read_boundary_completion(inherited) == done
    assert {inherited.completion_ref, inherited.local_boundary_ref} <= roots
    assert c._source_window_usage_rows((done.run_id, done.attempt + 1, 'new-fence'), new, values) == ()
    with pytest.raises(DataflowError, match='source progress or recovery membership'):
        chunk_sources.select(c, {}, {domain: replace(frontier, source_cursors=(
            replace(done.sources[0], next_sequence=done.sources[0].next_sequence + 1),))})
    pending.request = replace(new, handoff_completions={})
    with pytest.raises(DataflowError, match='inherited source changed'):
        chunk_sources.validate(c, pending)


def test_source_eof_projection_retains_actual_emitted_bodies_and_rejects_a_missing_range(tmp_path, monkeypatch):
    """Actual source/peer/P/store and 13 projection; original ACK publication is separate."""
    from types import SimpleNamespace as NS
    from demiflow.execution.checkpoint.chunk_projection import project_candidate, make_image, verify_ranges
    from demiflow.execution.contracts.dataflow import CutContribution, ArtifactRef, thaw_json
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key, encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
    from demiflow.execution.exchange.local_capture import persist_completed_chunk_boundary, read_saved_boundary
    from demiflow.execution.contracts.recovery_contract import identity
    from test_module_11_source_completion import original_source_bodies
    with original_source_bodies(tmp_path) as (done, args, original_chunks, producer, parent, service):
        ref, boundary, digest = persist_completed_chunk_boundary(done, **args)
        request, work = args['cut'], args['work']
        source_ref = request.handoff_completions[work.work_id]
        value = CutContribution(request.cut_id, done.participant_id, done.boot_id, done.sources,
            {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v6',
            work_id=work.work_id, allocation_id=done.allocation_id, assignment_epoch=done.assignment_epoch,
            completion_ref=source_ref, local_boundary_ref=ref)
        pending = checkpoint._PendingCut(request)
        pending.storage_key = checkpoint_storage_key(done.action_id, request.cut_id)
        pending.contributions[done.participant_id] = value
        pending.completion_contributions[done.participant_id] = value
        pending.local_boundaries[done.work_id], pending.boundary_digests[done.work_id] = boundary, digest
        c = object.__new__(checkpoint.DataflowCheckpointCoordinator)
        c._action, c._physical, c._store = service._action, args['physical'], parent
        c._fence, c._operator_complete, c._last_image = done.fence, set(), None
        c._commit = NS(journal=service._journal)
        c._pending = {request.cut_id: pending}
        # This independent source has no kernel-state owner. Sealed source and
        # domain/range identities are verified by actual 11/05/13 below.
        monkeypatch.setattr(checkpoint.DataflowCheckpointCoordinator, '_boundary_graph', lambda self: NS(nodes=()))
        projection = project_candidate(c, pending, store=args['store'])
        projected, = projection.contributions
        assert projected.completion_ref == source_ref and projection.completions[work.work_id] == done
        assert projection.request.work_specs[work.work_id] == work
        frontier, = projection.request.chunk_frontiers.values()
        assert len(frontier.ready_work) == len(original_chunks) == 2
        assert all(type(member.chunk.input_ref) is ArtifactRef for member in frontier.ready_work)
        assert all(member.chunk.start_cursor == original.start_cursor and member.chunk.end_cursor == original.end_cursor
                   for member, original in zip(frontier.ready_work, original_chunks))
        image = make_image(projection, commit_id=identity('candidate-only-not-an-ACK'), source_vector=done.sources,
            confirmed={}, model_bindings=None, bounds=args['bounds'])
        assert image.completed_work == {work.work_id: source_ref} and image.resume_work_ids == ()
        verify_ranges(image, boundaries=projection.boundaries, completions=projection.completions,
                      physical=args['physical'], store=parent, bounds=args['bounds'])
        assert all(chunk.input_ref.peer['key'] in producer._buffers for chunk in original_chunks)
        # A valid local wrapper with one omitted saved body must still fail the
        # candidate-wide original range proof; EOF never supplies missing W.
        incomplete = thaw_json(boundary)
        incomplete['chunk_state']['retained_chunks'].pop()
        raw = encode_local_boundary(incomplete, bounds=args['bounds'])
        bad_ref = args['store'].put(iter((raw,)), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA_V3)
        bad = replace(value, local_boundary_ref=bad_ref)
        verified, bad_digest = read_saved_boundary(bad, work=work, graph=NS(nodes=()),
            physical=args['physical'], store=parent, bounds=args['bounds'], completion=done)
        pending.contributions[done.participant_id] = pending.completion_contributions[done.participant_id] = bad
        pending.local_boundaries[work.work_id], pending.boundary_digests[work.work_id] = verified, bad_digest
        with pytest.raises(DataflowError, match='source lineage lacks its original reliable owner capture'):
            project_candidate(c, pending, store=args['store'])
        for held in pending.owned_refs:
            parent.release_closure(held, owner=request.cut_id)


@pytest.mark.parametrize('rows', [0, 4])
def test_active_finite_candidate_proves_actual_saved_seal_without_natural_completion(tmp_path, monkeypatch, rows):
    from test_module_11_finite_waves import active_sealed
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (_, store, _):
        boundaries, contribution, _, args = active_sealed(store, total=rows, include_consumer=False)
        c = object.__new__(checkpoint.DataflowCheckpointCoordinator)
        c._physical, c._store, c._last_boundary_proof = args['physical'], store, None
        monkeypatch.setattr(type(c), '_boundary_graph', lambda self: args['graph'])
        # These values enter at 13's authenticated saved-capture boundary;
        # the actual 11 reader verifies original channel/frontier bytes.
        pending = checkpoint._PendingCut(args['cut'])
        pending.contributions[contribution.participant_id] = contribution
        pending.local_boundaries.update(boundaries)
        pending.captured_events.update(args['delivery_evidence'])
        proof = c._prove_local_candidate(pending)
        assert not proof.completed_digests and contribution.completion_ref is None
        assert set(proof.boundary_digests) == {contribution.work_id}
        original = contribution.operator_states
        pending.contributions[contribution.participant_id] = replace(contribution, operator_states={})
        with pytest.raises(DataflowError, match='frontier|EOI'):
            c._prove_local_candidate(pending)
        assert contribution.operator_states == original


def test_run_source_entry_snapshot_keeps_unassociated_original_identity_without_material_body(tmp_path):
    from dataclasses import FrozenInstanceError
    with _bound_worker(tmp_path) as (store, service, _, _, _, _):
        old = store.put(iter((b'old source body',)), max_bytes=15, media_type='application/octet-stream')
        store.retain_closure(old, owner='unassociated-old-driver')
        run = service._action.context
        snapshot = history.capture_run_source_recovery(run, bounds=service._bounds)
        assert snapshot.failure is None
        assert snapshot.action_ids == (service._action.action_id,)
        assert (snapshot.run_id, snapshot.attempt, snapshot.fence) == (run.ref.run_id, run.attempt, run.fence)
        closure_ids = {key for kind, key, _ in snapshot.entries if kind == 'closures'}
        assert closure_ids
        assert all(type(digest) is bytes and len(digest) == 32 for _, _, digest in snapshot.entries)
        assert 'old source body' not in repr(snapshot) and 'root_document' not in repr(snapshot)
        with pytest.raises(FrozenInstanceError):
            snapshot.attempt += 1
        later = store.put(iter((b'new source body',)), max_bytes=15, media_type='application/octet-stream')
        store.retain_closure(later, owner='new-driver-after-entry')
        current = history.capture_run_source_recovery(run, bounds=service._bounds)
        assert closure_ids < {key for kind, key, _ in current.entries if kind == 'closures'}
        assert closure_ids == {key for kind, key, _ in snapshot.entries if kind == 'closures'}
        store.release_closure(old, owner='unassociated-old-driver')
        store.release_closure(later, owner='new-driver-after-entry')


@pytest.mark.parametrize('failure', ['missing_table', 'missing_columns', 'memory', 'fence'])
def test_run_source_snapshot_defers_unknown_inventory_but_never_becomes_empty_proof(tmp_path, monkeypatch, failure):
    with _bound_worker(tmp_path) as (_, service, _, _, _, _):
        run = service._action.context
        original = type(run.journal).native_recovery_material_page
        def read(journal, fence, **kwargs):
            if failure == 'fence':
                raise DataflowError('FENCED', 'original claim changed')
            if failure == 'memory':
                raise DataflowError('BUDGET_EXCEEDED', 'native page cannot be admitted')
            page = original(journal, fence, **kwargs)
            if kwargs['kind'] == 'closures':
                return dict(page, available=failure != 'missing_table', missing_columns=('worker_origin',))
            return page
        monkeypatch.setattr(type(run.journal), 'native_recovery_material_page', read)
        if failure == 'fence':
            with pytest.raises(DataflowError, match='claim changed'):
                history.capture_run_source_recovery(run, bounds=service._bounds)
            return
        snapshot = history.capture_run_source_recovery(run, bounds=service._bounds)
        assert snapshot.failure is not None
        expected = 'BUDGET_EXCEEDED' if failure == 'memory' else 'INCOMPATIBLE_HISTORY'
        with pytest.raises(DataflowError) as error:
            history._require_source_recovery_snapshot(run, snapshot)
        assert error.value.code == expected
        with pytest.raises(DataflowError) as error:
            history._require_source_recovery_snapshot(run, replace(snapshot, fence='foreign-fence'))
        assert error.value.code == 'FENCED'


def test_run_source_snapshot_reserves_next_native_page_with_cumulative_identity_memory(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (store, service, _, _, _, _):
        refs = []
        for index in range(36):
            ref = store.put(iter((str(index).encode(),)), max_bytes=2, media_type='application/octet-stream')
            store.retain_closure(ref, owner='entry-old-hold')
            refs.append(ref)
        original = type(service._journal).native_recovery_material_page
        observed = []
        def read(journal, fence, **kwargs):
            if kwargs['kind'] == 'closures':
                observed.append(kwargs['bounds'].max_resident_bytes)
            return original(journal, fence, **kwargs)
        monkeypatch.setattr(type(service._journal), 'native_recovery_material_page', read)
        snapshot = history.capture_run_source_recovery(service._action.context, bounds=service._bounds)
        assert snapshot.failure is None
        assert len(observed) > 1 and observed[0] > observed[1]
        for ref in refs:
            store.release_closure(ref, owner='entry-old-hold')


def test_run_source_assert_rechecks_actual_anonymous_owner_without_rejecting_new_entry_material(tmp_path):
    with _bound_worker(tmp_path) as (store, service, lease, _, _, _):
        run, bounds = service._action.context, service._bounds
        old = store.put(iter((b'original body',)), max_bytes=13, media_type='application/octet-stream')
        store.retain_closure(old, owner='original-anonymous-driver')
        snapshot = history.capture_run_source_recovery(run, bounds=bounds)
        assert snapshot.failure is None
        # This fixture registered an unsubmitted worker; use the actual 15
        # staged-grant discard, never a fabricated physical-exit observation.
        _discard_original_unsubmitted_fixture_worker(service, lease)
        later = store.put(iter((b'new body',)), max_bytes=8, media_type='application/octet-stream')
        store.retain_closure(later, owner='created-after-entry')
        with pytest.raises(DataflowError, match='unresolved closures'):
            history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds)
        store.release_closure(old, owner='original-anonymous-driver')
        assert history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds) is None
        assert store.inspect(later)
        store.release_closure(later, owner='created-after-entry')


def test_run_source_assert_does_not_treat_logical_driver_close_as_physical_worker_exit(tmp_path):
    with _bound_worker(tmp_path) as (_, service, lease, _, _, _):
        run, bounds = service._action.context, service._bounds
        snapshot = history.capture_run_source_recovery(run, bounds=bounds)
        with pytest.raises(DataflowError, match='unresolved workers'):
            history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds)
        _discard_original_unsubmitted_fixture_worker(service, lease)
        assert history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds) is None


@pytest.mark.parametrize('other_action', [False, True])
def test_run_source_assert_visits_original_unconfirmed_child_of_every_action(tmp_path, other_action):
    with _bound_worker(tmp_path) as (_, service, lease, _, _, _):
        run, bounds = service._action.context, service._bounds
        action = service._action.action_id
        if other_action:
            action = 'another-original-action'
            run.journal.bind_execution_action(run.fence, action, {})
        run.journal.bind_commit_scope(run.fence, 'original-pending-child', action, {'kind': 'native-write'})
        fact = run.journal.begin_commit(run.fence, 'original-pending-child', 1,
            {'position': {'source_id': 'original-child-source', 'next_ordinal': 0}})
        snapshot = history.capture_run_source_recovery(run, bounds=bounds)
        _discard_original_unsubmitted_fixture_worker(service, lease)
        with pytest.raises(DataflowError, match='child scope still has an unconfirmed commit'):
            history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds)
        assert run.journal.execution_commit(fact['commit_id']) == fact


def _discard_original_unsubmitted_fixture_worker(service, lease):
    from demiflow.execution.hosts.run_state import RunResourceState
    # _bound_worker registers only the staged logical grant. Initialize 08's
    # real lazy tables; do not add an allocation or invent an exit receipt.
    with service._journal.execution_guard(service._fence) as db:
        RunResourceState._ensure_tables(db)
    service.discard_prepared_worker(lease)


def test_run_source_fresh_original_namespace_has_an_actual_empty_inventory(tmp_path):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    with RunContext.start(tmp_path / 'run') as run:
        bounds = sealed_read_bounds()
        snapshot = history.capture_run_source_recovery(run, bounds=bounds)
        assert snapshot.failure is None and snapshot.action_ids == () and snapshot.entries == ()
        assert history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds) is None


def test_run_source_unconfirmed_private_state_requires_actual_cleanup(tmp_path):
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    with _bound_worker(tmp_path) as (_, service, lease, _, _, _):
        run, bounds = service._action.context, service._bounds
        ref = StateArtifacts(run).put('unconfirmed-original-state', {'progress': 7})
        snapshot = history.capture_run_source_recovery(run, bounds=bounds)
        _discard_original_unsubmitted_fixture_worker(service, lease)
        with pytest.raises(DataflowError, match='unresolved private_artifacts'):
            history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds)
        assert run.journal.clean_orphans(run.fence) >= 1
        assert not (run.directory / ref['path']).exists()
        assert history.assert_run_source_recovery(run, snapshot=snapshot, bounds=bounds) is None


def test_run_source_worker_origin_is_fixed_but_logical_cleanup_is_mutable(tmp_path):
    import json
    with _bound_worker(tmp_path) as (_, service, _, _, _, _):
        run, bounds = service._action.context, service._bounds
        page = run.journal.native_recovery_material_page(run.fence, kind='workers', bounds=bounds)
        row, = page['items']
        original = history._source_recovery_identity('workers', row, bounds)
        worker = json.loads(row['document'])
        worker.update(work_id=None, assignment_epoch=None, business_enabled=False)
        assert history._source_recovery_identity('workers', dict(row, document=json.dumps(worker)), bounds) == original
        worker['boot_id'] = 'different-physical-birth'
        assert history._source_recovery_identity('workers', dict(row, document=json.dumps(worker)), bounds) != original


def test_stop_observation_is_atomic_fenced_and_distinct_from_true_eof(tmp_path):
    from demiflow.execution.contracts.dataflow import SourceSplit
    with _bound_worker(tmp_path) as (store, service, _, work, _, _):
        c = _coordinator(store, service, work)
        # Component observation only: this test does not submit work or recover
        # a modified plan. Give the observer one explicit declared split.
        c._physical = replace(c._physical, splits=(SourceSplit('a' * 64, 'b' * 64, {}, {}, None, 'local'),))
        splits = tuple(s.split_id for s in c._physical.splits)
        assert splits
        with pytest.raises(DataflowError, match='FENCED'):
            c.observe_input_satisfied(iter((*splits, 'undeclared-split')))
        assert not c._operator_complete and not c._source_eoi
        original_fence = c._fence
        c._fence = 'old-fence'
        with pytest.raises(DataflowError, match='FENCED'):
            c.observe_input_satisfied(splits)
        c._fence = original_fence
        c.observe_input_satisfied(iter(splits))
        assert c.inputs_complete() and not c._source_eoi
        assert c.close()
        with pytest.raises(DataflowError, match='CANCELLED'):
            c.observe_input_satisfied(splits)
        assert not c.should_checkpoint(progress_rows=1, pending_work_count=1,
            elapsed_ms=0, policy=c._physical.policy, pressure=True)


@pytest.mark.parametrize('states', [[], (), False, 0, ''])
def test_falsey_state_participants_are_rejected_before_any_commit_effect(states):
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    run = NS(check_stop=lambda: None, journal=None)
    c = CommitCoordinator(NS(context=run))
    with pytest.raises(RecoveryContractError, match='State participant'):
        c.commit(1, outputs={'output': (None, ())}, position=SourcePosition('source', 1), states=states)


def test_material_rows_use_the_data_budget_independently_of_control_membership():
    from demiflow.execution.checkpoint.chunk_projection import _Material
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA
    from test_runtime_v3_s import FakeStore, make_bounds
    from test_runtime_v3_d import make_record
    store, bounds = FakeStore(), make_bounds()
    raw = b''.join(encode_frame(make_record(i, {'id': i}, bounds), bounds) for i in range(3))
    data = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORDS_MEDIA)
    forest = SegmentForest(store, bounds)
    forest.append(data, rows=3)
    root = forest.seal()
    bounds = replace(bounds, max_pending_events=1, max_output_rows=3)
    assert _Material(store, bounds).actual(root)[:2] == (3, len(raw))
    with pytest.raises(DataflowError):
        _Material(store, replace(bounds, max_output_rows=2)).actual(root)


@pytest.mark.parametrize('durable', [False, True])
def test_legacy_residency_retains_only_current_original_proof_window(monkeypatch, durable):
    import weakref
    from types import SimpleNamespace as NS
    from demiflow.execution.checkpoint import residency as module
    from demiflow.execution.contracts import checkpoint as contract
    from demiflow.execution.contracts.dataflow import CutContribution
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from demiflow.execution.contracts.recovery_contract import identity
    from test_runtime_v3_s import make_bounds
    bounds = make_bounds()
    physical = NS(stages=(NS(stage_id='old', partitions=('p0',)), NS(stage_id='live', partitions=('p1',))),
                  splits=(), exchanges=(), bounds=bounds)
    old_id, live_id = (compute_participant_id(stage, part) for stage, part in [('old', 'p0'), ('live', 'p1')])
    def contribution(index, pid=old_id):
        return CutContribution(identity(['cut', index]), pid, 'boot', (), {}, {}, (), (), {}, False)
    inherited, current = contribution(3), contribution(80, live_id)
    cut = NS(cut_id=current.cut_id, sequence=80, participants=(live_id,), final=False)
    r = module.finite_metadata(active_stages=('live',), completed_stages=('old',),
                              phase_done=False, satisfied_splits=(), finite_seals={})
    if durable:
        r = module.durable_metadata(physical, schema=module.DURABLE_SCHEMA, epoch=1,
            active_stages=('live',), active_partitions=('p1',), visited={'p0'}, completed={'p0'},
            phase_done=False, finite_seals={}, satisfied_splits=(), deliveries={}, edge_eoi=(),
            satisfied_inputs=(), bounds=bounds)
    live, peak = weakref.WeakValueDictionary(), [0]
    def track(value):
        live[id(value)] = value
        peak[0] = max(peak[0], len(live))
        return value
    class Tracked(dict):
        pass
    decode = contract.contribution_from_json
    if durable:
        monkeypatch.setattr(contract, 'contribution_from_json', lambda value: track(decode(value)))
    def read(index):
        value = current if index == 80 else contribution(index)
        document = contract.contribution_json(value, bounds=bounds)
        if not durable:
            document = track(Tracked(document))
        return dict(cut=dict(cut_id=value.cut_id, participants=[value.participant_id]),
                    contributions=[document], residency=dict(phase_complete=True, active_stages=['old']))
    def facts():
        for index in range(1, 81):
            yield dict(sequence=index, commit_id=identity(['commit', index]),
                       prepared=dict(state={'dataflow-cut-v3': index}))
    kwargs = dict(facts=facts(), artifacts=NS(read=read), current_commit=identity(['commit', 80]))
    if durable:
        module.validate_durable_residency(physical, cut, (inherited, current), r, store=None, **kwargs)
    else:
        module.validate_recovered_residency(physical, cut, (inherited, current), r, **kwargs)
    assert peak[0] <= 3, 'Historical contributions must not accumulate as a second ledger'


@pytest.mark.parametrize('fault', ['digest', 'length', 'media', 'json', 'unknown_field', 'action', 'resident', 'document'])
def test_training_publication_is_verified_before_materialization_effects(tmp_path, fault):
    from types import SimpleNamespace as NS
    from demiflow.execution.checkpoint.fit_inputs import publish_training_input
    from demiflow.execution.contracts.dataflow import RecoveryImage
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.outputs.manifests import PUBLICATION_MEDIA, PUBLICATION_SCHEMA
    from test_module_13_native_fixture import blocks, add, prepared, whole, combine
    from test_work_completion_contract import completion, cut_for
    with store_fixture(tmp_path / 'input') as (_, store, port):
        bounds = port._bounds
        writer = blocks(store, bounds)
        try:
            add(writer, [0], bounds)
            manifest = combine([prepared(writer, whole(), store, bounds)], [whole()], store, bounds)
            value = dict(schema=PUBLICATION_SCHEMA, sink_id='sink', commit_id='original-commit', manifest=manifest)
            if fault == 'unknown_field':
                value['extra'] = True
            if fault == 'action':
                value['manifest']['action_id'] = 'another-action'
            raw = document(value, bounds.max_control_bytes)
            if fault == 'json':
                raw = raw[:-1]
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=PUBLICATION_MEDIA)
            if fault == 'digest':
                ref = replace(ref, digest='0' * 64)
            if fault == 'length':
                ref = replace(ref, size_bytes=ref.size_bytes + 1)
            if fault == 'media':
                ref = replace(ref, media_type='application/json')
            if fault == 'resident':
                bounds = replace(bounds, max_resident_bytes=128)
            if fault == 'document':
                bounds = replace(bounds, max_control_bytes=128)
            image = RecoveryImage('e' * 64, cut_for(completion()), (), {'sink': ref}, ())
            target = tmp_path / 'target'
            action = NS(action_id='action-1', context=NS(directory=target, journal=None))
            services = NS(bounds=bounds, store=store)
            with pytest.raises(DataflowError):
                publish_training_input('sink', 'proof', action=action, image=image,
                                       services=services, check_stop=lambda: None)
            assert not target.exists()
        finally:
            writer.close()


def test_training_publication_materializes_once_under_its_original_native_scope(tmp_path, monkeypatch):
    from types import SimpleNamespace as NS
    import lance
    from demiflow.execution.checkpoint.fit_inputs import publish_training_input
    from demiflow.execution.contracts.dataflow import RecoveryImage
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.outputs.manifests import PUBLICATION_MEDIA, PUBLICATION_SCHEMA
    from demiflow.execution.outputs.lance_sink import LanceSink
    from test_module_13_native_fixture import blocks, add, prepared, whole, combine
    from test_work_completion_contract import completion, cut_for
    with store_fixture(tmp_path) as (run, store, port):
        bounds = port._bounds
        action = port._action
        assert action.action_id == 'action-1'
        writer = blocks(store, bounds)
        try:
            add(writer, [0, 1, 2], bounds)
            manifest = combine([prepared(writer, whole(), store, bounds)], [whole()], store, bounds)
            raw = document(dict(schema=PUBLICATION_SCHEMA, sink_id='sink',
                commit_id='original-publication', manifest=manifest), bounds.max_control_bytes)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=PUBLICATION_MEDIA)
            # A later verified image may carry the original output receipt.
            image = RecoveryImage('e' * 64, cut_for(completion()), (), {'sink': ref}, ())
            services = NS(store=store, bounds=bounds)
            first = publish_training_input('sink', 'source-proof', action=action, image=image,
                                           services=services, check_stop=lambda: None)
            assert lance.dataset(first[0], version=first[1]).to_table().to_pylist() == [
                {'id': 0}, {'id': 1}, {'id': 2}]
            def no_repeat(*args, **kwargs):
                pytest.fail('An already committed training input must not be prepared again')
            monkeypatch.setattr(LanceSink, 'prepare', no_repeat)
            assert publish_training_input('sink', 'source-proof', action=action, image=image,
                services=services, check_stop=lambda: None) == first
        finally:
            writer.close()
