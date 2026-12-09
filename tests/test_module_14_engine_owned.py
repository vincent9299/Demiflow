"""Physical proofs for the original run-owned object provider.

These checks use real sealed actions, original object registrations and actual
host observations. The materialized release cases keep two real holders across
run exit and exercise the journal's authority and all physical phases together.
"""
from contextlib import contextmanager
from dataclasses import asdict, replace
from pathlib import Path
import os

import pytest

from demiflow import data
from demiflow.objects import ObjectRef
from demiflow.execution.contracts.dataflow import ExternalContent
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.configuration import verify_owned_content_domain
from demiflow.execution.outputs.object_sink import ObjectSink
from demiflow.execution.storage.object_resources import object_name
from demiflow.execution.storage.owned_content import _hold_engine_owned_body
from demiflow.execution.storage.owned_content import (
    _hold_owned_reclamation, _owned_reclamation_intent, _OwnedReclamationObservation,
)
from test_module_14_runtime_fixture import prepared


@pytest.fixture(autouse=True)
def original_storage_history(monkeypatch):
    # Exercise original registered content and deletion histories at their
    # original 64 MiB storage ceiling, without admitting new async buffers.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


@contextmanager
def original_body(tmp_path, *, limits=None):
    with prepared(tmp_path, data.range(1), options={'max_active_workers': 1}, limits=limits) as execution:
        sink = ObjectSink(execution._action, max_object_bytes=4096)
        raw = b'original engine-owned content'
        value = sink.stage(raw)
        reference = ObjectRef(**value)
        fact = dict(path=object_name(sink.resource, sink.root / reference.sha256[:2] / reference.sha256),
                    bytes=len(raw), sha256=reference.sha256)
        proof = verify_owned_content_domain(resource=sink.resource, store=execution._store,
            bounds=execution._bounds, deadline=execution._preparation_deadline,
            provider=execution.services.resources.provider)
        typed = ExternalContent('external_content', 'run_owned_sha256_v1', sink.resource['root_id'],
            asdict(reference), len(raw), proof, 'engine_owned')
        binding = dict(action_id=execution._action.action_id, resource=sink.resource,
            content_identity=sink.store.recovery_identity(), fact=fact, artifact_store_id=execution._store.store_id)
        yield execution, sink, raw, typed, binding


def hold(execution, reference, binding):
    return _hold_engine_owned_body(reference, binding, store=execution._store,
        bounds=execution._bounds, deadline=execution._preparation_deadline,
        check=execution._action.context.check_stop, verify=True)


def test_original_registered_body_keeps_actual_descriptors_and_charge(tmp_path):
    with original_body(tmp_path) as (execution, _, raw, reference, binding):
        before = execution._action.context.journal.storage_usage()
        slots = execution._store.open_file_slots
        with hold(execution, reference, binding) as observation:
            assert observation.current()['physical_version']['size'] == len(raw)
            assert observation.artifact_store_id == execution._store.store_id
            assert execution._store.open_file_slots == slots + 4
            assert execution._action.context.journal.storage_usage() == before
        assert execution._store.open_file_slots == slots
        assert execution._action.context.journal.storage_usage() == before


@pytest.mark.parametrize('interrupted', [None, 'after_prepare', 'after_rename', 'after_quarantine', 'after_unlink'])
def test_last_materialized_holder_after_run_exit_reclaims_actual_body_and_retries(tmp_path, monkeypatch, interrupted):
    from demiflow.errors import ExecutionConflict
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.storage import owned_content
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA
    from test_module_14_runtime_fixture import record

    with original_body(tmp_path) as (execution, sink, raw, original, binding):
        run, store = execution._action.context, execution._store
        typed = owned_content.bind_engine_owned_content(run, store,
            action_id=execution._action.action_id, resource=sink.resource, content_store=sink.store,
            object_ref=ObjectRef(**dict(original.object_ref)), fact=binding['fact'], bounds=execution._bounds)
        body_path = sink.root / typed.object_ref['sha256'][:2] / typed.object_ref['sha256']
        frame = encode_frame(record({'v': 1}, execution._bounds, materials=(typed,)), execution._bounds)
        root = store.put(iter((frame,)), max_bytes=len(frame), media_type=MATERIAL_RECORDS_MEDIA)
        first, last = (execution._action.action_id + '-' + value * 32 for value in ('a', 'b'))
        assert store.retain_closure(root, owner=first).present is True
        assert store.retain_closure(root, owner=last).present is True
        journal, fence, bounds = run.journal, run.fence, execution._bounds

    with pytest.raises(ExecutionConflict):
        journal.check_execution_owner(fence)
    charged, slots = journal.storage_usage(), store.open_file_slots
    finished = []
    original_finish = journal.finish_engine_owned_reclamation
    def finish(fence, reference, **kwargs):
        assert fence is None and kwargs['materialized_release'] is not None
        result = original_finish(fence, reference, **kwargs)
        # Observe the definitive receipt while the original closure is still
        # retiring. Its membership is removed only after this call returns.
        status = journal.engine_owned_reclamation_status(reference,
            retiring_closure=kwargs['retiring_closure'], bounds=kwargs['bounds'])
        assert status['done'] is True
        finished.append(result)
        return result
    monkeypatch.setattr(journal, 'finish_engine_owned_reclamation', finish)
    store.release_materialized_closure(root, owner=first)
    assert body_path.read_bytes() == raw and journal.storage_usage() == charged and not finished
    if interrupted is not None:
        def fail(phase, operation):
            if phase == interrupted:
                raise OSError('original reclamation interrupted at ' + phase)
        with monkeypatch.context() as patch:
            patch.setattr(owned_content, '_owned_reclamation_fault', fail)
            with pytest.raises(OSError, match=interrupted):
                store.release_materialized_closure(root, owner=last)
        assert journal.storage_usage() == charged
        assert store.open_file_slots == slots
    store.release_materialized_closure(root, owner=last)
    assert not body_path.exists()
    assert journal.storage_usage() == charged - len(raw)
    assert finished == [len(raw)]
    assert journal.artifact_owners(root, limit=8)[0] == ()
    assert store.open_file_slots == slots
    store.release_materialized_closure(root, owner=last)
    assert journal.storage_usage() == charged - len(raw)


@pytest.mark.parametrize('changed', ['body', 'root'])
def test_original_held_body_rejects_path_replacement(tmp_path, changed):
    with original_body(tmp_path) as (execution, sink, raw, reference, binding):
        slots = execution._store.open_file_slots
        with hold(execution, reference, binding) as observation:
            if changed == 'body':
                path = sink.root / reference.object_ref['sha256'][:2] / reference.object_ref['sha256']
                path.unlink()
                path.write_bytes(raw)
            else:
                root = Path(sink.resource['physical_root'])
                root.rename(root.with_name(root.name + '-detached'))
                root.mkdir()
                (root / '.owner').write_bytes(b'not the original owner')
            with pytest.raises(DataflowError):
                observation.current()
        assert execution._store.open_file_slots == slots


def test_owned_provider_never_accepts_an_unverified_relabel_or_corrupt_body(tmp_path):
    with original_body(tmp_path) as (execution, sink, raw, reference, binding):
        slots = execution._store.open_file_slots
        with pytest.raises(DataflowError, match='fixed provider'):
            with hold(execution, replace(reference, provider='local_sha256_v1'), binding):
                pytest.fail('Ordinary provider was relabelled as owned')
        digest = reference.object_ref['sha256']
        (sink.root / digest[:2] / digest).write_bytes(b'x' * len(raw))
        with pytest.raises(DataflowError, match='checksum'):
            with hold(execution, reference, binding):
                pytest.fail('Corrupt original body was admitted')
        assert execution._store.open_file_slots == slots


@pytest.mark.parametrize('interrupted', ['prepared', 'renamed', 'quarantined', 'unlinked'])
def test_physical_reclamation_resumes_only_the_original_phase(tmp_path, interrupted):
    # This tests 14's physical phases only. Durable confirmation is represented
    # by the exact supplied intent; it does not prove 15's authorization or SQL.
    with original_body(tmp_path) as (execution, sink, raw, reference, binding):
        slots = execution._store.open_file_slots
        charge = execution._action.context.journal.storage_usage()
        with hold(execution, reference, binding) as body:
            binding['physical_version'] = dict(body.version)
            intent = _owned_reclamation_intent(reference, binding, retiring_closure='original-owner')
            observation = _OwnedReclamationObservation(body, intent=intent, phase='original')
            if interrupted != 'prepared':
                observation.quarantine()
            if interrupted in ('quarantined', 'unlinked'):
                intent.update(status='quarantined', quarantine_version=dict(body.version))
            if interrupted == 'unlinked':
                observation.delete()
        assert execution._store.open_file_slots == slots
        with _hold_owned_reclamation(reference, binding, intent, store=execution._store,
                bounds=execution._bounds, deadline=execution._preparation_deadline,
                check=execution._action.context.check_stop) as recovered:
            if recovered.phase == 'original':
                recovered.quarantine()
            if recovered.phase == 'quarantined':
                intent.update(status='quarantined', quarantine_version=dict(recovered.body.version))
                recovered.delete()
            assert recovered.current()['phase'] == 'deleted'
        assert execution._store.open_file_slots == slots
        # Physical operations alone have no refund authority.
        assert execution._action.context.journal.storage_usage() == charge


def test_missing_body_without_confirmed_quarantine_keeps_unknown(tmp_path):
    with original_body(tmp_path) as (execution, sink, raw, reference, binding):
        with hold(execution, reference, binding) as body:
            binding['physical_version'] = dict(body.version)
            intent = _owned_reclamation_intent(reference, binding, retiring_closure='original-owner')
            os.unlink(body.name, dir_fd=body.shard)
        slots = execution._store.open_file_slots
        with pytest.raises(DataflowError, match='no durable quarantine'):
            with _hold_owned_reclamation(reference, binding, intent, store=execution._store,
                    bounds=execution._bounds, deadline=execution._preparation_deadline,
                    check=execution._action.context.check_stop):
                pytest.fail('Absence was treated as a proved deletion')
        assert execution._store.open_file_slots == slots


def test_owned_quarantine_with_another_hardlink_cannot_be_refunded(tmp_path):
    with original_body(tmp_path) as (execution, sink, raw, reference, binding):
        digest = reference.object_ref['sha256']
        os.link(sink.root / digest[:2] / digest, tmp_path / 'other-link')
        with hold(execution, reference, binding) as body:
            binding['physical_version'] = dict(body.version)
            intent = _owned_reclamation_intent(reference, binding, retiring_closure='original-owner')
            observation = _OwnedReclamationObservation(body, intent=intent, phase='original')
            observation.quarantine()
            intent.update(status='quarantined', quarantine_version=dict(body.version))
            with pytest.raises(DataflowError, match='unproved physical link'):
                observation.delete()
            assert observation.current()['phase'] == 'quarantined'


@pytest.mark.parametrize('version', [{}, {'dev': True},
    dict(dev=1, ino=1, size=1, mtime_ns=1, ctime_ns=1)])
def test_original_reclamation_intent_rejects_incomplete_physical_version(tmp_path, version):
    with original_body(tmp_path) as (_, _, _, reference, binding):
        binding['physical_version'] = version
        with pytest.raises(DataflowError, match='exact original physical version'):
            _owned_reclamation_intent(reference, binding, retiring_closure='original-owner')


def test_actual_typed_root_projection_and_output_collector_preserve_registered_fact(tmp_path):
    """Real sealed execution, original object registration and12's production caller."""
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.storage import owned_content
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA
    from demiflow.execution.outputs.object_sink import ObjectRowsSink
    from test_module_14_runtime_fixture import record
    with original_body(tmp_path) as (execution, sink, raw, reference, binding):
        run, store, bounds = execution._action.context, execution._store, execution._bounds
        typed = owned_content.bind_engine_owned_content(run, store, action_id=execution._action.action_id,
            resource=sink.resource, content_store=sink.store, object_ref=ObjectRef(**dict(reference.object_ref)),
            fact=binding['fact'], bounds=bounds)
        frame = encode_frame(record({'value':'ordinary business value'}, bounds, materials=(typed,)), bounds)
        root = store.put(iter((frame,)),max_bytes=len(frame),media_type=MATERIAL_RECORDS_MEDIA)
        facts = owned_content.engine_owned_material_facts(run.journal,(root,),bounds=bounds,deadline=execution._preparation_deadline)
        assert len(facts) == 1 and facts[0]['fact'] == binding['fact']
        assert facts[0]['action_id'] == execution._action.action_id
        with pytest.raises(TypeError):facts[0]['fact']['bytes']=0
        caller = ObjectRowsSink(execution._action, max_object_bytes=4096)
        caller._write_parent = execution._action
        caller._material_roots, caller._object_bounds = (root,), bounds
        caller._object_deadline = execution._preparation_deadline
        caller._collect_write_objects()
        assert set(caller.objects.objects) == {reference.object_ref['sha256']}
