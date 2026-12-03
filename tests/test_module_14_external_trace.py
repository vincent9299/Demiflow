"""Real sealed provider/host facts precede typed external dependency reads."""
from contextlib import contextmanager
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts.dataflow import DomainProof, ExternalContent, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import encode_record_material_reference
from demiflow.execution.storage.gc import _Trace
from demiflow.execution.storage.owned_content import prepare_external_bindings
from demiflow.objects import LocalObjectStore
from test_module_14_external_challenge import original_provider
from test_runtime_v3_x import make_record


@contextmanager
def material(tmp_path):
    from demiflow.execution.journal.artifact_domains import worker_external_binding
    from demiflow.execution.journal.control_decode import ControlDecode
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from test_module_15_external_challenge import original
    with original_provider(tmp_path) as (ex, root, _, _):
        prepare_external_bindings(ex._action, graph=ex._graph, hosts=ex.services.hosts,
            store=ex._store, bounds=ex._bounds, deadline=ex._preparation_deadline,
            provider=ex.services.resources.provider)
        args = original(ex)
        budget = ControlBudget(capacity_bytes=4 << 20, completion_bytes=1 << 20)
        hold = budget.acquire(('read-original-external-binding',), 4096, lane='control')
        try:
            value = worker_external_binding(ex._action.context.journal, action_id=args['action_id'],
                occurrence_id=args['occurrence_id'], host_id=ex.services.hosts[0].host_id,
                provider=args['declaration']['provider'],
                store_identity=thaw_json(args['declaration']['store_identity']),
                bounds=ex._bounds, memory_admission=ControlDecode(hold))
        finally:
            hold.release()
        body = b'actual persistent content'
        ref = LocalObjectStore(root, store_id='external').put(body)
        reference = ExternalContent('external_content', 'local_sha256_v1', 'external', asdict(ref), len(body),
                                    DomainProof(**thaw_json(value['proof'])), 'provider_persistent')
        yield ex, root, body, reference


def frame(ex, reference, *, sidecar=True):
    from demiflow.execution.contracts.record_codec import frame_parts, RECORD_FRAMES_MEDIA_TYPE
    row = make_record({'ordinary': encode_record_material_reference(reference)})
    if sidecar:
        row = replace(row, material_refs=(reference,))
    _, parts = frame_parts(row, ex._bounds)
    try:
        return ex._store.put(parts, max_bytes=ex._bounds.max_control_bytes, media_type=RECORD_FRAMES_MEDIA_TYPE)
    finally:
        parts.close()


def test_actual_registered_external_sidecar_is_verified_and_separate_from_artifact_roots(tmp_path):
    with material(tmp_path) as (ex, _, body, reference):
        journal, store = ex._action.context.journal, ex._store
        parent = frame(ex, reference)
        before, slots = journal.storage_usage(), store.open_file_slots
        trace = _Trace(journal, ex._bounds, typed_roots=True, deadline=ex._preparation_deadline)
        assert trace.walk(roots=(parent,)) == {(parent.store_id, parent.digest)}
        dependency, = trace.external_dependencies
        assert dependency['reference'] == reference and dependency['role'] == 'material'
        assert dependency['physical_version']['size'] == len(body) and trace.max_depth == 1
        with pytest.raises(TypeError):
            dependency['physical_version']['size'] = 0
        assert journal.storage_usage() == before and store.open_file_slots == slots
        opaque = frame(ex, reference, sidecar=False)
        trace = _Trace(journal, ex._bounds, typed_roots=True, deadline=ex._preparation_deadline)
        assert trace.walk(roots=(opaque,)) == {(opaque.store_id, opaque.digest)}
        assert not trace.external_dependencies and trace.max_depth == 0


@pytest.mark.parametrize('fault', ('bytes', 'namespace', 'unregistered'))
def test_external_material_loss_or_unregistered_proof_never_completes_trace(tmp_path, monkeypatch, fault):
    with material(tmp_path) as (ex, root, body, reference):
        actual = root / reference.object_ref['sha256'][:2] / reference.object_ref['sha256']
        if fault == 'bytes':
            actual.write_bytes(b'x' * len(body))
        elif fault == 'namespace':
            root.rename(root.with_name('detached'))
            root.mkdir()
        else:
            reference = replace(reference, domain=replace(reference.domain, host_id='foreign-host'))
            import demiflow.objects
            monkeypatch.setattr(demiflow.objects, 'inspect_local_content',
                                lambda *a, **kw: pytest.fail('Unregistered provider reached physical inspection'))
        parent = frame(ex, reference)
        trace = _Trace(ex._action.context.journal, ex._bounds, typed_roots=True, deadline=ex._preparation_deadline)
        with pytest.raises(DataflowError, match='FENCED|CORRUPT_ARTIFACT'):
            trace.walk(roots=(parent,))
        assert not trace.external_dependencies


def test_final_closure_transaction_keeps_the_exact_external_version_verified_by_trace(tmp_path, monkeypatch):
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.journal.artifact_closures import complete
    with material(tmp_path) as (ex, root, body, reference):
        journal, fence = ex._action.context.journal, ex._action.context.fence
        parent = frame(ex, reference)
        operation = identity('external-version-before-final-transaction')
        actual_walk = _Trace.walk
        def walk(trace, **options):
            result = actual_walk(trace, **options)
            target = root / reference.object_ref['sha256'][:2] / reference.object_ref['sha256']
            replacement = target.with_name('replacement')
            replacement.write_bytes(body)
            replacement.replace(target)
            return result
        with monkeypatch.context() as fault:
            fault.setattr(_Trace, 'walk', walk)
            with pytest.raises(DataflowError, match='FENCED|CORRUPT_ARTIFACT'):
                journal.retain_artifact_closure(fence, parent, owner='original-holder',
                    operation_id=operation, bounds=ex._bounds)
        with journal._connection() as db:
            assert not complete(db, operation)


def test_artifact_root_reuse_cannot_hide_missing_original_external_content(tmp_path):
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.journal.artifact_closures import complete
    with material(tmp_path) as (ex, root, _, reference):
        journal, fence = ex._action.context.journal, ex._action.context.fence
        parent = frame(ex, reference)
        first, second = identity('external-before-missing'), identity('external-after-missing')
        journal.retain_artifact_closure(fence, parent, owner='first', operation_id=first, bounds=ex._bounds)
        (root / reference.object_ref['sha256'][:2] / reference.object_ref['sha256']).unlink()
        with pytest.raises(DataflowError, match='FENCED|CORRUPT_ARTIFACT'):
            journal.retain_artifact_closure(fence, parent, owner='second', operation_id=second, bounds=ex._bounds)
        with journal._connection() as db:
            assert not complete(db, second)


def test_actual_external_version_hold_reuses_verified_bytes_but_checks_live_incarnation(tmp_path, monkeypatch):
    from demiflow.execution.storage.owned_content import hold_external_versions, external_content_version_here
    import demiflow.objects
    with material(tmp_path) as (ex, root, body, reference):
        parent = frame(ex, reference)
        trace = _Trace(ex._action.context.journal, ex._bounds, typed_roots=True, deadline=ex._preparation_deadline)
        trace.walk(roots=(parent,))
        dependency, = trace.external_dependencies
        slots = ex._store.open_file_slots
        monkeypatch.setattr(demiflow.objects, 'inspect_local_content',
                            lambda *a, **kw: pytest.fail('Version recheck reread already verified immutable bytes'))
        journal = ex._action.context.journal
        with pytest.raises(DataflowError, match='No original external content'):
            external_content_version_here(journal.directory, reference=reference)
        with hold_external_versions(journal, ex._bounds, (dependency, dependency),
                store_id=parent.store_id, deadline=ex._preparation_deadline):
            observed = external_content_version_here(journal.directory, reference=reference)
            assert observed == dependency['physical_version']
            with pytest.raises(TypeError):
                observed['size'] = 0
            assert ex._store.open_file_slots == slots + 3
            target = root / reference.object_ref['sha256'][:2] / reference.object_ref['sha256']
            replacement = target.with_name('replacement')
            replacement.write_bytes(body)
            replacement.replace(target)
            with pytest.raises(DataflowError, match='physical version'):
                external_content_version_here(journal.directory, reference=reference)
        assert ex._store.open_file_slots == slots
        with pytest.raises(DataflowError, match='No original external content'):
            external_content_version_here(journal.directory, reference=reference)


@pytest.mark.parametrize('limit', ('files', 'deadline'))
def test_external_hold_cannot_skip_original_limits_or_leave_an_observation(tmp_path, limit):
    import time
    from demiflow.execution.storage.owned_content import hold_external_versions, external_content_version_here
    with material(tmp_path) as (ex, _, _, reference):
        journal = ex._action.context.journal
        parent = frame(ex, reference)
        trace = _Trace(journal, ex._bounds, typed_roots=True, deadline=ex._preparation_deadline)
        trace.walk(roots=(parent,))
        slots = ex._store.open_file_slots
        bounds = replace(ex._bounds, max_open_files=4) if limit == 'files' else ex._bounds
        deadline = time.monotonic() - 1 if limit == 'deadline' else ex._preparation_deadline
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED|DEADLINE_EXCEEDED'):
            with hold_external_versions(journal, bounds, trace.external_dependencies,
                    store_id=parent.store_id, deadline=deadline):
                pytest.fail('External version hold exceeded its original limit')
        assert ex._store.open_file_slots == slots
        with pytest.raises(DataflowError, match='No original external content'):
            external_content_version_here(journal.directory, reference=reference)
