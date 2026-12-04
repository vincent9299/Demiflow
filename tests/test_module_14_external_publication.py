"""Actual sealed writes acquire their persistent domain before business I/O."""
from dataclasses import asdict, replace
from pathlib import Path

import pytest

from demiflow import data
from demiflow.collect.document_library import DocumentLibrary
from demiflow.collect.document_library_target import DocumentLibraryTarget
from demiflow.execution.contracts.dataflow import DomainProof, ExternalContent, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.sinks import write_external_content_declarations
from demiflow.execution.storage.owned_content import publish_external_challenge
from test_module_14_runtime_fixture import prepared
from test_module_14_external_challenge import prepared as stopped_before_publication
from test_module_15_external_challenge import external_reader, original


def target_at(root):
    return DocumentLibraryTarget(DocumentLibrary(root / 'index', root / 'objects'), 'request',
        max_bytes=4096, max_document_bytes=4096, max_receipt_bytes=4096, index_cache_mb=1)


def write_scope(execution):
    node = next(node for node in execution._graph.nodes if node.kernel.kind == 'WriteOp')
    declaration, = write_external_content_declarations(node.kernel)
    scope = dict(schema='demiflow.write.v1', node_id=node.occurrence_id,
        sink_id=node.occurrence_id, target=thaw_json(node.kernel.configuration['target']), no_effect=None)
    run = execution._action.context
    run.journal.bind_commit_scope(run.fence, 'original-publication', execution._action.action_id, scope)
    return node, declaration, scope


def test_actual_preparer_creates_only_original_sealed_write_destination(tmp_path):
    root = tmp_path / 'new' / 'library'
    target = target_at(root)
    assert not root.exists()
    with prepared(tmp_path, data.from_items([{'value': 1}]).write(target, mode='append'),
                  options={'max_active_workers': 1}) as execution:
        node, declaration, scope = write_scope(execution)
        run = execution._action.context
        assert not execution._started and not (root / 'index').exists()
        assert (root / 'objects').is_dir()
        result = run.journal.external_publication_binding(run.fence,
            parent_action_id=execution._action.action_id, scope_action_id='original-publication',
            occurrence_id=node.occurrence_id, target_identity=scope['target'],
            provider=declaration['provider'], store_identity=thaw_json(declaration['store_identity']),
            host_id='local', bounds=execution._bounds)
        proof = DomainProof(**result['proof'])
        with publish_external_challenge(execution._action, occurrence_id=node.occurrence_id,
                declaration=declaration, store=execution._store, bounds=execution._bounds,
                deadline=execution._preparation_deadline) as (challenge, observation):
            assert proof.namespace_digest == observation['namespace_digest']
            reference = ExternalContent('external_content', declaration['provider'], proof.store_id,
                asdict(challenge), 32, proof, declaration['retention'])
            binding = run.journal.external_content_binding(reference, bounds=execution._bounds)
            assert binding['challenge_ref'] == asdict(challenge)
        # Only the admitted nonce exists. No document conversion/index/open was
        # performed by the generic preparation path.
        assert [path.stat().st_size for path in (root / 'objects').glob('*/*')] == [32]


def test_missing_reader_namespace_never_acquires_write_creation_permission(tmp_path):
    root = tmp_path / 'absent-reader'
    with stopped_before_publication(tmp_path, data.range(1).map(external_reader(root)),
                                    options={'max_active_workers': 1}) as execution:
        arguments = original(execution)
        arguments.pop('action_id')
        with pytest.raises(DataflowError, match='missing reader namespace'):
            with publish_external_challenge(execution._action, **arguments, store=execution._store,
                                            deadline=execution._preparation_deadline):
                pytest.fail('Reader was promoted to a destination owner')
        assert not root.exists()


def test_published_write_destination_is_never_recreated_on_retry(tmp_path):
    root = tmp_path / 'library'
    target = target_at(root)
    with prepared(tmp_path, data.from_items([{'value': 1}]).write(target, mode='append'),
                  options={'max_active_workers': 1}) as execution:
        node, declaration, _ = write_scope(execution)
        physical = root / 'objects'
        physical.rename(root / 'old-objects')
        before = execution._action.context.journal.storage_usage()
        with pytest.raises(FileNotFoundError):
            with publish_external_challenge(execution._action, occurrence_id=node.occurrence_id,
                    declaration=declaration, store=execution._store, bounds=execution._bounds,
                    deadline=execution._preparation_deadline):
                pytest.fail('Published destination was recreated')
        assert not physical.exists()
        assert execution._action.context.journal.storage_usage() == before


def publication_maker(execution, *, bounds=None, target=None):
    from demiflow.objects import LocalObjectStore
    from demiflow.execution.pipeline.run_context import RunAction
    from demiflow.execution.storage.owned_content import bind_external_publication_content
    node, declaration, scope = write_scope(execution)
    run = execution._action.context
    action = RunAction(run, 'original-publication', scope)
    store = LocalObjectStore(**{key: value for key, value in declaration['store_identity'].items()
                               if key != 'layout'})
    maker = bind_external_publication_content(store, action=action,
        parent_action_id=execution._action.action_id, occurrence=node.occurrence_id,
        target_identity=scope['target'] if target is None else target,
        artifact_store=execution._store, bounds=bounds or execution._bounds)
    return store, maker


def test_publication_maker_uses_actual_driver_and_original_scope_without_gc(tmp_path):
    target = target_at(tmp_path / 'library')
    with prepared(tmp_path, data.from_items([{'value': 1}]).write(target, mode='append'),
                  options={'max_active_workers': 1}) as execution:
        from demiflow.execution.storage.owned_content import inspect_external_content
        assert execution._store.reclamation_binding is None
        store, maker = publication_maker(execution)
        raw = b'original publication content'
        object_ref = store.put(raw, max_bytes=len(raw))
        slots = execution._store.open_file_slots
        typed = maker(object_ref, len(raw))
        assert typed.provider == 'local_sha256_v1' and typed.retention == 'provider_persistent'
        assert typed.domain.host_id == 'local'
        version = inspect_external_content(execution._action.context.journal, typed,
            store=execution._store, bounds=execution._bounds, deadline=execution._preparation_deadline,
            check=execution._action.context.check_stop)
        assert version['size'] == len(raw) and execution._store.open_file_slots == slots
        assert not Path(target.library.index_path).exists()


def test_publication_maker_rejects_foreign_target_before_business_io(tmp_path):
    target = target_at(tmp_path / 'library')
    with prepared(tmp_path, data.from_items([{'value': 1}]).write(target, mode='append'),
                  options={'max_active_workers': 1}) as execution:
        files = set((tmp_path / 'library' / 'objects').rglob('*'))
        with pytest.raises(DataflowError):
            publication_maker(execution, target={'foreign': 'target'})
        assert set((tmp_path / 'library' / 'objects').rglob('*')) == files
        assert not Path(target.library.index_path).exists()


def test_publication_maker_preserves_its_one_original_deadline(tmp_path, monkeypatch):
    import time
    target = target_at(tmp_path / 'library')
    with prepared(tmp_path, data.from_items([{'value': 1}]).write(target, mode='append'),
                  options={'max_active_workers': 1}) as execution:
        store, maker = publication_maker(execution, bounds=replace(execution._bounds, timeout_ms=500))
        raw = b'original content'
        object_ref = store.put(raw, max_bytes=len(raw))
        expired = time.monotonic() + 1
        with monkeypatch.context() as fault:
            fault.setattr(time, 'monotonic', lambda: expired)
            with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
                maker(object_ref, len(raw))
