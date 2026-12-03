"""Actual typed sidecars retain persistent dependencies through original closures."""
import json
import sqlite3

import pytest

from demiflow.objects import ObjectRef
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal import artifact_closures as closures
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_14_external_trace import material, frame


def test_external_relation_survives_actual_typed_reuse_and_never_refunds_provider(tmp_path, monkeypatch):
    with material(tmp_path) as (ex, _, body, reference):
        journal, fence = ex._action.context.journal, ex._action.context.fence
        local = frame(ex, reference)
        first, second = identity('external-first'), identity('external-second')
        charged = journal.storage_usage()
        journal.retain_artifact_closure(fence, local, owner='first', operation_id=first, bounds=ex._bounds)
        # The original complete subtree retains its provider relation. Reuse
        # never invents another external body or reinterprets ordinary JSON.
        import demiflow.objects
        with monkeypatch.context() as check:
            check.setattr(demiflow.objects, 'inspect_local_content',
                          lambda *a, **k: pytest.fail('Complete reused proof re-inspected provider content'))
            journal.retain_artifact_closure(fence, local, owner='second', operation_id=second, bounds=ex._bounds)
        with journal._connection() as db:
            count, expanded, external, raw = db.execute('SELECT member_count,expanded_count,external_count,'
                'external_dependencies FROM runtime_artifact_closures WHERE operation_id=?', (first,)).fetchone()
            assert (count, expanded, external) == (2, 1, 1)
            dependency, = json.loads(raw)
            assert dependency['physical_version']['size'] == len(body)
            assert dependency['reference']['retention'] == 'provider_persistent'
            assert db.execute('SELECT external_count FROM runtime_artifact_closures WHERE operation_id=?',
                              (second,)).fetchone() == (0,)
            assert not db.execute("SELECT 1 FROM runtime_dataflow_objects WHERE store_id='external'").fetchone()
        journal.release_artifact_closure(fence, local, owner='first', operation_id=identity('release-first'))
        with journal._connection() as db:
            assert closures.complete(db, first)
            assert db.execute('SELECT external_count FROM runtime_artifact_closures WHERE operation_id=?',
                              (first,)).fetchone() == (1,)
        journal.release_artifact_closure(fence, local, owner='second', operation_id=identity('release-second'))
        with journal._connection() as db:
            assert db.execute('SELECT external_count,external_dependencies FROM runtime_artifact_closures '
                              'WHERE operation_id=?', (first,)).fetchone() == (0, None)
        assert ObjectRef(**reference.object_ref).read(max_bytes=len(body)) == body
        binding = journal.external_content_binding(reference, bounds=ex._bounds)
        assert ObjectRef(**binding['challenge_ref']).read(max_bytes=32)
        assert journal.storage_usage() == charged


@pytest.mark.parametrize('replace_after_hold', [False, True])
def test_external_final_version_is_reobserved_inside_original_writer(tmp_path, monkeypatch, replace_after_hold):
    from demiflow.execution.storage import owned_content
    with material(tmp_path) as (ex, root, body, reference):
        journal, fence = ex._action.context.journal, ex._action.context.fence
        local = frame(ex, reference)
        operation = identity('external-final-sql')
        original = owned_content.external_content_version_here
        observed = []
        def checked(directory, *, reference):
            with sqlite3.connect(journal.path, timeout=0) as other:
                with pytest.raises(sqlite3.OperationalError, match='locked'):
                    other.execute('BEGIN IMMEDIATE')
            observed.append(True)
            if replace_after_hold:
                path = root / reference.object_ref['sha256'][:2] / reference.object_ref['sha256']
                replacement = path.with_name('replacement')
                replacement.write_bytes(body)
                replacement.replace(path)
            return original(directory, reference=reference)
        monkeypatch.setattr(owned_content, 'external_content_version_here', checked)
        if replace_after_hold:
            with pytest.raises(DataflowError) as error:
                journal.retain_artifact_closure(fence, local, owner='final', operation_id=operation, bounds=ex._bounds)
            assert error.value.code == 'FENCED'
            with journal._connection() as db:
                assert not closures.complete(db, operation)
                assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                                  (operation,)).fetchone() == ('registering',)
        else:
            journal.retain_artifact_closure(fence, local, owner='final', operation_id=operation, bounds=ex._bounds)
            with journal._connection() as db:
                assert closures.complete(db, operation)
        assert observed == [True]
