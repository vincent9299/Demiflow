"""Real M14 body deletion plus M15 original result authority (combination only)."""
from pathlib import Path
from urllib.parse import urlsplit, unquote
import pytest
from demiflow.execution.storage import owned_content

pytestmark = pytest.mark.skipif(not hasattr(owned_content,'bind_engine_owned_content'),
                               reason='requires original M14 owned-content provider')


def test_exact_result_release_deletes_body_once_and_keeps_another_hold(tmp_path):
    from test_module_14_engine_owned import original_body
    from test_module_15_typed_closures import record_leaf
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.objects import ObjectRef
    with original_body(tmp_path) as (execution, sink, raw, reference, binding):
        journal, store, bounds = execution._action.context.journal, execution._store, execution._bounds
        typed = owned_content.bind_engine_owned_content(execution._action.context, store,
            action_id=execution._action.action_id, resource=sink.resource, content_store=sink.store,
            object_ref=ObjectRef(**dict(reference.object_ref)), fact=binding['fact'], bounds=bounds)
        root = record_leaf(store, 'body result', materials=(typed,))
        first,second=identity('first'),identity('second')
        for owner,op in (('first',first),('second',second)):
            journal.retain_artifact_closure(execution._action.context.fence,root,owner=owner,operation_id=op,bounds=bounds)
    # The original prepared fixture closes and releases its actual Run owner.
    body = Path(unquote(urlsplit(typed.object_ref['uri']).path))
    with journal._connection() as db:
        assert db.execute('SELECT count(*) FROM runtime_owner').fetchone()==(0,)
    before = journal.storage_usage()
    journal.release_materialized_closure_owner(root,owner='first',retain_operation_id=first)
    assert body.read_bytes() == raw and journal.storage_usage() == before
    journal.release_materialized_closure_owner(root,owner='second',retain_operation_id=second)
    assert not body.exists()
    assert journal.storage_usage() == before - len(raw)
    journal.release_materialized_closure_owner(root,owner='second',retain_operation_id=second)
    assert journal.storage_usage() == before - len(raw)
