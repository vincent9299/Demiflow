"""SQL retirement never publishes physical deletion before its original commit."""
import time

import pytest

from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal import artifact_closures
from demiflow.execution.storage import owned_content
from demiflow.objects import ObjectRef
from test_module_14_engine_owned import original_body
from test_module_15_typed_closures import record_leaf


@pytest.mark.parametrize('rollback', [False, True])
def test_metadata_prefix_keeps_owned_body_and_charge_until_post_commit_cleanup(tmp_path, rollback):
    with original_body(tmp_path, limits={'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_scratch_bytes': 512 << 20, 'memory_bytes': 1536 << 20}) as (execution, sink, raw, reference, binding):
        run, store = execution._action.context, execution._store
        journal, fence, bounds = run.journal, run.fence, execution._bounds
        typed = owned_content.bind_engine_owned_content(run, store,
            action_id=execution._action.action_id, resource=sink.resource, content_store=sink.store,
            object_ref=ObjectRef(**dict(reference.object_ref)), fact=binding['fact'], bounds=bounds)
        root = record_leaf(store, 'original result', materials=(typed,))
        operation = identity('owned-prefix-retention')
        journal.retain_artifact_closure(fence, root, owner='original', operation_id=operation, bounds=bounds)
        body = sink.root / typed.object_ref['sha256'][:2] / typed.object_ref['sha256']
        charged = journal.storage_usage()
        class LostCommit(Exception):
            pass
        def retire(*, abort=False):
            with journal.execution_guard(fence) as db:
                journal._release_artifact_closure(db, root, owner='original',
                    operation_id=identity('owned-prefix-release'))
                artifact_closures._retire_metadata_prefix(journal, db, deadline=time.monotonic() + 20)
                assert db.execute('SELECT closure_state,external_count FROM runtime_artifact_closures '
                    'WHERE operation_id=?', (operation,)).fetchone() == ('retiring', 1)
                assert body.read_bytes() == raw
                if abort:
                    raise LostCommit()
        if rollback:
            with pytest.raises(LostCommit):
                retire(abort=True)
            with journal._connection() as db:
                assert artifact_closures.complete(db, operation)
            assert journal.artifact_owners(root, limit=8)[0] == ('original',)
        retire()
        assert body.read_bytes() == raw and journal.storage_usage() == charged
        artifact_closures.drain(journal, fence=fence, deadline=time.monotonic() + 20)
        assert not body.exists()
        assert journal.storage_usage() == charged - len(raw)
        with journal._connection() as db:
            assert db.execute('SELECT closure_state,external_count FROM runtime_artifact_closures '
                'WHERE operation_id=?', (operation,)).fetchone() == ('retired', 0)
