"""Retiring one closure cannot remove another admitted reason to keep its bytes."""
import pytest

from demiflow.execution.journal import artifact_closures
from test_module_15_typed_closures import stored, record_leaf, hold, release


@pytest.mark.parametrize('guard', ['none', 'direct', 'live_scope'])
def test_retirement_retry_preserves_other_original_holders(tmp_path, monkeypatch, guard):
    with stored(tmp_path) as (journal, store, bounds), journal.connection_scope():
        ref = record_leaf(store, 'original paid result')
        hold(journal, ref, bounds, 'source')
        if guard == 'direct':
            journal.bind_artifact_owner('fence', ref, owner='source', operation_id='direct-pin')
        elif guard == 'live_scope':
            # An already admitted producer receipt is independent of this
            # closure. This test exercises retirement, not scope admission.
            with journal.execution_guard('fence') as db:
                db.execute('INSERT INTO runtime_artifact_scope_members '
                    '(scope_id,store_id,digest,key,owner,worker_origin,bytes,charge_id,transferred,status) '
                    "VALUES (?,?,?,?,?,?,?,?,0,'live')",
                    ('scope', ref.store_id, ref.digest, ref.key, 'source', 'birth', ref.size_bytes, 'charge'))

        drop = artifact_closures._drop_unheld_owner
        def interrupted(db, member):
            drop(db, member)
            raise OSError('interrupted retirement')
        with monkeypatch.context() as patch:
            patch.setattr(artifact_closures, '_drop_unheld_owner', interrupted)
            with pytest.raises(OSError, match='interrupted retirement'):
                release(journal, ref, 'source')
        assert 'source' in journal.artifact_owners(ref, limit=8)[0]
        release(journal, ref, 'source')
        release(journal, ref, 'source')
        assert ('source' in journal.artifact_owners(ref, limit=8)[0]) == (guard != 'none')
        with journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members').fetchone() == (0,)
            assert db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                              (ref.store_id, ref.digest)).fetchone() == (ref.size_bytes,)
