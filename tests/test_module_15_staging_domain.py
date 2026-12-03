"""Chunk admission and recovery locators retain original staging/domain facts."""
import json

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.recovery_contract import identity
from test_chunk_scope_accounting import original_source, held_source_staging, amounts
from test_module_15_typed_closures import stored, put


def test_original_staging_scope_locator_is_readonly_and_not_a_claim(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        journal, store = ex._action.context.journal, ex.services.store
        with held_source_staging(ex, binding, scope, proposal) as (reservation, _, _):
            before = journal.path.read_bytes()
            assert journal.artifact_staging_scope(reservation, store_id=store.store_id) == scope
            assert journal.artifact_scope_action(scope) == ex._action.action_id
            assert journal.path.read_bytes() == before
            with pytest.raises(UnprovenGC, match='matching original'):
                journal.artifact_staging_scope(reservation, store_id='another-store')
            with pytest.raises(UnprovenGC, match='matching original'):
                journal.artifact_staging_scope('missing', store_id=store.store_id)


def test_original_unscoped_driver_reservation_is_explicit_none(tmp_path):
    with stored(tmp_path) as (journal, store, _):
        put(store, b'original driver output')
        with journal._connection() as db:
            reservation, = db.execute('SELECT reservation_id FROM runtime_dataflow_staging WHERE store_id=? LIMIT 1',
                                     (store.store_id,)).fetchone()
        before = journal.path.read_bytes()
        assert journal.artifact_staging_scope(reservation, store_id=store.store_id) is None
        assert journal.path.read_bytes() == before


def test_changed_domain_after_observation_is_refused_before_scope_or_charge(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        run, store = ex._action.context, ex.services.store
        journal = run.journal
        before = journal.storage_usage()
        source = identity(['artifact-domain-proof-v1', ex._action.action_id, store.store_id, 'local'])
        original = journal.begin_dataflow_staging
        calls = []
        def begin(*args, **kwargs):
            with journal.execution_guard(run.fence) as db:
                raw, = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (source,)).fetchone()
                fact = json.loads(raw)
                fact['proof']['payload']['namespace_digest'] = 'f' * 64
                db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (json.dumps(fact), source))
            try:
                calls.append(args[1])
                return original(*args, **kwargs)
            finally:
                with journal.execution_guard(run.fence) as db:
                    db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (raw, source))
        monkeypatch.setattr(journal, 'begin_dataflow_staging', begin)
        with pytest.raises(DataflowError, match='original transaction fact'):
            with held_source_staging(ex, binding, scope, proposal):
                pytest.fail('Changed original domain admitted a byte')
        assert calls
        assert amounts(ex, scope) == (before, None, [])
        with journal._connection() as db:
            assert not db.execute('SELECT 1 FROM runtime_dataflow_staging WHERE reservation_id=?', (calls[0],)).fetchone()
