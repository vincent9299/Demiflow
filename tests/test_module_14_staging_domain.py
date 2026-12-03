"""Original staging registration retains its actual collector observation."""
import time

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.lease import collector_fact_here
from demiflow.execution.storage.staging import inspect_chunk_staging_owner
from test_chunk_scope_accounting import original_source, held_source_staging, amounts


def test_original_domain_observation_spans_the_actual_staging_transaction(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        run, store = ex._action.context, ex.services.store
        before, slots = run.journal.storage_usage(), store.open_file_slots
        original = run.journal.begin_dataflow_staging
        observations = []
        def begin(*args, **kwargs):
            proof = kwargs['physical_proof']
            fact = collector_fact_here(store.root, store_id=store.store_id, host_id=proof['creator_host'])
            assert thaw_json(fact) == run.journal.artifact_domain_proof(store_id=store.store_id,
                host_id=proof['creator_host'], action_id=ex._action.action_id, max_bytes=65536)
            observations.append(fact)
            return original(*args, **kwargs)
        monkeypatch.setattr(run.journal, 'begin_dataflow_staging', begin)
        with held_source_staging(ex, binding, scope, proposal):
            assert observations and run.journal.storage_usage() == before + 64
            with pytest.raises(DataflowError, match='No original collector'):
                collector_fact_here(store.root, store_id=store.store_id, host_id='local')
        assert run.journal.storage_usage() == before
        assert store.open_file_slots == slots


def test_missing_original_host_fact_cannot_admit_a_chunk_staging_byte(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        run, store = ex._action.context, ex.services.store
        before, slots = run.journal.storage_usage(), store.open_file_slots
        key = identity(['artifact-domain-proof-v1', ex._action.action_id, store.store_id, 'local'])
        with run.journal.execution_guard(run.fence) as db:
            original, = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (key,)).fetchone()
            db.execute('DELETE FROM runtime_sources WHERE action_id=?', (key,))
        try:
            with pytest.raises(DataflowError, match='original') as failed:
                with held_source_staging(ex, binding, scope, proposal):
                    pytest.fail('Missing domain fact admitted staging')
            assert failed.value.code == 'FENCED'
            assert amounts(ex, scope) == (before, None, [])
            assert store.open_file_slots == slots
        finally:
            with run.journal.execution_guard(run.fence) as db:
                db.execute('INSERT INTO runtime_sources(action_id,document) VALUES(?,?)', (key, original))


def test_expired_original_staging_deadline_cannot_observe_an_owner(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        run, store = ex._action.context, ex.services.store
        before, slots = run.journal.storage_usage(), store.open_file_slots
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            with inspect_chunk_staging_owner(ex._action, store_id=store.store_id,
                    reservation_id='a' * 64, bounds=ex._bounds, deadline=time.monotonic() - 1):
                pytest.fail('Expired staging observation opened')
        assert amounts(ex, scope) == (before, None, [])
        assert store.open_file_slots == slots


@pytest.mark.parametrize('clock', ('wall', 'monotonic', 'caller'))
def test_staging_recovery_keeps_occupation_when_any_original_clock_expires(tmp_path, monkeypatch, clock):
    from demiflow.execution.storage.staging import recover_staging
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        run, store = ex._action.context, ex.services.store
        with held_source_staging(ex, binding, scope, proposal):
            before, slots = run.journal.storage_usage(), store.open_file_slots
            saved = run.deadline, run.started
            options = {}
            try:
                if clock == 'wall':
                    run.deadline = time.time() - 1
                elif clock == 'monotonic':
                    run.started = time.monotonic() - run.limits['timeout_s'] - 1
                else:
                    options['deadline'] = time.monotonic() - 1
                result = recover_staging(ex._action, bounds=ex._bounds, **options)
                assert result == dict(scanned=0, reconciled=0, unknown=0,
                                      inspected_bytes=0, limit_reached=True)
                assert run.journal.storage_usage() == before
                assert len(run.journal.pending_dataflow_staging(run.fence)) == 1
                assert store.open_file_slots == slots
            finally:
                run.deadline, run.started = saved
