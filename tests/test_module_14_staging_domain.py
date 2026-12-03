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


@pytest.mark.parametrize('foreign_device', (False, True))
def test_original_owner_exit_claim_spans_recovery_refund(tmp_path, monkeypatch, foreign_device):
    from demiflow.execution.contracts.dataflow import ArtifactCommand
    from demiflow.execution.storage.staging import (
        StagingLease, staging_paths, apply_artifact_command, recover_staging, staging_claim_here)
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        run, store = ex._action.context, ex.services.store
        before, slots = run.journal.storage_usage(), store.open_file_slots
        reservation = identity(['actual-exited-source', scope])
        owner, pending = staging_paths(store.root, store.store_id, reservation)
        writer = StagingLease.create(owner)
        try:
            apply_artifact_command(ex._action, ArtifactCommand(reservation, 'begin_staging', None,
                store.store_id, 64, allocation_scope_id=scope, scope_proposal=proposal),
                bounds=ex._bounds, binding=binding)
            pending.write_bytes(b'original partial body')
            assert recover_staging(ex._action, bounds=ex._bounds)['unknown'] == 1
            assert run.journal.storage_usage() == before + 64 and pending.exists()
        finally:
            writer.close()
        if foreign_device:
            # Device numbers are local observations, not stable shared-fs identity.
            # This checks replay comparison, not a claim of two physical hosts.
            with run.journal.execution_guard(run.fence) as db:
                db.execute('UPDATE runtime_dataflow_staging SET device=device+1 WHERE reservation_id=?', (reservation,))
        original, observed = run.journal.settle_dataflow_staging, []
        def settle(*args, **kwargs):
            proof = staging_claim_here(store.root, store_id=store.store_id, reservation_id=reservation)
            assert proof['owner_inode'] == owner.stat().st_ino and not pending.exists()
            assert proof['creator_host'] == 'local'
            with pytest.raises(TypeError):
                proof['owner_inode'] = 0
            observed.append(proof)
            return original(*args, **kwargs)
        monkeypatch.setattr(run.journal, 'settle_dataflow_staging', settle)
        result = recover_staging(ex._action, bounds=ex._bounds)
        assert result['reconciled'] == 1 and result['unknown'] == 0 and observed
        assert run.journal.storage_usage() == before
        assert not owner.exists() and not pending.exists()
        assert store.open_file_slots == slots
        with pytest.raises(DataflowError, match='No original staging'):
            staging_claim_here(store.root, store_id=store.store_id, reservation_id=reservation)


def test_recovery_refund_rechecks_original_domain_in_its_actual_sql_transaction(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow import ArtifactCommand
    from demiflow.execution.storage.staging import (
        StagingLease, staging_paths, apply_artifact_command, recover_staging)
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, _):
        run, store = ex._action.context, ex.services.store
        before = run.journal.storage_usage()
        reservation = identity(['actual-domain-loss-before-refund', scope])
        owner, pending = staging_paths(store.root, store.store_id, reservation)
        writer = StagingLease.create(owner)
        try:
            apply_artifact_command(ex._action, ArtifactCommand(reservation, 'begin_staging', None,
                store.store_id, 64, allocation_scope_id=scope, scope_proposal=proposal),
                bounds=ex._bounds, binding=binding)
            pending.write_bytes(b'original partial body')
        finally:
            writer.close()
        source_key = identity(['artifact-domain-proof-v1', ex._action.action_id, store.store_id, 'local'])
        actual_settle = run.journal.settle_dataflow_staging
        def settle(*args, **kwargs):
            # The real physical owner was already claimed and its pending body
            # removed. Losing authority now must still preserve its reservation.
            assert owner.exists() and not pending.exists()
            with run.journal.execution_guard(run.fence) as db:
                original, = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (source_key,)).fetchone()
                db.execute('DELETE FROM runtime_sources WHERE action_id=?', (source_key,))
            try:
                return actual_settle(*args, **kwargs)
            finally:
                with run.journal.execution_guard(run.fence) as db:
                    db.execute('INSERT INTO runtime_sources(action_id,document) VALUES(?,?)', (source_key, original))
        with monkeypatch.context() as fault:
            fault.setattr(run.journal, 'settle_dataflow_staging', settle)
            result = recover_staging(ex._action, bounds=ex._bounds)
        assert result['unknown'] == 1 and result['reconciled'] == 0
        assert run.journal.storage_usage() == before + 64 and owner.exists() and not pending.exists()
        assert recover_staging(ex._action, bounds=ex._bounds)['reconciled'] == 1
        assert run.journal.storage_usage() == before and not owner.exists()
