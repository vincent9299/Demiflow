"""Source scope admission and actual byte transfers use the original journal.

The public compiler selects the proved parked plan. This component fixture
does not activate workers; actual SDK recovery has separate execution tests.
"""
from contextlib import contextmanager
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactCommand, PartitionWork, WorkerLease, thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id, compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.staging import StagingLease, staging_paths, apply_artifact_command
from test_module_14_runtime_fixture import prepared
from test_chunk_physical_candidate import LIMITS
from demiflow.execution.hosts.capacity import local_capacity_domain
from test_host_domain_proofs import declaration


@contextmanager
def original_source(tmp_path, monkeypatch):
    # Exercise the retained historical chunk protocol explicitly. New SDK
    # execution defaults to independent whole-operator saves; it must not be
    # globally switched back merely to construct this legacy custody fixture.
    from functools import partial
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        partial(dataflow.compile_physical_dataflow, _operator_checkpoints=False))
    # Select an actual validated durable candidate for this journal component
    # test; the ordinary optimizer may now keep whole on an equal-width tie.
    from demiflow.planning import dataflow_chunks
    monkeypatch.setattr(dataflow_chunks, 'prefer_chunk_candidate',
        lambda graph, whole, candidate: bool(candidate.chunk_policies) and
        all(cp.handoff_mode == 'durable_incremental' for cp in candidate.chunk_policies.values()))
    # The finite durable domain needs the provider declaration AND the real
    # bidirectional filesystem/lock probe performed by ordinary preparation.
    # Two admitted workers let the actual planner prove a chunk pipeline; a
    # one-worker tie correctly keeps whole and cannot exercise scoped custody.
    with local_capacity_domain(str(tmp_path/'capacity'), store_capabilities=declaration(tmp_path)), \
            prepared(tmp_path, data.range(8).select_columns(['id']),
                  limits={**LIMITS, 'max_state_bytes': 32 << 20, 'max_control_bytes': 64 << 20},
                  options={'max_active_workers': 2, 'default_partitions': 1, 'durability': 'durable'}) as execution:
        p = execution._physical
        assert execution.services.store.reclamation_binding is not None
        assert all(host.online_reclamation_domains == (p.policy.store_id,)
                   for host in execution.services.hosts)
        cp, = p.chunk_policies.values()
        assert cp.handoff_mode == 'durable_incremental'
        source = next(stage for stage in p.stages if execution._graph.sources[0] in stage.occurrences)
        action, service = execution._action, execution.services.journal_service
        work = PartitionWork('demiflow.partition_work.v1',
            compute_whole_work_id(action.action_id, p.plan_revision, source.stage_id, source.partitions[0]),
            source.stage_id, source.partitions[0], cp.source_split_ids, ())
        lease = WorkerLease('source-allocation', 'source-boot', source.stage_id, source.partitions,
                             'local', 'source-endpoint', execution._sealed.code_pin_ref, 2**62)
        service.register_worker(lease, source.occurrences, work=work, assignment_epoch=1)
        revision = service._worker_binding(lease.allocation_id)['revision']
        binding = (lease.allocation_id, lease.boot_id, work.work_id, 1, revision)
        split = p.splits[0]
        proposal = dict(domain_id=cp.domain_id, split_ordinal=0, chunk_ordinal=0,
            start=dict(split_id=split.split_id, offset=thaw_json(split.start_cursor), next_sequence=0,
                       end_of_input=False, lease_ref=None, pending_refs=[]))
        scope = compute_chunk_allocation_scope_id(action.context.ref.run_id, action.action_id, cp.domain_id, 0, 0)
        yield execution, binding, scope, proposal, cp


@contextmanager
def held_source_staging(execution, binding, scope, proposal, *, size=64):
    store, action = execution.services.store, execution._action
    reservation = identity(['scope-test-staging', scope, size])
    owner, pending = staging_paths(store.root, store.store_id, reservation)
    def apply(kind, *, amount=0, ref=None, **changes):
        command = ArtifactCommand(identity([reservation, kind, amount]), kind, ref, reservation, amount,
                                  allocation_scope_id=scope, **changes)
        return apply_artifact_command(action, command, bounds=execution._bounds, binding=binding)
    command = ArtifactCommand(reservation, 'begin_staging', None, store.store_id, size,
                               allocation_scope_id=scope, scope_proposal=proposal)
    lease = StagingLease.create(owner)
    try:
        apply_artifact_command(action, command, bounds=execution._bounds, binding=binding)
        yield reservation, command, apply
    finally:
        pending.unlink(missing_ok=True)
        # Cleanup follows actual file absence and the original authenticated work.
        if action.context.journal.dataflow_staging_owner(action.context.fence, reservation) is not None:
            owned = action.context.journal.dataflow_staging_owner(action.context.fence, reservation)
            if not owned[4]:
                apply('release_staging')
        lease.remove()
        lease.close()


def amounts(execution, scope):
    journal = execution._action.context.journal
    with journal._connection() as db:
        row = db.execute('SELECT peak_bytes,unused_bytes,status FROM runtime_artifact_scopes WHERE scope_id=?', (scope,)).fetchone()
        producer = db.execute('SELECT status FROM runtime_artifact_scope_producers WHERE scope_id=? ORDER BY stage_id', (scope,)).fetchall()
    return journal.storage_usage(), row, producer


def test_first_begin_and_growth_transfer_original_L_to_U_and_protect_it_from_native_writes(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (execution, binding, scope, proposal, cp):
        run = execution._action.context
        before = run.journal.storage_usage()
        with held_source_staging(execution, binding, scope, proposal) as (reservation, command, apply):
            pending, = run.journal.pending_dataflow_staging(run.fence)
            assert set(pending) == {'reservation_id', 'store_id', 'device', 'inode', 'publication', 'physical_proof'}
            assert pending['reservation_id'] == reservation and pending['publication'] is None
            assert pending['physical_proof']['schema'] == 'demiflow.staging_owner_proof.v1'
            used, row, producers = amounts(execution, scope)
            assert used == before + 64
            assert row == (cp.max_chunk_spill_bytes, cp.max_chunk_spill_bytes - 64, 'building')
            assert [item[0] for item in producers].count('unassigned') == len(execution._physical.stages) - 1
            assert replace(command) == command
            apply_artifact_command(execution._action, command, bounds=execution._bounds, binding=binding)
            assert amounts(execution, scope)[0:2] == (used, row)
            assert apply('grow_staging', amount=128).charged_bytes == 128
            assert apply('grow_staging', amount=80).charged_bytes == 128
            assert amounts(execution, scope)[0] == before + 128
            assert amounts(execution, scope)[1][1] == cp.max_chunk_spill_bytes - 128
            with pytest.raises(ExecutionBudgetExceeded):
                run.allocate_artifact(run.directory / 'scratch' / 'cannot-spend-L',
                    size=execution._bounds.max_spill_bytes - run.journal.storage_usage(), atomic=False)
            with pytest.raises(ExecutionBudgetExceeded):
                apply('grow_staging', amount=cp.max_chunk_spill_bytes + 1)
            assert amounts(execution, scope)[0] == before + 128
        # A real unused staging refund restores L; it does not return domain W.
        assert amounts(execution, scope)[0:2] == (before, (cp.max_chunk_spill_bytes, cp.max_chunk_spill_bytes, 'building'))


def test_wrong_scope_birth_or_first_cursor_cannot_create_a_responsibility(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (execution, binding, scope, proposal, cp):
        before = execution._action.context.journal.storage_usage()
        bad = {**proposal, 'start': {**proposal['start'], 'next_sequence': 1}}
        with pytest.raises(DataflowError, match='continuous source cursor'):
            with held_source_staging(execution, binding, scope, bad):
                pass
        with pytest.raises(DataflowError, match='sealed original domain'):
            with held_source_staging(execution, binding, 'f'*64, proposal):
                pass
        with pytest.raises(DataflowError, match='current original binding'):
            with held_source_staging(execution, (*binding[:4], binding[4] + 1), scope, proposal):
                pass
        assert amounts(execution, scope) == (before, None, [])


def test_scope_peak_rejection_rolls_back_the_new_scope_and_original_byte_charge(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (execution, binding, scope, proposal, cp):
        before = execution._action.context.journal.storage_usage()
        with pytest.raises(ExecutionBudgetExceeded):
            with held_source_staging(execution, binding, scope, proposal, size=cp.max_chunk_spill_bytes + 1):
                pass
        assert amounts(execution, scope) == (before, None, [])


def test_scope_cannot_change_during_growth_and_dedup_keeps_domain_obligation(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (execution, binding, scope, proposal, cp):
        store, action = execution.services.store, execution._action
        ref = store.put(iter([b'deduplicated']), max_bytes=12, media_type='application/octet-stream')
        before = action.context.journal.storage_usage()
        with held_source_staging(execution, binding, scope, proposal) as (reservation, command, apply):
            wrong = ArtifactCommand(identity(['wrong-scope', reservation]), 'grow_staging', None, reservation, 80,
                                    allocation_scope_id='f'*64)
            with pytest.raises(DataflowError, match='original chunk scope'):
                apply_artifact_command(action, wrong, bounds=execution._bounds, binding=binding)
            apply('prepare_staging', amount=ref.size_bytes, ref=ref)
            assert apply('settle_staging', amount=ref.size_bytes, ref=ref).charged_bytes == 0
            assert apply('settle_staging', amount=ref.size_bytes, ref=ref).charged_bytes == 0
        assert amounts(execution, scope)[0:2] == (before, (cp.max_chunk_spill_bytes, cp.max_chunk_spill_bytes, 'building'))
        with action.context.journal._connection() as db:
            assert db.execute('SELECT bytes,transferred FROM runtime_artifact_scope_members WHERE scope_id=?', (scope,)).fetchall() == [(12, 0)]
            owner = db.execute('SELECT owner FROM runtime_artifact_scope_members WHERE scope_id=?', (scope,)).fetchone()[0]
            assert db.execute('SELECT count(*) FROM artifact_owner WHERE store_id=? AND digest=?',
                              (ref.store_id, ref.digest)).fetchone()[0] > 0
        # Even an original trusted caller using the same owner text may only
        # drop its own closure/direct role, not the live scope producer role.
        assert store.retain_closure(ref, owner=owner).present is True
        store.release_closure(ref, owner=owner)
        store.retain(ref, owner=owner)
        store.release(ref, owner=owner)
        assert owner in action.context.journal.artifact_owners(ref, limit=64)[0]


def test_scope_full_peak_is_admitted_before_first_byte_not_after_writing(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (execution, binding, scope, proposal, cp):
        run = execution._action.context
        path = run.directory / 'scratch' / 'original-native-reservation'
        # Available bytes exclude both occupied U and the original outstanding
        # L/P. Leave exactly one byte less than this new complete chunk peak.
        amount = execution._bounds.max_spill_bytes - run.journal.storage_admission_usage() - cp.max_chunk_spill_bytes + 1
        assert amount > 0
        run.allocate_artifact(path, size=amount, atomic=False)
        before = run.journal.storage_usage()
        try:
            with pytest.raises(ExecutionBudgetExceeded, match='complete chunk peak'):
                with held_source_staging(execution, binding, scope, proposal, size=1):
                    pass
            assert amounts(execution, scope) == (before, None, [])
        finally:
            # Admission did not write any body; physical absence precedes refund.
            run.release_temporaries([path])


def test_chunk_view_sends_actual_source_proposal_and_does_not_close_parent(tmp_path, monkeypatch):
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, cp):
        class BoundWork:
            def artifact(self, command):
                return apply_artifact_command(ex._action, command, bounds=ex._bounds, binding=binding)
        physical = ex.services.store
        work_view = physical.with_journal(BoundWork())
        source_view = work_view.scoped(scope, bounds=ex._bounds, scope_proposal=proposal)
        before = ex._action.context.journal.storage_usage()
        try:
            ref = source_view.put(iter([b'actual scoped source body']), max_bytes=64, media_type='application/octet-stream')
            assert ex._action.context.journal.storage_usage() == before + ref.size_bytes
            assert amounts(ex, scope)[1][1] == cp.max_chunk_spill_bytes-ref.size_bytes
            with ex._action.context.journal._connection() as db:
                registered = db.execute('SELECT allocation_scope_id,physical_proof FROM runtime_dataflow_staging '
                    'WHERE reservation_id IN (SELECT charge_id FROM runtime_dataflow_objects WHERE digest=?)',
                    (ref.digest,)).fetchone()
            assert registered[0] == scope and registered[1] is not None
            with pytest.raises(DataflowError, match='original chunk scope'):
                source_view._journal.artifact(ArtifactCommand('a'*64, 'grow_staging', None, 'reservation', 1,
                                                             allocation_scope_id='f'*64))
        finally:
            source_view.close()
            work_view.close()
        physical._check_writer_open()
        assert b''.join(physical.read(ref, max_bytes=ref.size_bytes)) == b'actual scoped source body'
        # A driver-created wrapper is not enough to acquire a worker chunk grant.
        denied = physical.scoped(scope, bounds=ex._bounds, scope_proposal=proposal)
        try:
            with pytest.raises(DataflowError, match='original assigned work'):
                denied.put(iter([b'not authorized']), max_bytes=32, media_type='application/octet-stream')
        finally:
            denied.close()
