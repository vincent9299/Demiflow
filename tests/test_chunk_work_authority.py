"""Same sealed chunk identity crosses original scheduler, endpoint and journal."""
from contextlib import contextmanager
from dataclasses import replace
from hashlib import sha256
from types import SimpleNamespace as NS

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import (ArtifactRef, SourceCursor, WorkChunk, PartitionWork,
    WorkCompletion, WorkerEvent, WorkerLease, ReadyWork, ChunkFrontier)
from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_participant_id, encode_wire
from demiflow.execution.contracts.chunk_work import validate_chunk_work
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.hosts.endpoints import _EndpointBase
from demiflow.execution.scheduler.placement import DataflowScheduler
from test_runtime_v3_real_seams import prepared
from test_chunk_physical_candidate import LIMITS
from test_runtime_v3_e import ResourceObservations
from test_module_07_physical_compositions import ObservedResources, actual_binding


@contextmanager
def actual_memory_plan(tmp_path, monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from demiflow.planning import dataflow_chunks
    # Select the actual chunk candidate inside the original compiler search.
    # Its completion/control and composition proofs must still be sealed by
    # the public compiler; never replace an already sealed physical plan.
    def prefer_chunk(graph, whole, candidate):
        return candidate is not whole and bool(candidate.chunk_policies)
    monkeypatch.setattr(dataflow_chunks, 'prefer_chunk_candidate', prefer_chunk)
    with prepared(tmp_path, data.range(8).select_columns(['id']), kind='take_all',
                  arguments={'max_rows': 100, 'max_bytes': 1048576}, limits={'checkpoint_rows': 2, 'max_scratch_bytes': 64 * 1024**2,
                      'max_state_bytes': 32 * 1024**2, 'max_control_bytes': 64 * 1024**2,
                      'max_row_bytes': 4096, 'max_batch_bytes': 4096, **LIMITS},
                  options={'fusion': False, 'max_active_workers': 3, 'default_partitions': 1}) as (ex, _):
        p = ex._physical
        assert p.control_layout is not None and p.physical_compositions
        cp, = p.chunk_policies.values()
        assert cp.handoff_mode == 'memory_incremental'
        stage = next(s for s in p.stages if not set(s.occurrences).intersection((*ex._graph.sources, *ex._graph.terminals)))
        from demiflow.execution.contracts.record_codec import encode_frame
        from demiflow.execution.storage.segments import SegmentForest, block_totals, RECORDS_MEDIA
        from test_runtime_v3_record_materials import record
        frame = encode_frame(record({'id': 0}, ex._bounds), ex._bounds)
        leaf = ex.services.store.put(iter((frame,)), max_bytes=len(frame), media_type=RECORDS_MEDIA)
        forest = SegmentForest(ex.services.store, ex._bounds)
        forest.append(leaf, rows=1)
        root = forest.seal()
        rows, size = block_totals(ex.services.store, root, ex._bounds)
        start = SourceCursor(cp.source_split_ids[0], {'next': 0}, 0, False, None, ())
        chunk = WorkChunk('demiflow.work_chunk.v1', cp.domain_id, 0, 0, root, start,
                          replace(start, offset={'next': 1}, next_sequence=1), rows, size, False)
        work = PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(ex._action.action_id,
            p.plan_revision, stage.stage_id, stage.partitions[0], cp.domain_id, 0, 0), stage.stage_id,
            stage.partitions[0], (), (root,), chunk)
        yield ex, cp, stage, work


@pytest.fixture(autouse=True)
def original_global_cut_protocol(monkeypatch):
    # These cases exercise the historical coordinator/chunk custody contract.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


def completed(ex, stage, work, lease, epoch=1):
    action, p = ex._action, ex._physical
    return WorkCompletion('demiflow.work_completion.v1', action.context.ref.run_id, action.action_id,
        action.context.attempt, action.context.fence, p.plan_id, p.plan_revision, stage.stage_id,
        work.partition_id, work.work_id, compute_participant_id(stage.stage_id, work.partition_id, work_id=work.work_id),
        lease.allocation_id, lease.boot_id, epoch, (), {}, {}, (), (), {}, 'chunk_exhausted', work.chunk)


def released(ex, value, digest):
    return WorkerEvent('demiflow.dataflow_event.v5', 'work_released', identity(['released', value.work_id, digest]),
        value.run_id, value.attempt, value.fence, value.allocation_id, value.boot_id, value.plan_revision,
        ex._scheduler.scope_id, value.attempt, None, {'completion_ref': None, 'completion_digest': digest},
        value.work_id, value.assignment_epoch)


def test_current_memory_journal_checks_real_binding_exit_digest_and_remaining_pins(tmp_path, monkeypatch):
    with actual_memory_plan(tmp_path, monkeypatch) as (ex, cp, stage, work):
        svc, run, store = ex.services.journal_service, ex._action.context, ex.services.store
        lease = WorkerLease('memory-worker', 'boot', stage.stage_id, stage.partitions,
                            'local', 'endpoint', ex._sealed.code_pin_ref, 2**62)
        svc.register_worker(lease, stage.occurrences, work=work, assignment_epoch=1)
        value = completed(ex, stage, work, lease)
        digest = sha256(encode_wire(value, type_name='WorkCompletion', bounds=ex._bounds)).hexdigest()
        event = released(ex, value, digest)
        def release(**kw):
            args = dict(work_id=work.work_id, assignment_epoch=1, completion_ref=digest,
                        completion=value, released_event=event)
            args.update(kw)
            return svc.release_work(lease, **args)
        with pytest.raises(DataflowError, match='enter material cleanup'):
            release()
        pin = identity('real original work pin')
        active_revision = svc._worker_binding(lease.allocation_id)['revision']
        run.journal.bind_artifact_owner(run.fence, work.chunk.input_ref, owner=pin,
            operation_id=identity('pin'), binding=(lease.allocation_id, lease.boot_id, work.work_id, 1, active_revision))
        svc.register_worker(lease, stage.occurrences, work=work, assignment_epoch=1, business_enabled=False)
        before = svc._worker_binding(lease.allocation_id)['revision']
        for invalid in (dict(completion=None), dict(released_event=None), dict(completion_ref='f'*64),
                        dict(released_event=replace(event, boot_id='different')),
                        dict(completion=replace(value, plan_id='f'*64))):
            with pytest.raises(DataflowError):
                release(**invalid)
        assert svc._worker_binding(lease.allocation_id)['revision'] == before
        binding = (lease.allocation_id, lease.boot_id, work.work_id, 1, before)
        with pytest.raises(DataflowError, match='direct artifact pin'):
            release()
        run.journal.release_artifact_owner(run.fence, work.chunk.input_ref, owner=pin,
            operation_id=identity('unpin'), binding=binding)
        charged = run.journal.storage_usage()
        release()
        release()
        actual = svc._worker_binding(lease.allocation_id)
        assert actual['revision'] == before + 1 and actual['work_id'] is None
        assert actual['last_released'] == dict(work_id=work.work_id, assignment_epoch=1, completion_ref=digest)
        assert svc._leases[lease.allocation_id] == lease and run.journal.storage_usage() == charged
        assert not store._writer_closed


def test_scheduler_and_endpoint_keep_physical_owner_after_chunk_logical_release(tmp_path, monkeypatch):
    with actual_memory_plan(tmp_path, monkeypatch) as (ex, cp, stage, work):
        p = ex._physical
        resources = ObservedResources()
        resources.state.runtime_revision = lambda: ex.services.hosts[0].runtime_revision
        scheduler = DataflowScheduler(p, resources=resources, action_id=ex._action.action_id, sealed=ex._sealed,
                                      hosts=ex.services.hosts)
        ready = ReadyWork(work=work, resident_bytes=stage.resident_bytes)
        scheduler.enqueue(ready)
        # Admission still uses the original provider observation and grant.
        lease = scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
        binding = actual_binding(scheduler, resources, lease)
        binding['action_id'] = ex._action.action_id
        scheduler.confirm_physical_binding(lease, binding, deadline_ms=1000)
        frontier = ChunkFrontier('demiflow.chunk_frontier.v1', cp.domain_id, 0, 0,
            (work.chunk.start_cursor,), (work,), {}, False, (), 0, (0, 0), {})
        epoch = scheduler.assign_work(lease, work, chunk_frontiers={cp.domain_id: frontier})
        assert scheduler.assign_work(lease, work) == epoch
        bytes_before = scheduler._resident_used
        digest = 'e' * 64
        with pytest.raises(DataflowError):
            scheduler.complete(work.work_id, assignment_epoch=epoch, completion_ref=work.chunk.input_ref)
        scheduler.complete(work.work_id, assignment_epoch=epoch, completion_ref=digest)
        scheduler.complete(work.work_id, assignment_epoch=epoch, completion_ref=digest)
        assert scheduler._resident_used == bytes_before and lease.allocation_id in scheduler.leases
        endpoint = _EndpointBase.__new__(_EndpointBase)
        endpoint._work_binding, endpoint._work_dispatch = (work.work_id, epoch), (work, epoch, None)
        endpoint._last_released_work, endpoint._work_started = None, True
        endpoint._work_inputs_hold = endpoint._work_whole_inputs = None
        endpoint._assignment = NS(action_id=ex._action.action_id, plan_revision=p.plan_revision,
            stages=(stage,), source_splits=(), chunk_policies=p.chunk_policies, bounds=ex._bounds)
        with pytest.raises(DataflowError):
            endpoint.release_work(work.work_id, assignment_epoch=epoch, completion_ref=work.chunk.input_ref)
        endpoint.release_work(work.work_id, assignment_epoch=epoch, completion_ref=digest)
        endpoint.release_work(work.work_id, assignment_epoch=epoch, completion_ref=digest)
        assert endpoint._work_binding is None and endpoint._last_released_work[-1] == digest
        assert len(resources.applied) == 1


def test_same_sealed_work_rejects_source_execution_and_changed_identity(tmp_path, monkeypatch):
    with actual_memory_plan(tmp_path, monkeypatch) as (ex, cp, stage, work):
        p = ex._physical
        args = dict(action_id=ex._action.action_id, plan_revision=p.plan_revision, stages=p.stages,
                    splits=p.splits, policies=p.chunk_policies, bounds=ex._bounds)
        assert validate_chunk_work(work, **args) is cp
        for changed in (replace(work, input_refs=()), replace(work, source_split_ids=cp.source_split_ids),
                        replace(work, work_id='f'*64)):
            with pytest.raises(DataflowError):
                validate_chunk_work(changed, **args)


def test_scheduler_uses_confirmed_head_not_minimum_ready_position(tmp_path, monkeypatch):
    with actual_memory_plan(tmp_path, monkeypatch) as (ex, cp, stage, head):
        resources = ResourceObservations()
        resources.state.runtime_revision = lambda: ex.services.hosts[0].runtime_revision
        scheduler = DataflowScheduler(ex._physical, resources=resources,
            action_id=ex._action.action_id, hosts=ex.services.hosts)
        chunk = replace(head.chunk, chunk_ordinal=1, start_cursor=head.chunk.end_cursor,
            end_cursor=replace(head.chunk.end_cursor, offset={'next': 2}, next_sequence=2))
        tail = replace(head, chunk=chunk, work_id=compute_chunk_work_id(ex._action.action_id,
            ex._physical.plan_revision, stage.stage_id, head.partition_id, cp.domain_id, 0, 1))
        scheduler.enqueue(ReadyWork(work=tail, resident_bytes=stage.resident_bytes))
        frontier = ChunkFrontier('demiflow.chunk_frontier.v1', cp.domain_id, 0, 0,
            (head.chunk.start_cursor,), (tail,), {}, False, (), 0, (0, 0), {})
        with pytest.raises(DataflowError, match='frontier'):
            scheduler.choose(now_ms=0, chunk_frontiers={})
        for _ in range(1 + stage.resident_bytes // ex._physical.policy.fairness_quantum_bytes):
            choice = scheduler.choose(now_ms=0, chunk_frontiers={cp.domain_id: frontier})
            if choice.reason != 'deficit_wait':
                break
        assert choice.work is None and choice.reason == 'resident_backpressure'
        assert scheduler._ready_index[tail.work_id].work == tail
        scheduler.enqueue(ReadyWork(work=head, resident_bytes=stage.resident_bytes))
        frontier = replace(frontier, ready_work=(tail, head))
        for _ in range(1 + stage.resident_bytes // ex._physical.policy.fairness_quantum_bytes):
            choice = scheduler.choose(now_ms=0, chunk_frontiers={cp.domain_id: frontier})
            if choice.work is not None:
                break
        assert choice.work.work == head
        assert list(scheduler._ready_index) == [tail.work_id]
