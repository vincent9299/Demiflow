"""Logical release consumes original material and RPC evidence, preserving the host."""
from demiflow.execution import ExecutionConfig
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from threading import Event, current_thread
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import (
    ArtifactCommand, ArtifactRef, PartitionWork, WorkerLease, WORK_COMPLETION_MEDIA,
)
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_published_gc import put
from test_work_completion_contract import completion


def _completion_ref(store, service, lease, work, epoch, *, plan_revision=0, buffers=()):
    action = service._action
    run = action.context
    owner = identity(['work-completion-owner-v1', run.ref.run_id, action.action_id,
                      lease.allocation_id, lease.boot_id, work.work_id, epoch])
    value = completion(run_id=run.ref.run_id, action_id=action.action_id, attempt=run.attempt, fence=run.fence,
        plan_revision=plan_revision, stage_id=work.stage_id, partition_id=work.partition_id,
        work_id=work.work_id, participant_id=compute_participant_id(work.stage_id, work.partition_id),
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=epoch, buffers=buffers)
    ref = put(store, encode_wire(value, type_name='WorkCompletion', bounds=store._bounds), WORK_COMPLETION_MEDIA)
    assert store.retain_closure(ref, owner=owner).present
    return ref, owner


class _Loopback:
    def __init__(self, store, service):
        self.store = store
        self.service = service

    def request(self, event, *, deadline_ms):
        return self.service.dispatch_reply(event)


@contextmanager
def _bound_worker(tmp_path, *, partitions=('partition-1',), configure=None):
    with store_fixture(tmp_path) as (run, root, port):
        service = DriverJournalService(port._action, store=root, bounds=root._bounds)
        if configure is not None:
            configure(service)
        allocation, boot, stage = ('allocation-1', 'boot-1', 'stage-1')
        partition = partitions[0]
        action = service._action.action_id
        grant = ArtifactRef('a' * 64, 1, root.store_id, 'a' * 64, 'application/octet-stream')
        lease = WorkerLease(allocation, boot, stage, partitions, 'host-1', 'endpoint', grant,
                            int(time.time() * 1000) + 100000)
        work = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(action, 0, stage, partition),
                             stage, partition, (), ())
        service.register_worker(lease, (identity('occurrence'),), work=work, assignment_epoch=3)
        from demiflow.execution.contracts.dataflow import WorkerAssignment, SealedExecution
        from test_runtime_v3_c import make
        stage_spec = make('StageSpec', stage_id=stage, occurrences=(identity('occurrence'),), partitions=partitions)
        assignment = WorkerAssignment('demiflow.dataflow_assignment.v3', run.ref.run_id, action,
            run.attempt, run.fence, identity('fixture-plan'), 0, lease,
            SealedExecution(grant, grant, (), grant, grant, (), grant), (stage_spec,), (), (), (), (), root._bounds)
        client = WorkerJournalClient(transport=_Loopback(root, service), lease=lease, bounds=root._bounds,
                                     action_id=action, assignment=assignment)
        client._grant_doc = {'run_id': run.ref.run_id, 'attempt': run.attempt, 'fence': run.fence,
                             'scope_id': 'scope-1', 'controller_epoch': run.attempt}
        view = client.bind_work(work, assignment_epoch=3)
        store = root.with_journal(view)
        try:
            yield root, service, lease, work, view, store
        finally:
            store.close()
            service.close(deadline_ms=1000)
            root.close()


def _close_business(service, lease, work, epoch):
    service.register_worker(lease, (identity('occurrence'),), work=work, assignment_epoch=epoch, business_enabled=False)


def _release(service, lease, work, ref, epoch=3):
    return service.release_work(lease, work_id=work.work_id, assignment_epoch=epoch, completion_ref=ref)


def test_release_requires_the_exact_producer_and_handoff_without_remaining_material(tmp_path):
    with _bound_worker(tmp_path) as (root, service, lease, work, _, store):
        ref, owner = _completion_ref(store, service, lease, work, 3)
        other = put(store, b'additional worker material')
        store.retain(other, owner='other-pin')
        store.retain_closure(other, owner='other-closure')
        with pytest.raises(DataflowError, match='enter material cleanup'):
            _release(service, lease, work, ref)
        with store.scratch(max_bytes=32, max_io_bytes=32) as scratch:
            scratch.append(b'held')
            _close_business(service, lease, work, 3)
            revision = service._worker_binding(lease.allocation_id)['revision']
            root.retain_closure(ref, owner='driver-handoff')
            with pytest.raises(DataflowError, match='no exact released producer'):
                _release(service, lease, work, ref)
            store.release_closure(ref, owner=owner)
            root.release_closure(ref, owner='driver-handoff')
            with pytest.raises(DataflowError, match='no live driver handoff'):
                _release(service, lease, work, ref)
            root.retain_closure(ref, owner='live-driver-handoff')
            with pytest.raises(DataflowError, match='unsettled artifact staging'):
                _release(service, lease, work, ref)
        with pytest.raises(DataflowError, match='direct artifact pin'):
            _release(service, lease, work, ref)
        store.release(other, owner='other-pin')
        with pytest.raises(DataflowError, match='still owns an artifact closure'):
            _release(service, lease, work, ref)
        store.release_closure(other, owner='other-closure')
        wrong = replace(ref, digest='b' * 64, key='b' * 64)
        for attempted_ref, epoch in ((wrong, 3), (ref, 2), (ref, 4)):
            with pytest.raises(DataflowError, match='FENCED'):
                _release(service, lease, work, attempted_ref, epoch)
        assert service._worker_binding(lease.allocation_id)['revision'] == revision
        _release(service, lease, work, ref)
        released = service._worker_binding(lease.allocation_id)
        assert released['revision'] == revision + 1
        assert released['work_id'] is None and released['assignment_epoch'] is None
        assert released['partition_id'] is None
        assert released['business_enabled'] is False
        assert released['last_released'] == {'work_id': work.work_id, 'assignment_epoch': 3, 'completion_ref': asdict(ref)}
        assert service._leases[lease.allocation_id] == lease


def test_pending_rpc_and_unread_reply_prevent_release_and_late_rpc_cannot_reopen_work(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (root, service, lease, work, client, store):
        ref, owner = _completion_ref(store, service, lease, work, 3)
        root.retain_closure(ref, owner='driver-handoff')
        _close_business(service, lease, work, 3)
        store.release_closure(ref, owner=owner)
        command = ArtifactCommand(identity(['queued-cleanup']), 'inspect', ref, 'original-pin', 0)
        event = client._event('artifact', command.operation_id,
            {name: value for name, value in asdict(command).items()
             if name not in ('kernel_scope', 'operator_candidate_id', 'operator_delivery_id')})
        original = service.dispatch
        running = Event()
        complete = Event()

        def hold(event):
            running.set()
            assert complete.wait(2)
            return original(event)

        with monkeypatch.context() as patch:
            patch.setattr(service, 'dispatch', hold)
            assert service.submit(event) and running.wait(2)
            with pytest.raises(DataflowError, match='owns an original journal RPC'):
                _release(service, lease, work, ref)
            complete.set()
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                with service._lock:
                    if service._completed:
                        break
                time.sleep(.005)
            with service._lock:
                assert service._completed and not service._inflight
            with pytest.raises(DataflowError, match='owns an original journal RPC'):
                _release(service, lease, work, ref)
        reply, = service.poll_replies(max_replies=1)
        assert reply.reply.operation_id == event.operation_id and reply.reply.status == 'ok'
        with pytest.raises(DataflowError, match='owns an original journal RPC'):
            _release(service, lease, work, ref)
        service.acknowledge_reply(reply)
        _release(service, lease, work, ref)
        _release(service, lease, work, ref)
        assert service.submit(event)
        refused, = service.poll_replies(max_replies=1)
        assert refused.reply.status == 'error' and refused.reply.error_code == 'FENCED'
        assert service._worker_binding(lease.allocation_id)['work_id'] is None
        service.acknowledge_reply(refused)

        next_work = replace(work, work_id=identity(['next authorized work']))
        with pytest.raises(DataflowError, match='advance'):
            service.register_worker(lease, (identity('occurrence'),), work=next_work, assignment_epoch=3)
        longer = replace(lease, expires_at_ms=lease.expires_at_ms + 5000)
        service.renew_worker(longer)
        service.register_worker(lease, (identity('occurrence'),), work=next_work, assignment_epoch=4)
        active = service._worker_binding(lease.allocation_id)
        assert active['work_id'] == next_work.work_id and active['assignment_epoch'] == 4
        assert active['partition_id'] == next_work.partition_id
        assert service._leases[lease.allocation_id] == longer
        _release(service, lease, work, ref)
        assert service._worker_binding(lease.allocation_id) == active
        with pytest.raises(DataflowError, match='reference changed'):
            _release(service, lease, work, replace(ref, digest='c' * 64, key='c' * 64))


def test_release_reconciles_only_closed_unpublished_scratch_without_refunding_durable_output(tmp_path):
    from demiflow.execution.storage.scratch import ScratchStream

    with _bound_worker(tmp_path) as (root, service, lease, work, _, store):
        leaf = put(store, b'output with an unchanged durable byte charge')
        ref, owner = _completion_ref(store, service, lease, work, 3)
        cursor = service._journal.dataflow_recovery_cursor(service._fence)
        stream = ScratchStream(store, max_bytes=65536, max_io_bytes=64)
        stream.write(b'cell')
        stage_id = stream._file.operation
        root.retain_closure(ref, owner='driver-handoff')
        _close_business(service, lease, work, 3)
        store.release_closure(ref, owner=owner)
        try:
            with pytest.raises(DataflowError, match='unsettled artifact staging'):
                _release(service, lease, work, ref)
            assert service._journal.dataflow_staging_owner(service._fence, stage_id)[-1] is False
        finally:
            stream.close()
        assert service._journal.dataflow_staging_owner(service._fence, stage_id)[-1] is False
        _release(service, lease, work, ref)

        with service._journal._connection() as db:
            assert db.execute('SELECT digest,bytes,charged FROM runtime_dataflow_settlements WHERE reservation_id=?',
                              (stage_id,)).fetchone() == (None, 0, 0)
            assert db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                              (leaf.store_id, leaf.digest)).fetchone() == (leaf.size_bytes,)
        assert service._journal.dataflow_recovery_cursor(service._fence) == cursor


def test_rebound_lease_resource_budget_and_batch_membership_use_only_the_authenticated_partition(tmp_path):
    from types import SimpleNamespace
    from demiflow.collect import FetchPolicy
    from demiflow.execution.journal.resource_budget import ResourceBudgetDeclaration
    from demiflow.execution.kernels.batch_membership import NativeBatchMembership
    parts = ('partition-1', 'partition-2')
    policy = FetchPolicy(max_object_bytes=1024)
    declaration = ResourceBudgetDeclaration(identity(policy.declaration()), 1024, 8192,
        policy.max_attempts, policy.redirects, policy.total_timeout_s)

    def configure(service):
        service.bind_resource_budget_declarations({identity('occurrence'): declaration}, scope_id='scope-1', plan_revision=0)
        service._batch_nodes = {identity('occurrence'): {'max_batch': 2, 'partitions': parts}}

    with _bound_worker(tmp_path, partitions=parts, configure=configure) as setup:
        root, service, lease, first, old_view, old_store = setup
        run, action = service._action.context, service._action.action_id
        from demiflow.execution.contracts.dataflow import NativeJournalCommand, resource_budget_operation_id
        from demiflow.execution.contracts.dataflow import resource_budget_scope

        def budget_command(partition, sequence, step, **fields):
            record = identity(['same-action-disjoint-partition-budget', partition])
            scope = resource_budget_scope(action, identity('occurrence'), record, declaration.declaration_digest)
            if step == 'open':
                fields = {'record_id': record, 'declaration_digest': declaration.declaration_digest}
            return NativeJournalCommand(
                resource_budget_operation_id(action, identity('occurrence'), scope, step, sequence),
                'resource_budget', action, identity('occurrence'), scope, None, None, None,
                dict(step=step, scope_id=scope, sequence=sequence, **fields))

        def membership(view, store, part):
            work_id, epoch = view._work_binding
            work = PartitionWork('demiflow.partition_work.v1', work_id, lease.stage_id,
                parts[0] if view is old_view else parts[1], (), ())
            return NativeBatchMembership(SimpleNamespace(journal=view, store=store, bounds=root._bounds,
                work=work, assignment_epoch=epoch, assignment=SimpleNamespace(action_id=action)), identity('occurrence'), part)

        assert membership(old_view, old_store, parts[0]).expected(0) is None
        with pytest.raises(DataflowError, match='original work and epoch'):
            membership(old_view, old_store, parts[1]).expected(0)
        assert old_view.native_request(budget_command(parts[0], 1, 'open')).value['admitted']
        assert old_view.native_request(budget_command(parts[0], 2, 'start', expected_attempt=1)).value['attempt'] == 1
        charge = budget_command(parts[0], 3, 'extend', attempt=1, expected_grant=0, requests=1, bytes=1024)
        assert old_view.native_request(charge).value['grant_no'] == 1

        ref, owner = _completion_ref(old_store, service, lease, first, 3)
        root.retain_closure(ref, owner='driver-handoff')
        _close_business(service, lease, first, 3)
        old_store.release_closure(ref, owner=owner)
        old_view.close_work()
        _release(service, lease, first, ref)
        second = replace(first, partition_id=parts[1],
                         work_id=compute_whole_work_id(action, 0, first.stage_id, parts[1]))
        service.register_worker(lease, (identity('occurrence'),), work=second, assignment_epoch=4)
        new_view = old_view._root.bind_work(second, assignment_epoch=4)
        with closing(root.with_journal(new_view)) as new_store:
            assert membership(new_view, new_store, parts[1]).expected(0) is None
            with pytest.raises(DataflowError, match='original work and epoch'):
                membership(new_view, new_store, parts[0]).expected(0)
            with pytest.raises(DataflowError, match='owned by another sender'):
                new_view.native_request(budget_command(parts[0], 4, 'finish', attempt=1, used_bytes=0))
            assert new_view.native_request(budget_command(parts[1], 1, 'open')).value['admitted']
            with pytest.raises(DataflowError, match='view has closed'):
                old_view.native_request(charge)
        assert run.journal.budget_consumed('requests') == 1
        assert run.journal.budget_consumed('raw_wire_bytes') == 1024


def test_submit_cannot_admit_old_rpc_concurrently_with_revoking_work(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (root, service, lease, work, client, store):
        ref, owner = _completion_ref(store, service, lease, work, 3)
        root.retain_closure(ref, owner='driver-handoff')
        _close_business(service, lease, work, 3)
        store.release_closure(ref, owner=owner)
        command = ArtifactCommand(identity(['late-racing-inspect']), 'inspect', ref, 'first-pin', 0)
        event = client._event('artifact', command.operation_id,
            {name: value for name, value in asdict(command).items()
             if name not in ('kernel_scope', 'operator_candidate_id', 'operator_delivery_id')})
        releasing, allow_release, submit_at_lock, authorized = (Event() for _ in range(4))
        original_release = service._journal.release_work_binding
        original_auth = service._authorize_worker_rpc
        lock = service._lock

        class ObserveLock:
            def __enter__(self):
                if current_thread().name.startswith('old-rpc'):
                    submit_at_lock.set()
                return lock.__enter__()

            def __exit__(self, *args):
                return lock.__exit__(*args)

        def hold_release(*args, **kwargs):
            releasing.set()
            assert allow_release.wait(3)
            return original_release(*args, **kwargs)

        def observe_auth(*args, **kwargs):
            authorized.set()
            return original_auth(*args, **kwargs)

        monkeypatch.setattr(service, '_lock', ObserveLock())
        monkeypatch.setattr(service._journal, 'release_work_binding', hold_release)
        monkeypatch.setattr(service, '_authorize_worker_rpc', observe_auth)
        with (ThreadPoolExecutor(max_workers=1, thread_name_prefix='release') as releases,
              ThreadPoolExecutor(max_workers=1, thread_name_prefix='old-rpc') as submits):
            release = releases.submit(_release, service, lease, work, ref)
            try:
                assert releasing.wait(3)
                late = submits.submit(service.submit, event)
                assert submit_at_lock.wait(3)
                assert not authorized.is_set()
            finally:
                allow_release.set()
            release.result(timeout=3)
            assert late.result(timeout=3)
        refused, = service.poll_replies(max_replies=1)
        assert refused.reply.status == 'error' and refused.reply.error_code == 'FENCED'
        assert service._worker_binding(lease.allocation_id)['work_id'] is None
        service.acknowledge_reply(refused)
        assert not service._pending_payloads


def test_actual_worker_releases_handoff_without_retiring_its_physical_instance(tmp_path, monkeypatch):
    from test_checkpoint_finite_sdk import separated as _require_separate_stages
    _require_separate_stages(monkeypatch)
    bound = {}
    done, producer_owners = [], []
    register = DriverJournalService.register_worker
    original_push = WorkerGraphRunner._push_node_steps

    def capture(service, lease, occurrences, **options):
        result = register(service, lease, occurrences, **options)
        if options.get('work') is not None and options.get('business_enabled', True):
            bound[lease.allocation_id] = (service, lease, occurrences, options['work'], options['assignment_epoch'])
        return result

    def push(runner, occurrence, input_port, record, graph_owner, *, input_position=None):
        if done or runner.e._node_specs[occurrence].kind != 'transform':
            return original_push(runner, occurrence, input_port, record, graph_owner, input_position=input_position)
        worker = runner.services.journal
        service, lease, occurrences, work, epoch = bound[worker._lease.allocation_id]
        store = runner.services.store
        ref, owner = _completion_ref(store, service, lease, work, epoch,
                                     plan_revision=runner.e.assignment.plan_revision)
        assert service._store.retain_closure(ref, owner='driver-handoff').present
        register(service, lease, occurrences, work=work, assignment_epoch=epoch, business_enabled=False)
        store.release_closure(ref, owner=owner)
        _release(service, lease, work, ref, epoch)
        assert service._leases[lease.allocation_id] == lease
        assert service._worker_binding(lease.allocation_id)['work_id'] is None
        producer_owners.append(owner)
        done.append(ref)
        raise DataflowError('CANCELLED', 'original worker release probe ended')

    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    monkeypatch.setattr(DriverJournalService, 'register_worker', capture)
    monkeypatch.setattr(WorkerGraphRunner, '_push_node_steps', push)
    with (pytest.raises(DataflowError, match='original worker release probe ended'),
          RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread', workers=1)) as run):
        data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=1024**2)
    assert len(done) == 1
    owners, cursor = run.journal.artifact_owners(done[0], limit=10)
    assert cursor is None and 'driver-handoff' in owners and producer_owners[0] not in owners
    with run.journal._connection() as db:
        assert not db.execute('SELECT 1 FROM artifact_owner WHERE digest=? AND worker_origin IS NOT NULL',
                              (done[0].digest,)).fetchone()
