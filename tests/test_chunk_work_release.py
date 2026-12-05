"""Original work service accepts custody without refunding physical chunk bodies."""
from collections import deque
from dataclasses import asdict, replace
from hashlib import sha256
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, TransportEndpoint, WorkerLease
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.chunk_control import decode_chunk_completion_acceptance
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.transport import validate_transport_business_command
from demiflow.execution.exchange.dataflow_channels import open_channels
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.runtime import WorkerJournalClient
from demiflow.execution.worker.transport import WorkerTransport
from test_chunk_contract import done, policy, work
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_bounds
from test_whole_work_release import Mailbox


def acceptance(value, ref, *, receipt=None):
    return dict(schema='demiflow.work_completion_accepted.v1', kind='work_completion_accepted',
        work_id=value.work_id, assignment_epoch=value.assignment_epoch,
        completion_ref=asdict(ref) if type(ref) is ArtifactRef else ref, transfer_operation_id=receipt)


@pytest.mark.parametrize('fault', ['digest', 'receipt', 'missing', 'unknown', 'epoch', 'version'])
def test_chunk_acceptance_has_closed_original_representation(fault):
    value = done()
    command = acceptance(value, 'd' * 64)
    assert decode_chunk_completion_acceptance(command, bounds=make_bounds()) == ('d' * 64, None)
    if fault == 'digest': command['completion_ref'] = 'D' * 64
    elif fault == 'receipt': command['transfer_operation_id'] = 'e' * 64
    elif fault == 'missing': command.pop('schema')
    elif fault == 'unknown': command['accepted'] = True
    elif fault == 'epoch': command['assignment_epoch'] = True
    else: command['schema'] = 'demiflow.work_completion_accepted.v0'
    with pytest.raises(DataflowError):
        decode_chunk_completion_acceptance(command, bounds=make_bounds())


def make_worker(run, store, port):
    value = done(run_id=run.ref.run_id)
    w = work(value.chunk)
    b = store._bounds
    ref = ArtifactRef('f' * 64, 1, 'run', 'f' * 64, 'application/octet-stream')
    lease = WorkerLease(value.allocation_id, value.boot_id, value.stage_id, (value.partition_id,),
                        'local', 'endpoint', ref, 2**62)
    assignment = NS(**{key: getattr(value, key) for key in
        ('run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'plan_revision')}, lease=lease, bounds=b)
    from demiflow.execution.contracts.dataflow import WorkerAssignment, SealedExecution
    from test_runtime_v3_c import make
    stage = make('StageSpec', stage_id=w.stage_id, partitions=(w.partition_id,))
    original_assignment = WorkerAssignment('demiflow.dataflow_assignment.v3', value.run_id,
        value.action_id, value.attempt, value.fence, value.plan_id, value.plan_revision, lease,
        SealedExecution(ref, ref, (), ref, ref, (), ref), (stage,), (), (), (), (), b)
    root_journal = WorkerJournalClient(transport=object(), lease=lease, bounds=b,
        action_id=value.action_id, assignment=original_assignment)
    services = NS(assignment=assignment, bounds=b, store=store, journal=root_journal)
    mailbox = Mailbox()
    mailbox.try_send = lambda event: (mailbox.send(event), True)[1]
    executor = DataflowWorkerExecutor(services=services, mailbox=mailbox)
    executor.assignment = original_assignment
    executor._physical = NS(chunk_policies={value.chunk.domain_id: policy()})
    journal = root_journal.bind_work(w, assignment_epoch=value.assignment_epoch)
    view = store.with_journal(port)
    executor._services = NS(bounds=b, store=view, journal=journal, check_stop=lambda: None)
    executor._work_binding = w, value.assignment_epoch
    executor._channels = open_channels((), services=executor._services)
    peer = PeerBuffers(bounds=b, serve=False, endpoint=TransportEndpoint(
        value.allocation_id, None, value.boot_id, 'local', 'process', None, ('local_ref',), ('records',)))
    executor._peer = peer
    executor._transport = WorkerTransport(executor, peer)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e, runner.bounds, runner._peer = executor, b, peer
    runner._condition = threading.Condition()
    runner._step_lock = threading.Lock()
    runner._business_owner = None
    runner._wake_generation = 0
    runner._cut_controls = runner._queue = deque()
    runner._inputs_sealed = True
    runner._credits, runner._credit_payloads = {}, {}
    runner._settled_delivery_acks = {}
    runner._work_binding = executor._work_binding
    runner._pending_completion_ref = value
    runner._pending_completion_digest = sha256(encode_wire(value, type_name='WorkCompletion', bounds=b)).hexdigest()
    runner._completion_owner = identity(['original-completion', w.work_id])
    from demiflow.execution.worker.business_thread import WorkBusinessThread
    business = WorkBusinessThread(lambda: None, failed=lambda error: pytest.fail(str(error)), wake=lambda: None)
    executor._business_owner = runner._business_owner = business
    runner._thread = business.thread
    business.start()
    assert business.done.wait(2)
    runner._active_finishes, runner._finite = {}, {}
    runner._fixed_key_exclusion = runner._join_probe = None
    runner._finite_input = runner._terminal_blocks = NS(close=lambda: None)
    runner._dirty_metrics = set()
    runner._metrics_payload = lambda occurrence: {}
    executor._runner = runner
    executor._relational_regions = {}
    # This release fixture has no child processes; process birth/retirement
    # admission is exercised by the original instance-owner tests.
    executor._process_owner = NS(poll_retired=lambda: ())
    executor._source_run = None
    executor._finite_services = executor._services
    executor._state = 'waiting_accept'
    executor._work_start_thread = threading.Thread(target=executor._serve_work)
    return executor, runner, peer, mailbox, view, journal, acceptance(value, runner._pending_completion_digest)


def test_memory_acceptance_waits_for_actual_exit_keeps_peer_and_replays_exact_digest(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        ex, runner, peer, mailbox, view, journal, command = make_worker(run, store, port)
        retained = peer.put((), format='records', row_count=0, encoded_bytes=0,
                            carriers=('local_ref',), deadline_ms=store._bounds.timeout_ms)
        delivery = identity('retained actual empty body')
        ex._transport.publish(delivery, owner=(command['work_id'], command['assignment_epoch']),
            partition=ex._work_binding[0].partition_id, key=retained['key'], lease=None, channels=None,
            notify=runner._chunk_input_admitted)
        closed, entered, resume = [], threading.Event(), threading.Event()
        def close(*, cancel, deadline):
            assert not cancel
            entered.set()
            assert resume.wait(3)
            closed.append(True)
        ex._kernels[('occ', 'partition-1')] = NS(close=close)
        ex._work_start_thread.start()
        try:
            with pytest.raises(DataflowError, match='original reference'):
                ex.receive({**command, 'completion_ref': 'b' * 64})
            ex.receive(command)
            assert entered.wait(2), [(event.kind, dict(event.payload)) for event in mailbox.events]
            ex.receive(command)
            assert not mailbox.events and not view._writer_closed
            assert retained['key'] in peer._buffers
            resume.set()
            assert mailbox.ready.wait(3)
            event, = mailbox.events
            assert event.kind == 'work_released', dict(event.payload)
            assert event.schema == 'demiflow.dataflow_event.v5'
            assert event.payload['completion_digest'] == command['completion_ref']
            assert event.payload['completion_ref'] is None
            assert closed == [True] and view._writer_closed and journal._work_closed
            assert not store._writer_closed and not ex._cancel_event.is_set()
            assert retained['key'] in peer._buffers and delivery in ex._transport._published
            ex.receive(command)
            assert mailbox.events == [event, event]
            with pytest.raises(DataflowError, match='original reference'):
                ex.receive({**command, 'completion_ref': 'b' * 64})
            # Only the original physical transport ACK chain can now release.
            for phase in ('input_admitted', 'release_body'):
                ex.receive(dict(kind='ack', phase=phase, delivery_id=delivery,
                                work_id=command['work_id'], assignment_epoch=command['assignment_epoch']))
            assert retained['key'] not in peer._buffers
        finally:
            resume.set()
            with ex._work_condition:
                ex._service_stop = True
                ex._work_condition.notify_all()
            ex._work_start_thread.join(3)
            peer.close(cancelled=True)
            view.close()


def test_durable_retirement_requires_actual_same_root_receipt_and_keeps_charges(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow import PartitionWork, WorkCompletion, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_participant_id
    from demiflow.execution.storage.staging import apply_artifact_command
    from demiflow.execution.worker.chunk_completion import release_chunk_completion
    from test_chunk_scope_accounting import original_source, amounts
    from test_chunk_scope_custody import source_ready, command, assign_object
    with original_source(tmp_path, monkeypatch) as (ex, original, scope, proposal, cp):
        chunk, source_ref, source_owner = source_ready(ex, original, scope, proposal, cp)
        command(ex, original, scope, 'retain_closure', source_ref, source_owner)
        _, source_receipt = command(ex, None, scope, 'retain_closure', source_ref, 'source-receiver')
        command(ex, original, scope, 'retire_scope', None, source_owner, transfer=source_receipt.operation_id)
        p, action = ex._physical, ex._action
        stage = next(s for s in p.stages if ex._graph.sources[0] not in s.occurrences)
        wid = compute_chunk_work_id(action.action_id, p.plan_revision, stage.stage_id, stage.partitions[0],
                                    cp.domain_id, 0, 0)
        w = PartitionWork('demiflow.partition_work.v1', wid, stage.stage_id, stage.partitions[0], (),
                          (chunk.input_ref,), chunk)
        lease = WorkerLease('compute', 'boot-compute', stage.stage_id, stage.partitions,
                            'local', 'endpoint-compute', ex._sealed.code_pin_ref, 2**62)
        service = ex.services.journal_service
        service.register_worker(lease, stage.occurrences, work=w, assignment_epoch=1)
        binding = (lease.allocation_id, lease.boot_id, wid, 1, service._worker_binding(lease.allocation_id)['revision'])
        value = WorkCompletion('demiflow.work_completion.v1', action.context.ref.run_id, action.action_id,
            action.context.attempt, action.context.fence, p.plan_id, p.plan_revision, stage.stage_id,
            stage.partitions[0], wid, compute_participant_id(stage.stage_id, stage.partitions[0], work_id=wid),
            *binding[:2], 1, (), {}, {'output': dict(kind='chunk_output', root_ref=chunk.input_ref,
            rows=chunk.row_count, encoded_bytes=chunk.encoded_bytes, domain_id=cp.domain_id,
            split_ordinal=0, chunk_ordinal=0)}, (), (), {}, 'chunk_exhausted', chunk)
        raw = encode_wire(value, type_name='WorkCompletion', bounds=ex._bounds)
        ref = ex.services.store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        assign_object(ex, binding, scope, proposal, ref)
        owner = identity(['work-completion-owner-v1', action.context.ref.run_id, action.action_id, *binding[:4]])
        command(ex, binding, scope, 'retain_closure', ref, owner)
        calls = []
        def artifact(cmd):
            calls.append(cmd.kind)
            return apply_artifact_command(action, cmd, bounds=ex._bounds, binding=binding)
        executor = NS(_physical=p, assignment=NS(run_id=action.context.ref.run_id, action_id=action.action_id),
            _services=NS(store=NS(allocation_scope_id=scope), journal=NS(artifact=artifact)))
        runner = NS(_work_binding=(w, 1), _pending_completion_ref=ref, _completion_owner=owner)
        before = amounts(ex, scope)[0]
        for invalid in ('f' * 64, source_receipt.operation_id):
            with pytest.raises(DataflowError, match='final-root takeover'):
                release_chunk_completion(executor, (w, 1), runner, ref, invalid)
        _, receipt = command(ex, None, scope, 'retain_closure', ref, 'compute-receiver')
        for _ in range(2):
            release_chunk_completion(executor, (w, 1), runner, ref, receipt.operation_id)
        assert calls == ['retire_scope'] * 4  # No second release_closure RPC.
        assert amounts(ex, scope)[0] == before
        with action.context.journal._connection() as db:
            assert db.execute('SELECT status FROM runtime_artifact_scope_producers WHERE scope_id=? AND owner=?',
                              (scope, owner)).fetchone() == ('retired',)
        assert ex.services.store.inspect(ref)
        # The original logical authority must recognize the scoped retirement,
        # without asking for a second unscoped release operation.
        service.register_worker(lease, stage.occurrences, work=w, assignment_epoch=1, business_enabled=False)
        service.release_work(lease, work_id=wid, assignment_epoch=1, completion_ref=ref)
        assert service._worker_binding(lease.allocation_id)['work_id'] is None
        assert amounts(ex, scope)[0] == before and service._leases[lease.allocation_id] == lease


def test_whole_original_command_and_closure_release_stay_unchanged(tmp_path):
    from demiflow.execution.contracts.dataflow import PartitionWork, WORK_COMPLETION_MEDIA
    from test_work_completion_contract import completion
    with store_fixture(tmp_path) as (run, store, port):
        ex, runner, peer, mailbox, old_view, old_journal, _ = make_worker(run, store, port)
        old_journal.close_work()
        old_view.close()
        value = completion(run_id=run.ref.run_id)
        w = PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id,
                          value.partition_id, (), ())
        journal = old_journal._root.bind_work(w, assignment_epoch=value.assignment_epoch)
        view = store.with_journal(port)
        ex._services = NS(bounds=store._bounds, store=view, journal=journal, check_stop=lambda: None)
        ex._work_binding = runner._work_binding = (w, value.assignment_epoch)
        raw = encode_wire(value, type_name='WorkCompletion', bounds=store._bounds)
        ref = view.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        assert view.retain_closure(ref, owner=runner._completion_owner).present
        runner._pending_completion_ref = ref
        command = dict(kind='work_completion_accepted', work_id=w.work_id,
                       assignment_epoch=value.assignment_epoch, completion_ref=asdict(ref))
        ex._work_start_thread.start()
        try:
            ex.receive(command)
            assert mailbox.ready.wait(3)
            event, = mailbox.events
            assert event.kind == 'work_released', dict(event.payload)
            assert event.schema == 'demiflow.dataflow_event.v4'
            assert dict(event.payload) == {'completion_ref': asdict(ref)}
            assert len(ex._last_released) == 2
            assert journal._work_closed and view._writer_closed and not store._writer_closed
            with run.journal._connection() as db:
                assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?',
                                  (runner._completion_owner,)).fetchone() == ('released',)
            ex.receive(command)
            assert mailbox.events == [event, event]
        finally:
            with ex._work_condition:
                ex._service_stop = True
                ex._work_condition.notify_all()
            ex._work_start_thread.join(3)
            peer.close(cancelled=True)
            view.close()
