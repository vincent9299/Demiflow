"""A held whole completion is released by the original local work service."""
from demiflow.execution import ExecutionConfig

from collections import deque
from dataclasses import asdict, replace
import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactReply, CutContribution, PartitionWork, WorkerLease, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.dataflow_channels import open_channels, reserve_credit
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _channel, _physical
from test_module_11_delivery_identity import Endpoint
from test_work_completion_contract import completion


class Mailbox:
    def __init__(self):
        self.events = []
        self.ready = threading.Event()
        self.closed = 0
        self.cancelled = 0

    def send(self, event):
        self.events.append(event)
        self.ready.set()

    def close(self):
        self.closed += 1

    def cancel_pending(self):
        self.cancelled += 1

    def try_send(self, event):
        self.send(event)
        return True

    def take_final_observations(self, *, max_bytes, max_events):
        assert max_bytes > 0 and max_events > 0
        return dict(final_transport_acks=(), final_progress=())

    def take_transport_acks(self, *, max_bytes):
        assert max_bytes > 0
        return ()  # This immediate mailbox has no unsent transport ACKs.


def _worker(run, store, port, *, partition=None):
    completion_value = replace(completion(run_id=run.ref.run_id), boot_id='boot-' + run.ref.run_id)
    if partition is not None:
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        completion_value = replace(completion_value, partition_id=partition,
            participant_id=compute_participant_id(completion_value.stage_id, partition),
            work_id=compute_whole_work_id(completion_value.action_id, completion_value.plan_revision,
                completion_value.stage_id, partition))
    wire = encode_wire(completion_value, type_name='WorkCompletion', bounds=store._bounds)
    ref = store.put(iter((wire,)), max_bytes=len(wire), media_type=WORK_COMPLETION_MEDIA)
    work = PartitionWork('demiflow.partition_work.v1', completion_value.work_id,
                         completion_value.stage_id, completion_value.partition_id, (), ())
    lease = WorkerLease(completion_value.allocation_id, completion_value.boot_id, work.stage_id,
                        (work.partition_id,), 'local', 'endpoint', ref, 2**63 - 1)
    mailbox = Mailbox()
    from test_runtime_v3_c import make
    from demiflow.resources.contracts import ResourceProfile
    assignment = make('WorkerAssignment', **{key: getattr(completion_value, key)
        for key in ('plan_id', 'plan_revision', 'run_id', 'action_id', 'attempt', 'fence')},
        lease=lease, bounds=store._bounds,
        stages=(make('StageSpec', stage_id=work.stage_id, partitions=(work.partition_id,),
            occurrences=(), output_distributions={},
            resident_bytes=65536, work_buffer_bytes=65536, instance_resident_bytes=0,
            profile=ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 65536})),))
    physical_journal = WorkerJournalClient(transport=object(), lease=lease, bounds=store._bounds,
        action_id=completion_value.action_id, assignment=assignment)
    physical = SimpleNamespace(assignment=assignment, bounds=store._bounds, store=store, journal=physical_journal)
    executor = DataflowWorkerExecutor(services=physical, mailbox=mailbox)
    executor.assignment = assignment
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.contracts.dataflow import stage_resident_bytes
    executor._frame_workspace = FrameWorkspace(stage_resident_bytes(assignment), lambda *args: None)
    from demiflow.execution.contracts.dataflow import TransportEndpoint
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from demiflow.execution.worker.transport import WorkerTransport
    executor._peer = PeerBuffers(bounds=store._bounds, serve=False, endpoint=TransportEndpoint(
        lease.allocation_id, None, lease.boot_id, 'local', 'process', None, ('local_ref',), ('records',)))
    executor._transport = WorkerTransport(executor, executor._peer)
    view = store.with_journal(port)
    journal = physical_journal.bind_work(work, assignment_epoch=completion_value.assignment_epoch)
    executor._services = SimpleNamespace(bounds=store._bounds, store=view, journal=journal, check_stop=lambda: None,
        work=work, assignment_epoch=completion_value.assignment_epoch, assignment=assignment)
    executor._work_binding = (work, completion_value.assignment_epoch)
    owner = identity(['work-completion-owner-v1', completion_value.run_id, completion_value.action_id,
                      lease.allocation_id, lease.boot_id, work.work_id, completion_value.assignment_epoch])
    assert view.retain_closure(ref, owner=owner).present
    spec = _channel('handoff', work.partition_id, 'peer')
    executor._channels = open_channels((spec,), services=executor._services)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e, runner.bounds = executor, store._bounds
    runner._condition = threading.Condition()
    runner._step_lock = threading.Lock()
    runner._fixed_key_exclusion = runner._join_probe = None
    runner._wake_generation = 0
    runner._business_owner = None
    runner._dirty_metrics = set()
    runner._cut_controls = deque()
    runner._queue = deque()
    runner._inputs_sealed = True
    runner._credits, runner._credit_payloads = {}, {}
    runner._settled_delivery_acks = {}
    runner._work_binding = executor._work_binding
    runner._pending_completion_ref, runner._completion_owner = ref, owner
    from demiflow.execution.worker.business_thread import WorkBusinessThread
    business = WorkBusinessThread(lambda: None, failed=lambda error: pytest.fail(str(error)), wake=lambda: None)
    executor._business_owner = runner._business_owner = business
    runner._thread = business.thread
    business.start()
    assert business.done.wait(2)
    runner._active_finishes, runner._finite = {}, {}
    runner._peer = executor._peer
    runner._finite_input = runner._terminal_blocks = SimpleNamespace(close=lambda: None)
    runner._metrics_payload = lambda occurrence: {}
    executor._runner = runner
    executor._relational_regions = {}
    async def no_children(**kwargs):
        return None
    executor._process_owner = SimpleNamespace(poll_retired=lambda: (), close=no_children)
    executor._source_run = None
    executor._finite_services = executor._services
    executor._state = 'waiting_accept'
    executor._work_start_thread = threading.Thread(target=executor._serve_work)
    command = {'kind': 'work_completion_accepted', 'work_id': work.work_id,
               'assignment_epoch': completion_value.assignment_epoch, 'completion_ref': asdict(ref)}
    return executor, view, journal, mailbox, owner, ref, spec, command


@pytest.fixture(autouse=True)
def release_fixture_workers(monkeypatch):
    import sys
    original, workers = _worker, []
    def tracked(*args, **kwargs):
        result = original(*args, **kwargs)
        workers.append(result[0])
        return result
    monkeypatch.setattr(sys.modules[__name__], '_worker', tracked)
    yield
    for worker in workers:
        if worker._closed:
            continue
        starter = worker._work_start_thread
        if starter is not None and starter.ident is None:
            worker._work_start_thread = None
        worker.cancel('component fixture teardown', deadline_ms=500)
        worker.close()


def test_work_release_waits_for_actual_ack_and_preserves_the_physical_instance(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        executor, view, journal, mailbox, owner, ref, spec, command = _worker(run, store, port)
        kernel_started, continue_close = threading.Event(), threading.Event()
        closures = []
        binding = {key: command[key] for key in ('work_id', 'assignment_epoch')}

        def close_kernel(*, cancel, deadline):
            assert not cancel and deadline > 0
            kernel_started.set()
            assert continue_close.wait(4)
            closures.append('kernel')

        executor._kernels[('occ', spec.producer_partitions[0])] = SimpleNamespace(close=close_kernel)
        executor._readers['split'] = SimpleNamespace(close=lambda: closures.append('reader'))
        executor._source_openings['split'] = SimpleNamespace(
            close=executor._readers['split'].close, cleanup_complete=True)
        executor._snapshot_contributions['original-cut'] = object()
        delivery = identity('original unacknowledged delivery')
        lease = reserve_credit(spec.channel_id, 'peer', rows=1, size_bytes=16,
                               operation_id=delivery, state=executor._channels)
        executor._runner._credits[delivery] = (lease, None)
        executor._runner._credit_payloads[delivery] = {'ref': asdict(ref)}
        executor._work_start_thread.start()
        try:
            with pytest.raises(DataflowError, match='no current original binding'):
                executor.receive({**command, 'assignment_epoch': command['assignment_epoch'] + 1})
            with pytest.raises(DataflowError, match='changed the original reference'):
                executor.receive({**command, 'completion_ref': {**command['completion_ref'], 'size_bytes': 8}})
            executor.receive(command)
            assert not kernel_started.wait(.05)
            assert not mailbox.events
            executor.receive({'kind': 'ack', 'delivery_id': delivery, **binding})
            assert kernel_started.wait(2)
            executor.receive(command)
            executor.receive({'kind': 'receipt', 'cut_id': 'original-cut', 'commit_id': 'commit', **binding})
            assert not mailbox.events
        finally:
            continue_close.set()
        assert mailbox.ready.wait(5) and executor._work_start_thread.is_alive()
        assert closures == ['kernel', 'reader'] and not executor._cancel_event.is_set()
        assert executor._services.store is store and not store._writer_closed and view._writer_closed
        assert journal._root._active_work is None and journal._work_closed
        with run.journal._connection() as db:
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?',
                              (owner,)).fetchone() == ('released',)
        released, = mailbox.events
        assert released.kind == 'work_released' and released.payload_ref is None
        assert (released.work_id, released.assignment_epoch) == (command['work_id'], command['assignment_epoch'])
        assert dict(released.payload['completion_ref']) == asdict(ref)
        assert decode_wire(encode_wire(released, type_name='WorkerEvent', bounds=store._bounds),
                           type_name='WorkerEvent', bounds=store._bounds) == released
        executor.receive(command)
        executor.receive({'kind': 'receipt', 'cut_id': 'original-cut', 'commit_id': 'commit', **binding})
        assert mailbox.events == [released, released]
        with pytest.raises(DataflowError, match='Conflicting receipt'):
            executor.receive({'kind': 'receipt', 'cut_id': 'original-cut', 'commit_id': 'changed', **binding})
        executor.receive({'kind': 'ack', 'delivery_id': delivery, **binding})
        with pytest.raises(DataflowError, match='differs from the assigned work'):
            executor.receive({'kind': 'ack', 'delivery_id': identity('unknown'), **binding})
        executor.close()
        executor.close()
        assert mailbox.closed == 1 and closures == ['kernel', 'reader']


def test_unconfirmed_release_never_reports_work_released(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        executor, view, journal, mailbox, owner, _, _, command = _worker(run, store, port)
        monkeypatch.setattr(view, 'release_closure',
                            lambda ref, owner: ArtifactReply(identity('unproven receipt'), True, 0))
        executor._work_start_thread.start()
        executor.receive(command)
        executor._work_start_thread.join(5)
        assert not executor._work_start_thread.is_alive()
        failure, = mailbox.events
        assert failure.kind == 'failure' and failure.work_id == command['work_id']
        assert not view._writer_closed and journal._root._active_work is not None
        with run.journal._connection() as db:
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?',
                              (owner,)).fetchone() == ('complete',)
        executor.close()


def test_cancel_wakes_work_service_waiting_for_acceptance(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        executor, _, _, mailbox, _, _, _, _ = _worker(run, store, port)
        ready = threading.Event()
        wait = executor._work_condition.wait_for
        def observed(predicate, timeout=None):
            ready.set()
            return wait(predicate, timeout=timeout)
        executor._work_condition.wait_for = observed
        executor._work_start_thread.start()
        assert ready.wait(2)
        executor.cancel('test cancellation', deadline_ms=500)
        assert executor._cancel_event.is_set() and not mailbox.events
        assert executor._work_start_thread.is_alive()
        executor.close()
        assert not executor._work_start_thread.is_alive()
        assert mailbox.cancelled == 1


def test_work_restore_reads_the_exact_original_contribution_from_the_run_store(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        executor, _, _, _, _, _, _, _ = _worker(run, store, port)
        work, epoch = executor._work_binding
        import json
        frontier_bytes = json.dumps({'schema': 'demiflow.worker-frontier.v3'}).encode()
        frontier = store.put(iter((frontier_bytes,)), max_bytes=len(frontier_bytes), media_type='application/json')
        original = CutContribution(cut_id=identity('original cut'),
            participant_id=compute_participant_id(work.stage_id, work.partition_id),
            boot_id='original-boot', allocation_id='original-allocation', work_id=work.work_id,
            assignment_epoch=epoch + 5, sources=(), operator_states={identity(['worker-frontier', work.partition_id]): frontier},
            channels={}, buffers=(), effects=(), sinks={},
            final=False, schema='demiflow.dataflow_cut_contribution.v4')

        def put(value):
            raw = encode_wire(value, type_name='CutContribution', bounds=store._bounds)
            return store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-cut-contribution-v4')

        # The historical grant differs legitimately, while its work must match.
        with pytest.raises(DataflowError, match='current registered work reference'):
            executor._restore_work(put(replace(original, work_id=identity('other work'))), work=work)
        assert executor._restore_contribution is None
        from demiflow.execution.contracts.restore_index import encode_restore_index, decode_restore_index, restore_index_binding
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        from demiflow.execution.contracts.dataflow import ArtifactRef
        ref = put(original)
        image = ArtifactRef('b'*64, 10, store.store_id, 'b'*64, 'application/x-demiflow-recovery-image-v3')
        value = dict(schema='demiflow.participant_restore_index.v3', run_id=executor.assignment.run_id,
            action_id=executor.assignment.action_id, plan_id=executor.assignment.plan_id,
            plan_revision=executor.assignment.plan_revision, commit_id='c'*64, image_ref=asdict(image),
            members=[dict(participant_id=original.participant_id, work_id=work.work_id,
                stage_id=work.stage_id, partition_id=work.partition_id,
                work_digest=wire_digest(work, 'PartitionWork', store._bounds), restore_ref=asdict(ref),
                phase='resume', origin_commit_id='c'*64, origin_image_ref=asdict(image),
                prior_assignment_epoch=original.assignment_epoch)])
        raw = encode_restore_index(value, bounds=store._bounds)
        index_ref = store.put(iter((raw,)), max_bytes=len(raw),
            media_type='application/x-demiflow-participant-restore-index-v3')
        binding = restore_index_binding(value, index_ref=index_ref, bounds=store._bounds)
        executor._installed_restore_index = decode_restore_index(raw, binding=binding, bounds=store._bounds)
        executor._work_restore_ref = ref
        executor._restore_work(ref, work=work)
        assert executor._restore_contribution == original
        assert executor.assignment.lease.boot_id != original.boot_id
        executor._work_start_thread = None
        executor.close()


def _durable_delivery(store, spec, row, delivery):
    from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.transport import transfer_document
    frame = encode_frame(row, store._bounds)
    ref = store.put(iter((frame,)), max_bytes=len(frame), media_type=RECORD_FRAMES_MEDIA_TYPE)
    block = TransferBlock('demiflow.transfer_block.v1', delivery, 1, row.encoded_bytes, ref, None)
    return dict(delivery_id=delivery, producer_partition=spec.producer_partitions[0],
        target_partition=spec.consumer_partitions[0], edge_id=spec.edge_id, route_epoch=spec.route_epoch,
        first_route_sequence=row.sequence, last_route_sequence=row.sequence,
        block=transfer_document(block, bounds=store._bounds)), ref


def test_committed_park_custody_releases_local_credit_before_the_next_resident_wave(tmp_path):
    from test_runtime_v3_x import make_record

    with store_fixture(tmp_path) as (run, store, port):
        executor, _, _, mailbox, _, completion_ref, spec, accepted = _worker(run, store, port)
        runner = executor._runner
        runner._exchange, runner._parked_custody = {spec.edge_id: spec}, {}
        work, epoch = executor._work_binding
        physical = executor.assignment.lease
        row = make_record({'parked': 1})
        delivery = identity(['parked delivery'])
        payload, output = _durable_delivery(store, spec, row, delivery)
        cut_id, commit_id = identity(['original cut']), identity(['original ACK'])
        exchange = DeliveryExchange(bounds=store._bounds, physical=_physical(store, (), spec), store=store)
        producer = Endpoint(work.partition_id)
        producer.logical_worker_identity = ((physical.allocation_id, physical.boot_id), (work.work_id, epoch))
        producer.send_business = executor.receive
        lease = reserve_credit(spec.channel_id, 'peer', rows=1, size_bytes=output.size_bytes,
                               operation_id=delivery, state=executor._channels)
        runner._credits[delivery] = (lease, None)
        runner._credit_payloads[delivery] = payload
        assert exchange.route(payload, spec, producer, {}, parking=True, bounds=store._bounds) is None
        exchange.prove_parked(cut_id, work.partition_id, {'durable_deliveries': {delivery: payload}})
        completion = SimpleNamespace(work_id=work.work_id, allocation_id=physical.allocation_id,
            boot_id=physical.boot_id, assignment_epoch=epoch, partition_id=work.partition_id)
        cut = SimpleNamespace(cut_id=cut_id, work_assignments={work.work_id: (physical.allocation_id, physical.boot_id, epoch)})
        image = SimpleNamespace(cut=cut, commit_id=commit_id, material_roots=())
        executor._work_start_thread.start()
        try:
            executor.receive(accepted)
            with pytest.raises(DataflowError, match='exact material root'):
                exchange.transfer_parked_custody(image=image, deliveries=exchange.parked_snapshot(),
                    producer=producer, completion=completion, frontier={delivery: payload})
            assert executor._channels.outstanding_leases() == (lease,) and not mailbox.events
            image.material_roots = (output,)
            exchange.transfer_parked_custody(image=image, deliveries=exchange.parked_snapshot(),
                producer=producer, completion=completion, frontier={delivery: payload})
            assert mailbox.ready.wait(3)
        finally:
            if not mailbox.events:
                executor.cancel('unfinished test', deadline_ms=500)
        assert [event.kind for event in mailbox.events] == ['work_released']
        producer.logical_worker_identity = ((physical.allocation_id, physical.boot_id), None)
        original = exchange.parked_snapshot()[delivery]
        assert not original['consumed'] and original['consumer_cut'] is None
        assert exchange.snapshot_acks()[0] == 0
        messages = []
        consumer = Endpoint('peer')
        consumer.send_business = messages.append
        consumer.logical_worker_identity = (('consumer-alloc', 'consumer-boot'), (identity('consumer-work'), 2))
        assert list(exchange.redeliver_parked({'peer': consumer})) == [consumer]
        assert messages == [{**payload, 'kind': 'data',
            'work_id': identity('consumer-work'), 'assignment_epoch': 2}]
        exchange.acknowledge(delivery, consumer, work_id=identity('consumer-work'), assignment_epoch=2,
            producer_partition=work.partition_id, consumed_rows=1, admitted=True, released=True)
        consumer_cut = identity(['later consumer cut'])
        exchange.prove_parked(consumer_cut, 'peer', {'consumed_deliveries': {delivery: spec.channel_id}})
        assert exchange.parked_snapshot()[delivery]['consumer_cut'] == consumer_cut
        from test_module_11_delivery_identity import confirmed_image
        # The real producer ACK above and the later consumer cut keep their
        # exact physical/logical owners; the image is the 13 provider fixture.
        producer.logical_worker_identity = ((physical.allocation_id, physical.boot_id), (work.work_id, epoch))
        original = (exchange, spec, store, producer, consumer)
        acknowledged = confirmed_image(original, consumer_cut, output)
        produced = replace(acknowledged.contributions[0], cut_id=cut_id, completion_ref=completion_ref)
        consumed = acknowledged.contributions[1]
        acknowledged = replace(acknowledged,
            cut=replace(acknowledged.cut, participants=(consumed.participant_id,),
                work_specs={consumed.work_id: acknowledged.cut.work_specs[consumed.work_id]},
                work_assignments={consumed.work_id: acknowledged.cut.work_assignments[consumed.work_id]}),
            contributions=(produced, consumed), resume_work_ids=(consumed.work_id,),
            completed_work={produced.work_id: completion_ref},
            material_roots=(output, completion_ref))
        exchange.committed_parked(acknowledged)
        assert exchange.parked_snapshot() == {} and exchange.snapshot_acks()[0] == 1
        executor.close()


def test_closed_consumer_processes_its_real_inflight_delivery_before_the_ordered_tail(tmp_path):
    from test_runtime_v3_x import make_record

    with store_fixture(tmp_path) as (run, store, port):
        executor, _, _, mailbox, _, _, _, _ = _worker(run, store, port, partition='consumer')
        spec = _channel('early-close', 'producer', 'consumer')
        edge = SimpleNamespace(edge_id=spec.edge_id, consumer='limit', input_port='input')
        runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
        runner.partition, runner.bounds = 'consumer', store._bounds
        runner.services = SimpleNamespace(store=store, bounds=store._bounds, check_stop=lambda: None)
        runner.e = executor
        executor._graph, executor._node_specs, executor._input_specs = SimpleNamespace(edges=(edge,)), {'limit': object()}, (spec,)
        runner._work_binding = executor._work_binding
        def receive(command):
            work, epoch = runner._work_binding
            return runner.receive({**command, 'work_id': work.work_id, 'assignment_epoch': epoch})
        runner._checkpoint_exact = False
        runner._inputs_sealed = False
        runner._exchange = {spec.edge_id: spec}
        runner._closed_inputs, runner._drained_inputs, runner._finished_inputs = {spec.edge_id}, set(), set()
        runner._finished, runner._consumed_deliveries = {'limit'}, {}
        runner._condition, runner._queue, runner._wake_generation = threading.Condition(), deque(), 0
        from demiflow.execution.worker.receiver_admission import ReceiverAdmission
        runner._receiver_admission = ReceiverAdmission(runner)
        runner._queue_metadata_bytes = 0
        runner._active_delivery = runner._active_command = runner._read_batch = None
        runner._activity_generation = 0
        runner._checkpoint_wait_notification = lambda: None
        runner._frame_call = lambda fn, *args, _frame_retained=0, **kwargs: fn(*args, retained=_frame_retained, **kwargs)
        producer_feedback = []
        runner._send = lambda kind, payload: producer_feedback.append((kind, payload))
        exchange = DeliveryExchange(bounds=store._bounds, physical=_physical(store, (), spec), store=store)
        received_by_producer = []
        producer, consumer = Endpoint('producer'), Endpoint('consumer')
        producer.send_business, consumer.send_business = received_by_producer.append, receive
        producer.logical_worker_identity = (('producer-alloc', 'producer-boot'), (identity('producer-work'), 1))
        consumer.logical_worker_identity = (('consumer-alloc', 'consumer-boot'),
            (executor._work_binding[0].work_id, executor._work_binding[1]))
        by_partition = {'producer': producer, 'consumer': consumer}

        exchange.record_input_satisfied(spec.edge_id, 'consumer')
        assert list(exchange.close_satisfied_outputs(spec, by_partition)) == [(producer,
            {'kind': 'close_output', 'edge_id': spec.edge_id})]
        assert not runner._closed_inputs_drained()
        row = make_record({'n': 2}, sequence=0)
        delivery_id = identity(['already sent before close'])
        payload, _ = _durable_delivery(store, spec, row, delivery_id)
        exchange.route(payload, spec, producer, by_partition, parking=False, bounds=store._bounds)
        kind, receipt = producer_feedback.pop()
        assert kind == 'ack' and receipt['phase'] == 'queue_accepted'
        exchange.receive_admission(receipt, consumer, work_id=executor._work_binding[0].work_id,
                                   assignment_epoch=executor._work_binding[1])
        for target, command in exchange.relay_output_stopped(spec, 'producer', by_partition):
            target.send_business(command)
        assert not runner._closed_inputs_drained() and exchange.snapshot_acks()[0] == 0
        assert [command['kind'] for command in runner._queue] == ['data']
        runner._receive_delivery(runner._queue.popleft())
        ack, = mailbox.events
        assert dict(ack.payload) == dict(phase='consumer', delivery_id=delivery_id,
            producer_partition='producer', consumed_rows=1, admitted=True, released=True)
        assert (ack.work_id, ack.assignment_epoch) == (executor._work_binding[0].work_id, executor._work_binding[1])
        exchange.acknowledge(delivery_id, consumer, work_id=executor._work_binding[0].work_id, assignment_epoch=executor._work_binding[1],
            producer_partition='producer', consumed_rows=1, admitted=True, released=True)
        assert received_by_producer == [{'kind': 'ack', 'delivery_id': delivery_id,
                                         'work_id': identity('producer-work'), 'assignment_epoch': 1}]
        for target, command in exchange._flush_eoi():
            target.send_business(command)
        tail = runner._queue.popleft()
        runner._input_drained(tail['edge_id'], tail['producer_partition'])
        assert runner._closed_inputs_drained() and runner._finished_inputs == set()
        assert exchange.snapshot_acks()[0] == 1 and exchange.edge_eoi == set()
        runner._inputs_sealed = True
        receive(tail)
        assert not runner._queue and runner._finished_inputs == set()
        with pytest.raises(DataflowError, match='authenticated input drain'):
            receive({'kind': 'edge_eoi', 'edge_id': spec.edge_id, 'producer_partition': 'producer'})
        runner._finished_inputs.add((spec.edge_id, 'producer'))  # A real EOF restored from its earlier cut.
        receive({'kind': 'edge_eoi', 'edge_id': spec.edge_id, 'producer_partition': 'producer'})
        assert not runner._queue and mailbox.events == [ack]
        with pytest.raises(DataflowError, match='undeclared original producer'):
            receive({**tail, 'producer_partition': 'foreign'})
        with pytest.raises(DataflowError, match='whole sealed input'):
            receive({'kind': 'finite_input', 'edge_id': spec.edge_id})
        with pytest.raises(DataflowError, match='authenticated input drain'):
            receive({'kind': 'data', **payload})
        with pytest.raises(DataflowError, match='original target tail'):
            exchange.route({**payload, 'delivery_id': identity('late')}, spec, producer, by_partition,
                           parking=False, bounds=store._bounds)
        executor._work_start_thread = None
        executor.close()


def test_finite_delivery_replay_keeps_the_original_ack_and_refuses_a_new_seal(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('finite-tail', 'producer', 'consumer', mode='finite_sealed')
        from demiflow.execution.contracts.dataflow import FiniteScope, ProducerCompletion
        from demiflow.execution.exchange import dataflow_channels
        manifest = store.put(iter((b'{"rows":0}',)), max_bytes=10, media_type='application/json')
        proof = ProducerCompletion(partition_id='producer', generation=spec.route_epoch, status='succeeded',
            last_sequence=-1, manifest_ref=manifest)
        seal = dataflow_channels.seal_scope(spec.scope_id, (proof,), store=store)
        channels = open_channels((spec,), services=SimpleNamespace(bounds=store._bounds, check_stop=lambda: None))
        channels.set_seal(spec.channel_id, seal)  # The proof belongs to the original adopted scope.
        runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
        runner.partition = 'consumer'
        runner._condition = threading.Condition()
        runner._exchange, runner._inputs_sealed = {spec.edge_id: spec}, True
        runner._finite_delivery_acks = set()
        acks = []
        runner._send = lambda kind, payload: acks.append((kind, payload))
        edge = SimpleNamespace(edge_id=spec.edge_id, consumer='consumer-node')
        work = SimpleNamespace(work_id=identity('work'), chunk=None, input_refs=(seal,), partition_id='consumer')
        runner.e = SimpleNamespace(_input_specs=(spec,), _channels=channels,
            _graph=SimpleNamespace(edges=(edge,)), _node_specs={'consumer-node': object()})
        runner.services = SimpleNamespace(work=work, assignment=SimpleNamespace(inputs=(spec,)))
        exchange = DeliveryExchange(bounds=store._bounds, physical=_physical(store, (), spec), store=store)
        messages = []
        consumer = Endpoint('consumer')
        consumer.send_business = messages.append
        consumer.logical_worker_identity = (('alloc', 'boot'), (identity('work'), 1))
        by_partition = {'consumer': consumer}
        assert list(exchange.deliver_finite(spec, seal, by_partition)) == [consumer]
        command, = messages
        runner._work_binding = (work, 1)
        exchange.acknowledge(command['delivery_id'], consumer, work_id=identity('work'),
            assignment_epoch=1, producer_partition=None, consumed_rows=1, admitted=True, released=True)
        assert not list(exchange.deliver_finite(spec, seal, by_partition))
        exchange.acknowledge(command['delivery_id'], consumer, work_id=identity('work'),
            assignment_epoch=1, producer_partition=None, consumed_rows=1, admitted=True, released=True)
        assert exchange.snapshot_acks()[0] == 1
        runner.receive(command)
        runner.receive(command)
        assert acks == [('ack', {'delivery_id': command['delivery_id'], 'producer_partition': None})]
        with pytest.raises(DataflowError, match='original seal identity'):
            runner.receive({**command, 'delivery_id': identity('wrong scope delivery')})
        with pytest.raises(DataflowError, match='original fixed work references'):
            runner.receive({**command, 'seal_ref': {**command['seal_ref'], 'size_bytes': 9}})
        consumer.logical_worker_identity = (('alloc', 'boot'), None)
        with pytest.raises(DataflowError, match='original receiver binding'):
            list(exchange.deliver_finite(spec, seal, by_partition))
        consumer.logical_worker_identity = (('alloc', 'boot'), (identity('next-work'), 2))
        with pytest.raises(DataflowError, match='original descriptor'):
            list(exchange.deliver_finite(spec, seal, by_partition))


@pytest.fixture
def unfused_runtime(monkeypatch):
    # Both historical fixtures inspect execution_commits and original cut
    # custody. The ordinary compiler now tracks independent operator heads.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    from demiflow.execution.action_driver import services

    select_legacy_checkpoint(monkeypatch)
    resolve = services.resolve_action_runtime

    def unfused(request):
        policy, bounds = resolve(request)
        return replace(policy, fusion=False), bounds

    monkeypatch.setattr(services, 'resolve_action_runtime', unfused)


def test_local_sdk_returns_the_actual_late_peer_before_releasing_a_closed_consumer(
        tmp_path, monkeypatch, unfused_runtime):
    from demiflow import data
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.pipeline.run_context import RunContext

    publish, handle = WorkerGraphRunner._publish, DataflowExecution._handle_event
    second, closed = threading.Event(), threading.Event()
    trace, edge_ids, deliveries, consumers = [], [], [], []

    def publish_with_barrier(runner, record, **kwargs):
        edge = kwargs.get('edge')
        if edge is not None:
            consumer = next(node for node in runner.e._graph.nodes if node.occurrence_id == edge.consumer)
            if consumer.kernel.kind == 'LimitOp':
                if not edge_ids:
                    edge_ids.append(edge.edge_id)
                deliveries.append(kwargs['delivery'])
                if len(deliveries) == 2:
                    second.set()
                    # The producer still serves transport for its first issued
                    # body while the test delays its next publication.
                    import time
                    deadline = time.monotonic() + 10
                    while not closed.is_set() and time.monotonic() < deadline:
                        if not runner._advance_local_delivery():
                            closed.wait(.005)
                    assert closed.is_set(), trace
        result = publish(runner, record, **kwargs)
        if edge is not None and edge_ids and edge.edge_id == edge_ids[0] and len(deliveries) == 1:
            runner._flush_delivery_blocks(reason='pause', edge_id=edge.edge_id)
        return result

    def observe(driver, event):
        payload = thaw_json(event.payload) if event.payload is not None else {}
        own_edge = edge_ids and payload.get('edge_id') == edge_ids[0]
        if own_edge and payload.get('scope') == 'output_stopped':
            trace.append('stopped')
        if event.kind == 'ack' and len(deliveries) > 1 and payload.get('delivery_id') == deliveries[1]:
            trace.append('late_ack' if payload.get('phase') == 'consumer' else payload.get('phase'))
        if event.kind == 'work_released' and event.allocation_id in consumers:
            trace.append('consumer_released')
        result = handle(driver, event)
        if own_edge and payload.get('scope') == 'input_satisfied':
            assert second.wait(5), trace
            consumers.append(event.allocation_id)
            trace.append('consumer_closed')
            closed.set()  # Driver has sent close_output while the second delivery is in progress.
        return result

    monkeypatch.setattr(WorkerGraphRunner, '_publish', publish_with_barrier)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    with RunContext.start(tmp_path / 'run', limits={'timeout_s': 30, 'checkpoint_interval_ms': 60000}, execution=ExecutionConfig(workers=4, worker_mode='thread', batch_rows=1)) as run:
        rows = data.from_items([{'n': i} for i in range(8)]).limit(1).map(lambda row: row).take_all(
            max_rows=16, max_bytes=65536)
        assert rows == [{'n': 0}]
        assert trace.index('consumer_closed') < trace.index('stopped') < trace.index('late_ack')
        assert trace.index('late_ack') < trace.index('consumer_released')
        assert 'producer_released' in trace
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'


def test_one_local_worker_transfers_actual_parked_roots_and_next_wave_consumes_them(
        tmp_path, monkeypatch, unfused_runtime):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext

    transfer, acknowledge = DeliveryExchange.transfer_parked_custody, DeliveryExchange.acknowledge
    transferred, consumed, parked = {}, set(), {}
    route = DeliveryExchange.route
    def observe_route(exchange, payload, spec, producer, by_partition, **kwargs):
        result = route(exchange, payload, spec, producer, by_partition, **kwargs)
        if kwargs['parking']:
            parked[payload['delivery_id']] = payload['block']['row_count']
        return result

    def observe_custody(exchange, **kwargs):
        previous = exchange._custody_transfers.copy()
        transfer(exchange, **kwargs)
        for key in exchange._custody_transfers - previous:
            image = kwargs['image']
            assert run.journal.execution_commit(image.commit_id)['status'] == 'acked'
            assert exchange._inflight[key].receiver is None
            park = exchange.parked_snapshot()[key]
            assert not park['consumed'] and park['consumer_cut'] is None
            transferred[key] = park['payload']['block']['row_count']

    def observe_ack(exchange, key, receiver, *, work_id=None, assignment_epoch=None,
                    producer_partition=None, consumed_rows=None, admitted=None, released=None, dispatch=True):
        result = acknowledge(exchange, key, receiver, work_id=work_id, assignment_epoch=assignment_epoch,
            producer_partition=producer_partition, consumed_rows=consumed_rows, admitted=admitted, released=released, dispatch=dispatch)
        if key in parked and admitted and key not in consumed:
            consumed.add(key)
        return result

    import json
    source = tmp_path / 'whole-input.jsonl'
    source.write_text(''.join(json.dumps({'n': i}) + '\n' for i in range(3)))
    # Unknown source extent keeps this whole-work test on the ordinary path;
    # from_items now has a real passive proof and selects chunk parking.
    monkeypatch.setattr(DeliveryExchange, 'transfer_parked_custody', observe_custody)
    monkeypatch.setattr(DeliveryExchange, 'acknowledge', observe_ack)
    monkeypatch.setattr(DeliveryExchange, 'route', observe_route)
    with RunContext.start(tmp_path / 'run', limits={'timeout_s': 45, 'checkpoint_rows': 64,
            'checkpoint_unconfirmed_rows': 64, 'checkpoint_interval_ms': 60000}, execution=ExecutionConfig(workers=1, worker_mode='thread')) as run:
        rows = data.read_json(str(source)).map(lambda row: row).take_all(
            max_rows=16, max_bytes=65536)
        assert rows == [{'n': i} for i in range(3)]
        assert sum(parked.values()) == 6 and set(parked) == consumed
        assert transferred and set(transferred) <= consumed
        facts = run.journal.execution_commits('action-1')
        # Online ACKs can return earlier parked credit before whole work exits.
        assert len(facts) >= 3 and all(fact['status'] == 'acked' for fact in facts)
        from demiflow.execution.storage.state_artifacts import StateArtifacts
        assert StateArtifacts(run).read(facts[-1]['prepared']['state']['dataflow-cut-v3'])['image']['payload']['cut']['final']
