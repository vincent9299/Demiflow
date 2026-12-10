"""B001–B020 against real sealed DTOs, journal RPC and the unified graph runner.

Only the network/provider boundary is in-process: leases are registered with the
real driver service and worker commands go through its real dispatch. No mirror
DTOs, sys.modules replacement, fake compiler/store/kernel or private second DB.
Actual host allocation/Local/Ray end-to-end coverage lives in the integration gates.
"""
from contextlib import contextmanager
from dataclasses import asdict, replace
import json
from pathlib import Path
import socket
import threading
import time
from types import SimpleNamespace
import uuid
from unittest.mock import patch
from weakref import WeakKeyDictionary

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import (
    CutRequest, RecoveryImage, WorkerLease, PartitionWork, TransportEndpoint, thaw_record_value,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import runtime_scope_id, encode_wire, compute_whole_work_id
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.runtime import make_runtime_services
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.runtime import WorkerRuntime
from test_runtime_v3_real_seams import prepared

TREE = Path(__file__).resolve().parents[1]
_MANUAL_WORKERS = WeakKeyDictionary()


def _assert_tree_binding():
    import demiflow
    assert Path(demiflow.__file__).resolve().is_relative_to(TREE)


from runtime_business_rows import increment as _increment


class DirectTransport:
    """A network boundary adapter; every authority decision stays native."""
    def __init__(self, driver):
        self.store, self.service = driver.store, driver.journal_service
        self.requests = []

    def request(self, event, *, deadline_ms):
        self.requests.append(event)
        return self.service.dispatch(event)

    def check_stop(self):
        self.service._action.context.check_stop()


@contextmanager
def worker_env(tmp_path, *, rows=None, queue_depth=None, store_capabilities=None):
    """Manual old-cut harness; independent execution has its own driver fixtures."""
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    with pytest.MonkeyPatch.context() as monkeypatch:
        select_legacy_checkpoint(monkeypatch)
        with _manual_worker_env(tmp_path, rows=rows, queue_depth=queue_depth,
                                store_capabilities=store_capabilities) as value:
            yield value


@contextmanager
def _manual_worker_env(tmp_path, *, rows=None, queue_depth=None, store_capabilities=None):
    _assert_tree_binding()
    ds = data.from_items([{'x': 1}, {'x': 2}] if rows is None else rows).map(_increment, queue_depth=queue_depth)
    workers = []
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    acknowledgements = {}
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    original_step_ready = WorkerGraphRunner._step_ready
    def scheduled_step(runner):
        # Only the test scheduler controls timing. The original work service,
        # binding, startup, business thread and every step remain production.
        if runner.e in _MANUAL_WORKERS and threading.current_thread() is runner._thread:
            runner.e._cancel_event.wait()
            return 0
        return original_step_ready(runner)
    with patch.object(WorkerGraphRunner, '_step_ready', scheduled_step), prepared(
            tmp_path, ds, store_capabilities=store_capabilities,
            limits={'max_row_bytes': 4096, 'max_batch_bytes': 4096},
            options={'fusion': False}) as (execution, driver):
        deliveries = DeliveryExchange(bounds=driver.bounds, physical=execution._physical, store=driver.store)
        def make(kind='source', *, load=True, _automatic=False):
            nodes = {n.occurrence_id: n for n in execution._graph.nodes}
            stage = next(s for s in execution._physical.stages
                         if any(nodes[o].kind == kind for o in s.occurrences))
            if not _automatic:
                pending = next((item for item in workers if item.stage == stage and item.automatic), None)
                if pending is not None:
                    pending.automatic = False
                    return pending
            from test_runtime_v3_real_seams import reader_assignment
            # This component simulates only host observation. Composition,
            # original grant and assignment still come from the real scheduler.
            assignment = reader_assignment(execution, driver, stage)
            lease = assignment.lease
            grant = json.loads(b''.join(driver.store.read(lease.grant_ref,
                max_bytes=driver.bounds.max_control_bytes)))
            driver.journal_service.register_worker(lease, stage.occurrences, business_enabled=False, program_loading=True)
            transport = DirectTransport(driver)
            try:
                host = next(host for host in execution._services.hosts if host.host_id == lease.host_id)
                services = make_runtime_services(assignment, transport=transport, cache=tmp_path / 'services-cache',
                                                 host_source_domains=host.source_domains,
                                                 host_store_domains=host.store_domains)
            finally:
                driver.journal_service.register_worker(lease, stage.occurrences, business_enabled=False)
            mailbox = ControlMailbox(bounds=services.bounds, check_stop=services.check_stop)
            worker = DataflowWorkerExecutor(services=services, mailbox=mailbox)
            item = SimpleNamespace(worker=worker, services=services, mailbox=mailbox,
                                   assignment=assignment, transport=transport, grant=grant, stage=stage,
                                   execution=execution, driver=driver, siblings=workers, make=make,
                                   automatic=_automatic, work=None, epoch=1, restore_ref=None,
                                   deliveries=deliveries, acknowledgements=acknowledgements)
            workers.append(item)
            _MANUAL_WORKERS[worker] = item
            if load:
                worker.load(assignment)
            return item
        try:
            yield SimpleNamespace(make=make, execution=execution, driver=driver, workers=workers)
        finally:
            # Stop admission everywhere before retiring downstream physical
            # readers; a producer must never invent release on consumer error.
            for item in workers:
                item.worker.cancel('test scope finished', deadline_ms=1000)
            stages = {stage.stage_id: index for index, stage in enumerate(execution._physical.stages)}
            failures = []
            for item in sorted(workers, key=lambda item: stages[item.stage.stage_id], reverse=True):
                try:
                    item.worker.close()
                except Exception as error:
                    failures.append(error)
                finally:
                    _MANUAL_WORKERS.pop(item.worker, None)
            if failures:
                raise ExceptionGroup('fixture physical cleanup failed', failures)


@contextmanager
def _program_loading(item):
    journal, lease = item.driver.journal_service, item.assignment.lease
    journal.register_worker(lease, item.stage.occurrences, business_enabled=False, program_loading=True)
    try:
        yield
    finally:
        journal.register_worker(lease, item.stage.occurrences, business_enabled=False)


def _runtime_for(item, launch, **options):
    runtime = WorkerRuntime(launch, **options)
    ensure = runtime._v3_ensure_executor
    def qualified():
        if runtime._v3_executor is None:
            # This fixture is the driver boundary: the exact original lease
            # owns the same bounded load window as DataflowExecution._activate.
            with _program_loading(item):
                executor = ensure()
            _MANUAL_WORKERS[executor] = item
            return executor
        return ensure()
    runtime._v3_ensure_executor = qualified
    return runtime


def _start(worker):
    from demiflow.execution.contracts.transport import endpoint_document
    item = _MANUAL_WORKERS[worker]
    if item.worker is not worker:
        previous = item.worker
        previous.close()
        _MANUAL_WORKERS.pop(previous, None)
        item.services, item.mailbox = worker._services, worker._mailbox
    item.worker = worker
    if worker._work_binding is not None:
        return
    execution = item.execution
    nodes = {node.occurrence_id: node for node in execution._graph.nodes}
    for stage in execution._physical.stages:
        if not any(other.stage == stage for other in item.siblings):
            item.make(nodes[stage.occurrences[0]].kind, _automatic=True)
    # Each passive peer is a real loaded Worker. No input is admitted until
    # the test explicitly issues source credit or a business command.
    for other in item.siblings:
        current = other.worker
        if current._closed:
            continue
        if current._work_binding is not None:
            continue
        assignment = other.assignment
        partition = assignment.lease.partition_ids[0]
        work = execution._initial_work(other.stage, partition)
        other.work = work
        other.driver.journal_service.register_worker(assignment.lease, other.stage.occurrences,
            work=work, assignment_epoch=other.epoch)
        current.start_work_service()
        current.receive({'kind': 'assign_work', **current._identity(),
            'work': encode_wire(work, type_name='PartitionWork', bounds=assignment.bounds).decode(),
            'assignment_epoch': other.epoch, 'restore_ref': asdict(other.restore_ref) if other.restore_ref is not None else None})
        deadline = time.monotonic() + 3
        while current._work_started_event is None and current._state != 'failed' and time.monotonic() < deadline:
            time.sleep(.001)
        assert current._work_started_event is not None, [thaw_record_value(e.payload) for e in _events(other)]
        endpoint = TransportEndpoint(assignment.lease.allocation_id, None, assignment.lease.boot_id,
            'test-host', 'test-process', assignment.run_id, ('tcp',), ('record_frames',))
        other.endpoint = endpoint
        other.delivery_endpoint = SimpleNamespace(
            logical_worker_identity=((assignment.lease.allocation_id, assignment.lease.boot_id),
                                     (work.work_id, other.epoch)),
            _transport_endpoint=endpoint, send_business=current.receive,
            binding_snapshot=lambda current=current, endpoint=endpoint: _binding_snapshot(current, endpoint))
        from demiflow.execution.hosts.endpoints import _EndpointBase
        other.delivery_endpoint.input_dispatch_ready = lambda command, endpoint=other.delivery_endpoint: (
            _EndpointBase.input_dispatch_ready(endpoint, command))
        from demiflow.execution.hosts.configuration import driver_control_raw_window
        control = execution._control_residency.budget.capacities
        policy = execution._policy
        control_limits = {'control_bytes': control['control'], 'ingress_bytes': control['ingress'],
            'raw_window_bytes': driver_control_raw_window(policy),
            'carrier': 'thread' if policy.worker_mode == 'thread' else 'socket'}
        current.receive({'kind': 'bind_transport', 'schema': 'demiflow.transport_binding.v3',
            'operation_id': identity(['test-endpoint', endpoint.identity, control_limits]),
            'control_limits': control_limits, 'producer': endpoint_document(endpoint),
            'receiver': None, 'shared_allowed': False, 'routes': []})
    for producer in (other for other in item.siblings if not other.worker._closed):
        for receiver in (other for other in item.siblings if not other.worker._closed):
            routes = []
            for spec in producer.assignment.outputs:
                if (producer.work.partition_id in spec.producer_partitions
                        and receiver.work.partition_id in spec.consumer_partitions):
                    routes.append({'edge_id': spec.edge_id, 'target_partition': receiver.work.partition_id,
                        'producer_partition': producer.work.partition_id, 'route_epoch': spec.route_epoch,
                        'producer_work_id': producer.work.work_id, 'producer_assignment_epoch': producer.epoch,
                        'receiver_work_id': receiver.work.work_id, 'receiver_assignment_epoch': receiver.epoch})
            if routes:
                body = {'schema': 'demiflow.transport_binding.v2', 'producer': endpoint_document(producer.endpoint),
                    'receiver': endpoint_document(receiver.endpoint), 'shared_allowed': False, 'routes': routes}
                command = {'kind': 'bind_transport', 'operation_id': identity(['test-route', body]), **body}
                producer.worker.receive(command)
                receiver.worker.receive(command)


def _binding_snapshot(worker, endpoint):
    from demiflow.execution.contracts.transport import EndpointBindingSnapshot
    with worker._control_lock:
        binding = worker._work_binding
        return EndpointBindingSnapshot((endpoint.allocation_id, endpoint.boot_id), endpoint,
            None if binding is None else (binding[0].work_id, binding[1], binding[0].partition_id),
            binding is not None and worker._work_started_event is not None)


def _send(worker, command):
    item = _MANUAL_WORKERS[worker]
    if command.get('kind') == 'ack' and command.get('phase') == 'consumer':
        owner = item.acknowledgements[command['delivery_id']]
        work, epoch = owner.worker._work_binding
        item.deliveries.acknowledge(command['delivery_id'], owner.delivery_endpoint,
            work_id=work.work_id, assignment_epoch=epoch,
            **{key: command[key] for key in ('producer_partition', 'consumed_rows', 'admitted', 'released')})
        worker._drain_transport()
        return
    work, epoch = worker._work_binding
    command.setdefault('work_id', work.work_id)
    command.setdefault('assignment_epoch', epoch)
    worker.receive(command)


def _start_with_source_credit(worker):
    # This harness is the driver boundary: activation alone cannot spend a
    # per-worker copy of the whole run's unconfirmed source allowance.
    _start(worker)
    _send(worker, {'kind': 'resume', 'source_credit': {
        'rows': 64, 'bytes': worker.assignment.bounds.max_batch_bytes}})


def _cut(item, *, final=False, sequence=0):
    work, epoch = item.worker._work_binding
    lease = item.assignment.lease
    return CutRequest(identity(['B-cut', sequence]), sequence, item.assignment.plan_revision,
        0, item.worker._participant_ids(), final, schema='demiflow.dataflow_cut_request.v4',
        work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, epoch)},
        work_specs={work.work_id: work}, chunk_frontiers={}, handoff_completions={})


def _events(item):
    events = item.mailbox.drain(max_events=item.services.bounds.max_pending_events)
    for event in events:
        payload = thaw_record_value(event.payload)
        if event.kind == 'data':
            spec = next(spec for spec in item.assignment.outputs if spec.edge_id == payload['edge_id'])
            receivers = {other.work.partition_id: other.delivery_endpoint for other in item.siblings
                         if other.work is not None and not other.worker._closed}
            item.deliveries.route(payload, spec, item.delivery_endpoint, receivers,
                parking=False, bounds=item.services.bounds, dispatch=False)
        elif event.kind == 'ack' and payload.get('phase') == 'consumer':
            item.acknowledgements[payload['delivery_id']] = item
    return events


def _launch(item, tmp_path, *, cache=True):
    from demiflow.execution.contracts.dataflow import thaw_json
    config = {'assignment': item.assignment, 'transport': item.transport,
              'host_id': item.assignment.lease.host_id,
              'source_domains': list(item.services.host_source_domains),
              'store_domains': list(item.services.host_store_domains),
              'store_id': item.transport.store.store_id,
              'reclamation_binding': thaw_json(item.transport.store.reclamation_binding),
              'mailbox': ControlMailbox(bounds=item.services.bounds, check_stop=item.services.check_stop),
              'entrypoint': 'dataflow_worker_v3', 'code_pin': item.assignment.sealed.code_pin_ref.digest,
              'limits': {'max_row_bytes': item.services.bounds.max_row_bytes,
                         'max_resident_bytes': item.services.bounds.max_resident_bytes},
              'bounds': asdict(item.services.bounds)}
    if cache:
        config['cache'] = str(tmp_path / 'runtime-cache')
    return {'directory': str(tmp_path), 'run_id': item.assignment.run_id,
            'scope_id': item.grant['scope_id'], 'allocation_id': item.grant['allocation_id'],
            'boot_id': item.grant['boot_id'], 'controller_epoch': item.grant['controller_epoch'],
            'capabilities': ['cpu'], 'grant': {k: item.grant[k] for k in (
                'grant_id', 'run_id', 'attempt', 'fence', 'scope_id', 'allocation_id',
                'boot_id', 'controller_epoch', 'expires_at_ms')},
            'artifact_digest_observed': item.assignment.sealed.code_pin_ref.digest, 'dataflow_v3': config}


def _activate(runtime, item):
    pin = item.assignment.sealed.code_pin_ref.digest
    runtime._execute('VerifyArtifactAndCapabilities',
        {'artifact_manifest_ref': {'manifest_id': pin, 'sha256': pin}, 'required_capabilities': ['cpu'],
         'physical_binding': item.assignment.physical_binding},
        int(time.time() * 1000))
    runtime._execute('Restore', {'state_refs': [], 'physical_binding': item.assignment.physical_binding}, int(time.time() * 1000))
    runtime._execute('Activate', {'grant_ref': item.grant['grant_id'],
        'physical_binding': item.assignment.physical_binding}, int(time.time() * 1000))


def test_b001(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        assert item.worker.assignment is None and item.worker._state == 'constructed'
        assert not item.worker._kernels and not item.worker._readers
        assert not hasattr(item.services.journal, '_connection')
        item.worker.cancel('before-load', deadline_ms=100)
        item.worker.close()
        item.worker.close()
        with pytest.raises(DataflowError, match='FENCED'):
            item.worker.step(max_records=1, deadline_ms=100)


def test_b002(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        def forbidden(*args, **kwargs):
            raise AssertionError('worker opened the driver DB')
        with monkeypatch.context() as patch:
            patch.setattr('demiflow.execution.seal.plan.RunJournal', forbidden)
            item.worker.load(item.assignment)
        assert item.worker._state == 'loaded' and not item.worker._readers
        stale = env.make(load=False)
        with pytest.raises(DataflowError, match='FENCED'):
            stale.worker.load(replace(stale.assignment, lease=replace(stale.assignment.lease, boot_id='wrong-boot')))
        wrong_plan = env.make(load=False)
        with pytest.raises(DataflowError, match='FENCED'):
            wrong_plan.worker.load(replace(wrong_plan.assignment, plan_id='f' * 64))
        changed = env.make(load=False)
        stage = changed.assignment.stages[0]
        windows = None if stage.kernel_memory_bytes else {stage.occurrences[0]: 1}
        with pytest.raises(DataflowError, match='stage differs from its sealed physical plan'):
            changed.worker.load(replace(changed.assignment,
                stages=(replace(stage, kernel_memory_bytes=windows),)))
        bad = env.make(load=False)
        pin_ref = bad.assignment.sealed.code_pin_ref
        pin = json.loads(b''.join(env.driver.store.read(pin_ref, max_bytes=env.driver.bounds.max_control_bytes)))
        pin['programs'] = {}
        raw = document(pin)
        wrong_pin = env.driver.store.put(iter([raw]), max_bytes=len(raw), media_type=pin_ref.media_type)
        assignment = replace(bad.assignment, sealed=replace(bad.assignment.sealed, code_pin_ref=wrong_pin))
        with pytest.raises(DataflowError, match='CODE_MISMATCH'):
            bad.worker.load(assignment)
        assert not bad.worker._readers and not bad.worker._kernels


def test_b003(tmp_path):
    with worker_env(tmp_path) as env:
        old = env.make()
        _start_with_source_credit(old.worker)
        cut = _cut(old)
        contribution = old.worker.snapshot(cut)
        raw = encode_wire(contribution, type_name='CutContribution', bounds=old.services.bounds)
        ref = env.driver.store.put(iter((raw,)), max_bytes=len(raw),
                                   media_type='application/x-demiflow-cut-contribution-v4')
        old.worker.close()
        resumed = env.make()
        resumed.worker.restore()
        assert resumed.worker._state == 'restored'
        resumed.restore_ref = ref
        _start_with_source_credit(resumed.worker)
        assert set(resumed.worker._restored_cursors) == {s.split_id for s in contribution.sources}
        assert resumed.worker._restored_states == dict(contribution.operator_states)
        assert resumed.worker._runner._thread.is_alive()
        resumed.worker.cancel('restored', deadline_ms=100)
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            replace(contribution, buffers=(None,))
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            replace(contribution, channels={'invalid-channel': None})


def test_b004(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make()
        with pytest.raises(DataflowError, match='FENCED'):
            item.worker.step(max_records=1, deadline_ms=100)
        _start_with_source_credit(item.worker)
        reader = next(iter(item.worker._readers.values()))
        entered, release = threading.Event(), threading.Event()
        original = reader.next_record
        def slow_read():
            entered.set()
            assert release.wait(3)
            return original()
        monkeypatch.setattr(reader, 'next_record', slow_read)
        errors = []
        def step():
            try:
                item.worker.step(max_records=1, deadline_ms=1000)
            except DataflowError as exc:
                errors.append(exc)
        thread = threading.Thread(target=step)
        thread.start()
        try:
            assert entered.wait(2)
            start = time.monotonic()
            item.worker.cancel('during-source-read', deadline_ms=100)
            assert time.monotonic() - start < .15
        finally:
            release.set()
            thread.join(3)
        assert not thread.is_alive()
        assert errors and errors[0].code == 'CANCELLED'
        before = reader.snapshot()
        assert item.worker.step(max_records=1, deadline_ms=100).end_of_input
        assert reader.snapshot() == before


def test_b005(tmp_path, monkeypatch):
    from demiflow.execution.exchange.dataflow_channels import reserve_credit
    with worker_env(tmp_path) as env:
        producer, consumer = env.make(), env.make('transform')
        _start_with_source_credit(producer.worker)
        _start_with_source_credit(consumer.worker)
        spec = producer.assignment.outputs[0]
        grant = reserve_credit(spec.channel_id, spec.consumer_partitions[0], rows=spec.credit_rows,
            size_bytes=0, operation_id=identity('B-exhaust-credit'), state=producer.worker._channels)
        errors, finished = [], threading.Event()
        def step():
            try:
                producer.worker.step(max_records=1, deadline_ms=1000)
            except BaseException as exc:
                errors.append(exc)
            finally:
                finished.set()
        thread = threading.Thread(target=step)
        thread.start()
        try:
            assert not finished.wait(.1)
            assert not [e for e in _events(producer) if e.kind == 'data']
            assert all(not k.pending_calls for k in consumer.worker._kernels.values())
        finally:
            producer.worker._channels.release(grant)
            thread.join(3)
        assert not thread.is_alive() and not errors
        event = next(e for e in _events(producer) if e.kind == 'data')
        payload = thaw_record_value(event.payload)
        import demiflow.execution.worker.dataflow_graph_runner as runner_module
        original_read = runner_module.read_peer
        decoded = []
        def read_peer(*args, **kwargs):
            decoded.append(True)
            return original_read(*args, **kwargs)
        monkeypatch.setattr(runner_module, 'read_peer', read_peer)
        with pytest.raises(DataflowError, match='FENCED'):
            consumer.worker._runner._receive_data(dict(payload, producer_partition='foreign'))
        assert not decoded
        _send(consumer.worker, dict(payload, kind='data'))
        assert consumer.worker.step(max_records=1, deadline_ms=1000).processed >= 1
        assert decoded
        ack = next(e for e in _events(consumer) if e.kind == 'ack')
        _send(producer.worker, dict(thaw_record_value(ack.payload), kind='ack'))
        assert not producer.worker._runner._credits


def test_b006(tmp_path):
    with worker_env(tmp_path, rows=[]) as env:
        item = env.make()
        _start_with_source_credit(item.worker)
        item.worker.step(max_records=1, deadline_ms=100)
        assert not [e for e in _events(item) if e.kind == 'cut']
        cut = _cut(item, final=True)  # final is a driver request, not a worker decision.
        with pytest.raises(DataflowError, match='FENCED'):
            item.worker.request_cut(replace(cut, plan_revision=cut.plan_revision + 1))
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            item.worker.request_cut(replace(cut, participants=()))
        item.worker.request_cut(cut)
        item.worker.step(max_records=1, deadline_ms=100)
        assert any(e.kind == 'cut' for e in _events(item))
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            replace(cut, cut_id='')


def test_b007(tmp_path):
    with worker_env(tmp_path, rows=[]) as env:
        item = env.make()
        _start_with_source_credit(item.worker)
        cut = _cut(item)
        contribution = item.worker.snapshot(cut)
        assert not contribution.final and contribution.participant_id in cut.participants
        assert contribution.boot_id == item.assignment.lease.boot_id
        assert contribution.buffers and contribution.operator_states
        assert contribution.sources and all(s.next_sequence == 0 for s in contribution.sources)
        for ref in contribution.buffers:
            assert env.driver.store.inspect(ref)


def test_b008(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start_with_source_credit(item.worker)
        cut = _cut(item)
        item.worker.snapshot(cut)
        item.worker.accept_receipt(identity('B-receipt'), cut_id=cut.cut_id)
        item.worker.accept_receipt(identity('B-receipt'), cut_id=cut.cut_id)
        assert cut.cut_id not in item.worker._snapshot_contributions
        following = _cut(item, sequence=1)
        item.worker.snapshot(following)
        item.worker.accept_receipt(identity('B-receipt'), cut_id=cut.cut_id)
        assert following.cut_id in item.worker._snapshot_contributions
        with pytest.raises(DataflowError, match='conflicting receipt'):
            item.worker.accept_receipt(identity('B-conflict'), cut_id=cut.cut_id)
        with pytest.raises(DataflowError, match='unknown cut'):
            item.worker.accept_receipt(identity('B-receipt'), cut_id=identity('unknown'))


def test_b009(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start_with_source_credit(item.worker)
        ref = env.driver.store.put(iter([b'unknown-effect']), max_bytes=14, media_type='application/octet-stream')
        item.worker._effect_refs.append(ref)
        before = {k: r.snapshot() for k, r in item.worker._readers.items()}
        item.worker.cancel('user', deadline_ms=100)
        assert item.worker._state == 'draining' and item.worker._cancel_event.is_set()
        assert item.worker.step(max_records=1, deadline_ms=100).end_of_input
        assert item.worker._effect_refs == [ref]
        assert {k: r.snapshot() for k, r in item.worker._readers.items()} == before


def test_b010(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        source, item = env.make(), env.make('transform')
        _start_with_source_credit(source.worker)
        _start_with_source_credit(item.worker)
        kernel = next(iter(item.worker._kernels.values()))
        # A real acquired reader is moved into this executor solely to exercise
        # close fan-out after another owned resource fails; no business execution.
        item.worker._readers.update(source.worker._readers)
        source.worker._readers.clear()
        readers = list(item.worker._readers.values())
        closed = []
        for reader in readers:
            close = reader.close
            def observed(close=close):
                closed.append(True)
                close()
            monkeypatch.setattr(reader, 'close', observed)
        original = kernel.close
        cleanup_error = RuntimeError('owned kernel close failed')
        def broken_close():
            original()
            raise cleanup_error
        monkeypatch.setattr(kernel, 'close', broken_close)
        with pytest.raises(ExceptionGroup, match='cleanup failed') as raised:
            item.worker.close()
        assert raised.value.exceptions == (cleanup_error,)
        assert len(closed) == len(readers) > 0 and not item.mailbox._closed
        assert not item.worker._readers and kernel in item.worker._kernels.values()
        # An uncertain close keeps the original control/resources alive; only
        # a real successful retry can publish physical retirement.
        monkeypatch.setattr(kernel, 'close', original)
        item.worker.close()
        assert item.mailbox._closed and not item.worker._kernels
        item.worker.close()


def test_b011(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        launch = _launch(item, tmp_path)
        runtime = _runtime_for(item, launch)
        assert runtime.state == 'REGISTERED' and not hasattr(runtime, 'authority')
        assert runtime._v3_executor is None and runtime._limits
        no_limits = dict(launch, dataflow_v3=dict(launch['dataflow_v3']))
        del no_limits['dataflow_v3']['limits']
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            _runtime_for(item, no_limits)
        no_pin = dict(launch, dataflow_v3=dict(launch['dataflow_v3']))
        del no_pin['artifact_digest_observed']
        del no_pin['dataflow_v3']['code_pin']
        with pytest.raises(DataflowError, match='CODE_MISMATCH'):
            _runtime_for(item, no_pin)
        runtime.close()


def test_b012(tmp_path, monkeypatch):
    from demiflow.execution.contracts.errors import ProtocolError
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        pin = item.assignment.sealed.code_pin_ref.digest
        try:
            with pytest.raises(DataflowError, match='CODE_MISMATCH'):
                runtime._verify({'manifest_id': pin, 'sha256': '0' * 64})
            assert runtime._v3_executor is None
            def forbidden(*args, **kwargs):
                raise AssertionError('worker constructed a driver journal')
            with monkeypatch.context() as patch:
                patch.setattr('demiflow.execution.seal.plan.RunJournal', forbidden)
                runtime._verify({'manifest_id': pin, 'sha256': pin})
            assert runtime._v3_executor._state == 'loaded' and not hasattr(runtime, 'authority')
            legacy = dict(_launch(item, tmp_path))
            del legacy['dataflow_v3']
            with pytest.raises(ProtocolError) as exc:
                _runtime_for(item, legacy)
            assert exc.value.code == 'UNSUPPORTED_CAPABILITY'
        finally:
            runtime.close()


def test_b013(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        try:
            with pytest.raises(DataflowError, match='Physical restore cannot open business recovery'):
                runtime._restore([{'sha256': 'a' * 64}])
            assert runtime._restore([]) == []
            assert runtime._v3_executor._state == 'restored' and not runtime._v3_executor._readers
        finally:
            runtime.close()


def test_b014(tmp_path):
    from demiflow.execution.contracts.errors import ProtocolError
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        try:
            with pytest.raises(ProtocolError) as error:
                runtime._activate({'grant_ref': 'wrong-grant'}, int(time.time() * 1000))
            assert error.value.code == 'GRANT_REVOKED' and runtime._v3_executor is None
            runtime.activate_assignment(item.assignment)
            executor = runtime._v3_executor
            assert runtime.state == 'ACTIVATED' and executor._state == 'restored'
            assert not hasattr(runtime, 'authority') and executor._work_start_thread.is_alive()
            assert not hasattr(executor, '_runner') and not executor._readers and not executor._kernels
        finally:
            runtime.close()


def test_b015(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        launch = _launch(item, tmp_path)
        launch['dataflow_v3']['assignment'] = {'wire': encode_wire(item.assignment,
            type_name='WorkerAssignment', bounds=item.services.bounds).decode()}
        runtime = _runtime_for(item, launch)
        try:
            pin = item.assignment.sealed.code_pin_ref.digest
            receipt = runtime._execute('VerifyArtifactAndCapabilities',
                {'artifact_manifest_ref': {'manifest_id': pin, 'sha256': pin},
                 'required_capabilities': ['cpu']}, int(time.time() * 1000))
            assert receipt['kind'] == 'Verified' and runtime.state == 'VERIFIED'
            assert runtime._v3_executor.assignment == item.assignment and not hasattr(runtime, 'authority')
        finally:
            runtime.close()


def test_b016(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        try:
            _activate(runtime, item)
            runtime._drain({'reason': 'done', 'deadline_ms': 100})
            assert not runtime._admit_open and runtime._v3_executor._state == 'draining'
            with pytest.raises(DataflowError, match='business step requires activation'):
                runtime._v3_executor.step(max_records=1, deadline_ms=100)
        finally:
            runtime.close()


def test_b017(tmp_path):
    from demiflow.execution.contracts.errors import ProtocolError
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        fresh = _runtime_for(item, _launch(item, tmp_path))
        fresh._execute('Cancel', {'reason': 'before-activation', 'deadline_ms': 100}, int(time.time() * 1000))
        assert fresh.state == 'RETIRED' and fresh._v3_executor is None and not fresh._admit_open
        with pytest.raises(ProtocolError):
            fresh._execute('Activate', {'grant_ref': item.grant['grant_id']}, int(time.time() * 1000))
        fresh.close()
        runtime = _runtime_for(item, _launch(item, tmp_path))
        try:
            _activate(runtime, item)
            runtime._cancel({'reason': 'stop', 'deadline_ms': 100})
            assert runtime._v3_executor._cancel_event.is_set()
            with pytest.raises(DataflowError, match='business step requires activation'):
                runtime._v3_executor.step(max_records=1, deadline_ms=100)
        finally:
            runtime.close()


def test_b018(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        for cache in (True, False):
            launch = _launch(item, tmp_path, cache=cache)
            if cache:
                # A by-value source may never need to create a code cache. Seed
                # this assignment's existing private cache to test real cleanup.
                configured = Path(launch['dataflow_v3']['cache'])
                prior = configured / item.assignment.lease.allocation_id
                prior.mkdir(parents=True)
                (prior / 'owned').write_text('this assignment')
                sibling = configured / 'another-allocation'
                sibling.mkdir()
                (sibling / 'protected').write_text('another owner')
            runtime = _runtime_for(item, launch)
            try:
                _activate(runtime, item)
                owned = runtime._v3_executor._owned_services_cache
                assert owned is not None and owned.exists()
                if cache:
                    assert owned == configured / item.assignment.lease.allocation_id
            finally:
                runtime.close()
            assert runtime._v3_executor is None and not owned.exists()
            if cache:
                assert (sibling / 'protected').read_text() == 'another owner'
            runtime.close()


def test_b019():
    from demiflow.execution.hosts.worker_bootstrap import _validate_v3_launch
    good = {'dataflow_v3': {'entrypoint': 'dataflow_worker_v3', 'code_pin': 'd' * 64, 'assignment': {}}}
    _validate_v3_launch(good)
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        _validate_v3_launch({'dataflow_v3': dict(good['dataflow_v3'], entrypoint='wrong')})
    with pytest.raises(DataflowError, match='CODE_MISMATCH'):
        _validate_v3_launch({'dataflow_v3': dict(good['dataflow_v3'], code_pin='short')})


def _bootstrap_launch(tmp_path):
    from demiflow.planning.dataflow_policy import execution_limits
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, execution_limits(), provider='local')
    # No assignment is decoded for Register -> Cancel before Verify/Activate.
    grant = {'grant_id': 'g', 'run_id': 'run', 'attempt': 1, 'fence': 'fence',
             'scope_id': 'action', 'allocation_id': 'alloc', 'boot_id': 'boot',
             'controller_epoch': 1, 'expires_at_ms': int(time.time() * 1000) + 60000}
    return {'directory': str(tmp_path), 'run_id': 'run', 'scope_id': 'action',
        'allocation_id': 'alloc', 'boot_id': 'boot', 'controller_epoch': 1,
        'capabilities': ['cpu'], 'grant': grant,
        'dataflow_v3': {'assignment': None, 'limits': {'max_row_bytes': 1024},
            'reclamation_binding': None, 'host_id': 'local', 'source_domains': [],
            'code_pin': 'd' * 64, 'bounds': asdict(bounds), 'store_root': str(tmp_path / 'store'), 'store_id': 'test-store'}}


def test_b020(tmp_path):
    from demiflow.execution.hosts.worker_bootstrap import _run_v3_worker
    launch = _bootstrap_launch(tmp_path)
    driver_sock, child_sock = socket.socketpair()
    driver_sock.settimeout(5)  # bootstrap failure must fail, never hang the suite
    result = {}

    def worker():
        try:
            result["runtime"] = _run_v3_worker(launch, child_sock)
        except BaseException as exc:
            result["error"] = exc

    thread = threading.Thread(target=worker)
    thread.start()
    # driver reads the Register envelope then sends Cancel
    from demiflow.execution.hosts.worker_bootstrap import recv_message, send_message
    from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
    register = recv_message(driver_sock)
    assert register["kind"] == "Register"
    cancel = {
        "protocol_version": WORKER_PROTOCOL_VERSION, "kind": "Cancel",
        "scope_id": "action", "run_id": "run", "operation_id": uuid.uuid4().hex,
        "controller_epoch": 1, "authority_ref": "g", "allocation_id": "alloc",
        "boot_id": "boot", "payload": {"operation_id": uuid.uuid4().hex, "reason": "test", "deadline_ms": 1000},
    }
    send_message(driver_sock, cancel)
    reply = recv_message(driver_sock)
    assert reply["response_to"] == cancel["operation_id"]
    thread.join(timeout=5)
    driver_sock.close()
    assert not thread.is_alive()
    assert "error" not in result, result.get("error")
    assert result["runtime"].state == "RETIRED"

def test_source_activation_does_not_pull_before_driver_credit(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        reader = next(iter(item.worker._readers.values()))
        before = reader.snapshot()
        item.worker.step(max_records=1, deadline_ms=100)
        assert reader.snapshot() == before
        assert not [event for event in _events(item) if event.kind == 'data']
        _send(item.worker, {'kind': 'resume', 'source_credit': {
            'rows': 1, 'bytes': item.assignment.bounds.max_batch_bytes}})
        item.worker.step(max_records=1, deadline_ms=100)
        assert any(event.kind == 'data' for event in _events(item))
        assert reader.snapshot().next_sequence == before.next_sequence + 1



def test_worker_binds_peer_listener_to_host_supplied_ipv4_address(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path), peer_bind_host="127.0.0.2")
        try:
            worker = runtime._v3_ensure_executor()
            assert worker._services.peer_bind_host == "127.0.0.2"
            _start(worker)
            assert worker._runner._peer._address[0] == "127.0.0.2"
            for invalid in ("0.0.0.0", "224.0.0.1", "localhost"):
                with pytest.raises(DataflowError, match="RuntimeServices.peer_bind_host"):
                    replace(worker._services, peer_bind_host=invalid)
        finally:
            runtime.close()
