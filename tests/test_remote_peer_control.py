"""Deployment authorization and failure boundaries. Socket tests run on loopback."""
from dataclasses import replace
from types import SimpleNamespace as NS
import os
import time

import pytest

from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import (
    PeerControlHost, SINGLE_ROUTE_BINDING, decode_transport_binding, endpoint_document, same_process,
)
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.hosts import ray_connection
from demiflow.execution.hosts.configuration import _peer_hosts
from demiflow.execution.hosts.native_provider import NativeWorkerProvider
from demiflow.execution.hosts.pipeline_deployment import (
    PipelineWorkerDeployment, inherited_worker_admission, resolve_pipeline_worker, worker_admission_fd,
)
from test_d11_transports import bounds, endpoint
from test_peer_control import _next
from test_pipeline_deployment import request

NETWORK = ('domain', (('ray-a', '10.1.1.11'), ('ray-b', '10.1.1.12')))
GRANT = 'f' * 64


def test_installed_network_only_reaches_original_driver(monkeypatch):
    old = PipelineWorkerDeployment('core-v1', 'v7', 'ray_core', namespace='workers')
    assert 'peer_control_network' not in old.to_dict()
    assert PipelineWorkerDeployment.from_dict(old.to_dict()).digest == old.digest
    binding = replace(old, version='v8', peer_control_network=NETWORK)
    assert PipelineWorkerDeployment.from_dict(binding.to_dict()) == binding
    assert binding.digest != replace(binding, peer_control_network=None).digest
    raw = request(worker_host_ref=old.reference).to_dict()
    assert 'peer_control_network' not in str(raw)
    with worker_admission_fd(raw, binding) as parent:
        with inherited_worker_admission(os.dup(parent), raw):
            assert resolve_pipeline_worker(binding.reference) == binding
    hosts = [NS(host_id=k, provider='ray_core', runtime_revision='rev') for k, _ in NETWORK[1]]
    core = ray_connection.RayCoreConnection(object(), 'cluster', 'job', 'workers', binding)
    monkeypatch.setattr(ray_connection, 'observe_ray_connection', lambda **kw: core)
    observed = dict(NETWORK[1])
    assert len(_peer_hosts(core, None, hosts, observed)) == 2
    assert not _peer_hosts(replace(core, deployment=None), None, hosts, observed)
    assert not _peer_hosts(replace(core, deployment=old), None, hosts, observed)
    assert not _peer_hosts(core, None, hosts, {'ray-a': '10.1.1.11', 'ray-b': '10.1.1.99'})
    with pytest.raises(DataflowError, match='connection differs'):
        _peer_hosts(replace(core, job_id='new'), None, hosts, observed)


@pytest.mark.parametrize('host,ip', [('ray-a', '10.1.1.44'), ('ray-b', '10.1.1.11'),
    ('ray-b', '0.0.0.0'), ('ray-b', '127.0.0.1'), ('ray-b', '224.0.0.1'), ('ray-b', '::1')])
def test_invalid_installation_never_grants_a_connection(host, ip):
    with pytest.raises(ValueError):
        PipelineWorkerDeployment('host', 'v1', 'ray_core',
            peer_control_network=('domain', (NETWORK[1][0], (host, ip))))


def test_native_observation_expires_with_session():
    provider = NativeWorkerProvider.__new__(NativeWorkerProvider)
    session = NS(closed=False, observation=NS(host_id='a', boot_id='boot', runtime_revision='r'),
                 data_network=('domain', '10.1.1.11'))
    provider._sessions = {'a': session}
    assert provider.peer_control_host('a') == PeerControlHost('a', 'domain', '10.1.1.11', 'boot', 'r')
    session.closed = True
    assert provider.peer_control_host('a') is None
    provider._sessions['a'] = NS(closed=False, data_network=None)
    assert provider.peer_control_host('a') is None


def component():
    owner = DeliveryExchange.__new__(DeliveryExchange)
    owner._bounds = NS(max_open_files=64, max_pending_events=128,
                       max_control_bytes=32 << 20, max_resident_bytes=128 << 20)
    graph = NS(jobs=(), edges=[], nodes=[NS(occurrence_id=p, kind='operator',
        kernel=NS(kind='MapOp', configuration={}, inputs=[])) for p in 'abcdef'])
    physical = NS(policy=NS(provider='native_remote'), operator_checkpoint={}, chunk_policies=(), exchanges=[])
    owner._physical = physical
    owner._admission_lanes = set()
    for edge, left, right in [('x', 'a', 'bc'), ('y', 'bc', 'd'), ('z', 'e', 'f')]:
        physical.exchanges.append(NS(edge_id=edge, mode='memory_incremental', producer_partitions=tuple(left),
            consumer_partitions=tuple(right), chunk_domain_id=None, credit_rows=2))
        graph.edges.append(NS(edge_id=edge, consumer=right[0]))
        owner._admission_lanes.update(('edge', edge, p, q) for p in left for q in right)
    works = [NS(partition_id=p, chunk=None) for p in 'abcdef']
    return owner, graph, works, dict(zip('abcdef', '112211'))


def test_all_possible_routes_of_a_component_must_be_authorized():
    owner, graph, works, hosts = component()
    owner.prepare_routes(graph)
    assert not owner.wait_routes
    owner.prepare_routes(graph, remote_ready=True)
    all_pairs = owner.admitted_pairs()
    assert owner.direct_candidates(graph, works, hosts, eligible_pairs=all_pairs) == all_pairs
    keep = {('e', 'f')}
    for cross in [('a', 'c'), ('b', 'd')]:
        assert owner.direct_candidates(graph, works, hosts, eligible_pairs=all_pairs - {cross}) == keep
    assert owner.direct_candidates(graph, works, hosts, eligible_pairs=all_pairs, unavailable={'b'}) == keep
    assert owner.direct_candidates(graph, works[1:], hosts, eligible_pairs=all_pairs) == keep
    owner._bounds.max_pending_events = 1 << 18
    assert owner.direct_candidates(graph, works, hosts, eligible_pairs=all_pairs) == keep


def test_same_process_key_on_distinct_hosts_requires_complete_v4():
    first, second = endpoint('a', host='A'), endpoint('b', host='B')
    assert not same_process(first, second)
    route = dict(edge_id='a'*64, route_epoch=1, producer_partition='p', target_partition='q',
        producer_work_id='b'*64, producer_assignment_epoch=1, receiver_work_id='c'*64, receiver_assignment_epoch=1)
    message = dict(kind='bind_transport', schema='demiflow.transport_binding.v4', operation_id='d'*64,
        producer=endpoint_document(first), receiver=endpoint_document(second), shared_allowed=False,
        peer_address={'host': '10.1.1.11', 'port': 2345}, peer_grant=GRANT, routes=[route],
        control_limits=dict(control_bytes=694267, ingress_bytes=468490, raw_window_bytes=65540, carrier='socket'))
    assert decode_transport_binding(message)[1:3] == (first, second)
    for changed in (dict(shared_allowed=True), dict(peer_address=None), dict(schema=SINGLE_ROUTE_BINDING)):
        with pytest.raises(DataflowError):
            decode_transport_binding(dict(message, **changed))


def test_tcp_same_process_key_bounded_inbox_and_grant_identity(bounds):
    # Distinct logical host IDs, same OS. Exercise a real full-duplex TCP connection.
    bounds = replace(bounds, max_pending_events=4, timeout_ms=3000)
    left = PeerBuffers(bounds=bounds, endpoint=endpoint('a', host='A'))
    right = PeerBuffers(bounds=bounds, endpoint=endpoint('b', host='B'))
    try:
        left.bind_peer(right.endpoint, shared_allowed=False)
        right.bind_peer(left.endpoint, shared_allowed=False)
        address = right.prepare_peer_control()
        right.bind_control(GRANT, address, left.endpoint, sender=False, binding='original')
        left.bind_control(GRANT, address, right.endpoint, sender=True, binding='original')
        left.bind_control(GRANT, address, right.endpoint, sender=True, binding='original')
        for sender, addr, binding in [(False, address, 'original'), (True, address, 'changed'),
                                      (True, dict(address, port=address['port'] + 1), 'original')]:
            with pytest.raises(DataflowError, match='grant changed'):
                left.bind_control(GRANT, addr, right.endpoint, sender=sender, binding=binding)
        for seq in range(20):
            left.control.send(GRANT, dict(sequence=seq))
        until = time.monotonic() + 2
        while len(right.control.inbox) < 4 and time.monotonic() < until:
            time.sleep(.002)
        assert len(right.control.inbox) == 4
        right.control.send(GRANT, dict(reverse=True))
        assert _next(left) == (GRANT, dict(reverse=True))
        for seq in range(20):
            assert _next(right) == (GRANT, dict(sequence=seq))
        assert not right.control.failure
    finally:
        left.close(cancelled=True)
        right.close(cancelled=True)
    assert left._files == right._files == 0


@pytest.mark.parametrize('failure', [None, 'UNSUPPORTED_CAPABILITY', 'UNKNOWN_EFFECT', 'wrong-ip', 'expired'])
def test_prepare_is_per_component_before_first_grant(failure):
    exchange, graph, works, hosts = component()
    exchange.prepare_routes(graph, remote_ready=True)
    exchange._direct_streams = {}
    charges, listeners = [], []
    exchange._check_control_growth = charges.append
    facts = {k: PeerControlHost(k, 'network', ip, 'birth-' + k, 'rev')
             for k, ip in [('1', '10.1.1.11'), ('2', '10.1.1.12')]}

    def worker(p, host):
        observed = endpoint(p, host=host, process=p)
        view = NS(assignment=NS(lease=NS(host_id=host)))

        def prepare(*, deadline):
            assert p not in listeners
            listeners.append(p)
            if p == 'c' and failure in ('UNSUPPORTED_CAPABILITY', 'UNKNOWN_EFFECT'):
                raise DataflowError(failure, 'cannot prepare')
            ip = '10.1.1.88' if failure == 'wrong-ip' and p == 'c' else facts[host].ipv4
            return dict(host=ip, port=10000 + ord(p))

        def peer(current):
            assert current is view
            return None if failure == 'expired' and listeners and p == 'b' else facts[host]

        return NS(execution_view=lambda: view, validate_execution_view=lambda current: current is view,
                  transport_endpoint=lambda **kw: observed, peer_control_host=peer, prepare_peer_control=prepare)

    driver = NS(_exchange=exchange, _graph=graph, _services=NS(peer_control_hosts=tuple(facts.values())),
                _by_partition={p: worker(p, host) for p, host in hosts.items()})

    def prepare():
        return DataflowExecution._prepare_peer_routes(driver, works, works, time.monotonic() + 5)

    if failure in ('UNKNOWN_EFFECT', 'wrong-ip', 'expired'):
        with pytest.raises(DataflowError) as caught:
            prepare()
        assert caught.value.code == ('UNKNOWN_EFFECT' if failure == 'UNKNOWN_EFFECT' else 'FENCED')
    else:
        candidates, _ = prepare()
        assert candidates == (exchange.admitted_pairs() if failure is None else {('e', 'f')})
    assert charges == [2048 * len(exchange._admission_lanes)]
    assert exchange._direct_streams == {}


@pytest.mark.parametrize('failed', [None, 'source', 'target'])
def test_route_requires_both_installations_before_registration(failed):
    events = []
    spec = NS(edge_id='a' * 64, route_epoch=1, routing='adaptive', producer_partitions=('source',),
              consumer_partitions=('target',), transport_requirement='any', mode='memory_incremental')
    first, second = endpoint('source', host='A'), endpoint('target', host='B')
    control = (dict(host='10.1.1.12', port=1234), GRANT)

    def worker(observed):
        p = observed.allocation_id
        view = NS(binding=NS(work=(p, 1, p), work_started=True), assignment=NS(inputs=(spec,), outputs=(spec,)))

        def install(*args, **kwargs):
            assert kwargs['peer_control'] == control
            events.append(p)
            if p == failed:
                raise DataflowError('UNKNOWN_EFFECT', 'missing installation receipt')

        return NS(execution_view=lambda: view, validate_execution_view=lambda current: current is view,
                  transport_endpoint=lambda **kw: observed, bind_transport_reader=lambda *a, **kw: False,
                  bind_transport=install)

    exchange = DeliveryExchange.__new__(DeliveryExchange)
    exchange._admission_lanes = {('edge', spec.edge_id, 'source', 'target')}
    exchange._direct_streams = {}
    exchange._check_control_growth = lambda amount: None
    driver = NS(_endpoints={'source': worker(first), 'target': worker(second)}, _started_works={'source', 'target'},
                _works={p: NS(partition_id=p) for p in ('source', 'target')}, _exchange=exchange)

    def bind():
        DataflowExecution._bind_transport(driver, first, second, deadline_ms=3000, peer_control=control)

    if failed:
        with pytest.raises(DataflowError, match='missing installation receipt'):
            bind()
        assert events == (['target'] if failed == 'target' else ['target', 'source'])
        assert not exchange._direct_streams
    else:
        bind()
        assert events == ['target', 'source']
        assert exchange.live_control((spec.edge_id, 'source', 'target')) == control
        events.clear()
        with pytest.raises(DataflowError, match='cannot change'):
            DataflowExecution._bind_transport(driver, first, second, deadline_ms=3000,
                                              peer_control=(control[0], 'e' * 64))
        assert not events


def test_native_tcp_disconnect_after_adaptive_save_rebinds_without_replanning(tmp_path, monkeypatch):
    """Real native processes on one host. Force v4 only inside this transport test."""
    from demiflow import data
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.hosts import remote_session
    from demiflow.execution.hosts.native_deployment import native_worker_deployments
    from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
    from dataset_run_fixture import identity_row
    from test_runtime_v3_native_deployment import _managed_host
    from test_worker_exchange_control import observe

    deployment, carrier, children = _managed_host(tmp_path)
    monkeypatch.setattr(remote_session, '_start_transport', carrier)
    direct, traffic = observe(monkeypatch)
    prepare, pump = DeliveryExchange.prepare_routes, DataflowExecution._pump_once
    cfg = ExecutionConfig(worker_host_ref=deployment.reference, workers=8, partitions=2, worker_mode='process',
        memory_bytes=4 << 30, block_size=4, batch_rows=1, native_resources={'max_row_bytes': 8192})
    limits = dict(memory_bytes=4 << 30, max_control_bytes=192 << 20, max_row_bytes=8192,
                  max_batch_bytes=16384, checkpoint_unconfirmed_rows=2)
    stopped = []

    def pipeline():
        return data.range(24).map(identity_row, concurrency=2).select_columns(['id'])

    def disconnect(owner, **kwargs):
        value = pump(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            head = db.execute("SELECT 1 FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                "AND json_extract(head,'$.source_cursor.next_sequence')>=2 "
                "AND json_extract(head,'$.state_refs.terminal') IS NULL LIMIT 1").fetchone()
        if head and not stopped:
            edge, = [e for e in owner._physical.exchanges if e.routing == 'adaptive']
            assert any(stream[0] == edge.edge_id for stream in direct)
            stopped.append(edge.edge_id)
            for session in next(iter(owner._endpoints.values()))._provider._sessions.values():
                session.close()
            raise RuntimeError('lost original native session')
        return value

    with monkeypatch.context() as fault:
        fault.setattr(DeliveryExchange, 'prepare_routes', lambda obj, graph, **kw:
                      prepare(obj, graph, remote_ready=True))
        fault.setattr(DataflowExecution, '_pump_once', disconnect)
        with pytest.raises(RuntimeError, match='lost original native session'), native_worker_deployments([deployment]), (
                RunContext.start(deployment.shared_root / 'run', limits=limits, execution=cfg)) as run:
            ref = run.ref
            pipeline().run()
    assert stopped and run._lease is None and all(c.poll() is not None for c in children)
    assert not any(k == 'data' or phase in ('queue_accepted', 'consumer') for k, phase in traffic)

    def forbidden(*args, **kwargs):
        pytest.fail('Unexpected recompile after deployment observation changed')

    direct.clear()
    traffic.clear()
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with native_worker_deployments([deployment]), RunContext.resume(ref, execution=cfg) as run:
        result = pipeline().run()
        assert result.committed_output_rows == 24 and result.completion == 'source_exhausted'
    assert not direct and any(k == 'data' for k, _ in traffic)
    assert all(c.poll() is not None for c in children)
