"""Early release under a slow sibling; real workers, logical devices only."""
import json
import time

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.hosts.devices import device_pool
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.resources.local import LocalResourceProvider
from test_host_domain_proofs import declaration


def _wait_for_second_owner(row):
    import os
    import time
    from pathlib import Path
    if row['slow']:
        deadline = time.monotonic() + 30
        while not Path(row['marker']).exists():
            if time.monotonic() >= deadline:
                raise AssertionError('the fast sibling never returned its allocation')
            time.sleep(.02)
    return {'slow': row['slow'], 'device': os.environ['CUDA_VISIBLE_DEVICES']}


def test_slow_branch_keeps_running_while_fast_gpu_is_reallocated(tmp_path, monkeypatch):
    inventory = tmp_path / 'inventory.json'
    inventory.write_text(json.dumps({'devices': [
        {'device_id': f'GPU-test-{index}', 'type': 'gpu', 'max_residents': 1, 'memory_bytes': 4 << 30}
        for index in range(2)]}))
    marker = tmp_path / 'reallocated'

    def branch(slow):
        return data.from_items([{'slow': slow, 'marker': str(marker)}]).map(
            _wait_for_second_owner, backend_options={'ray': {'worker_resources': {'gpu': 1}}})

    retire = DataflowExecution._retire_worker
    stop = LocalResourceProvider.ensure_absent
    observed, delayed = [], []

    def defer_once(provider, identity, *args, **kwargs):
        allocation = identity['allocation_id']
        if not delayed and pool.reservation_view(allocation) is not None:
            delayed.append(allocation)
            assert pool.snapshot()['charged'] == {'accelerator_gpu': 2}
            return dict(allocation_id=allocation, cleanup='UNCONFIRMED', observed_at_ms=int(time.time() * 1000))
        return stop(provider, identity, *args, **kwargs)

    def check(owner, allocation_id, endpoint, **kwargs):
        original = pool.reservation_view(allocation_id)
        retire(owner, allocation_id, endpoint, **kwargs)
        if kwargs.get('early') and original and not observed:
            assert delayed == [allocation_id]
            assert owner._current_work_endpoints() and owner._state == 'running'
            assert allocation_id not in owner._scheduler.leases
            assert pool.reservation_view(allocation_id) is None
            assert pool.snapshot()['charged'] == {'accelerator_gpu': 1}
            other = pool.reserve('independent-request', 'f' * 64, [{'type': 'gpu', 'count': 1}], deadline_ms=30000)
            assert other['devices'] == original['devices']
            observed.append(other['devices'][0]['device_id'])
            marker.touch()

    monkeypatch.setattr(DataflowExecution, '_retire_worker', check)
    monkeypatch.setattr(LocalResourceProvider, 'ensure_absent', defer_once)
    with local_capacity_domain(str(tmp_path / 'capacity'), device_inventory=str(inventory),
                               store_capabilities=declaration(tmp_path)):
        pool = device_pool('local')
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 2048 << 20, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 4 << 20, 'max_control_bytes': 32 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 1 << 20, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 64, 'checkpoint_unconfirmed_bytes': 262144},
                execution=ExecutionConfig(workers=8, partitions=1, worker_mode='process')) as run:
            rows = branch(True).union(branch(False)).take_all(max_rows=4, max_bytes=1048576)
            assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
        assert len(rows) == 2 and len({row['device'] for row in rows}) == 2
        assert observed == [row['device'] for row in rows if not row['slow']]
        pool.release('independent-request', {'confirmed': True, 'identity': None, 'evidence_ref': 'test-ended'})
        assert pool.snapshot()['charged'] == {}


def test_release_preserves_compatible_work_and_unretired_grants():
    from types import SimpleNamespace
    from demiflow.execution.scheduler.placement import DataflowScheduler
    scheduler = DataflowScheduler.__new__(DataflowScheduler)
    released = ('completed', 1, 'ref')
    lease = SimpleNamespace(allocation_id='a', stage_id='stage', partition_ids=('p0', 'p1'))
    scheduler.leases = {'a': lease}
    scheduler._closing = scheduler._ready_cancelled = False
    scheduler._pending_apply = scheduler._pending_retirement = None
    scheduler._retirements = scheduler._work_assignments = {}
    scheduler._released_works = {'a': released}
    scheduler._released_for_phase = {'completed': 'whole'}
    scheduler._composition_by_allocation = {}
    scheduler._ready = []
    scheduler._stages = {'stage': SimpleNamespace(partitions=('p0', 'p1'))}

    def eligible(*partitions):
        return scheduler.can_retire_released_worker('a', released=released, pending_partitions=partitions)

    assert not eligible()
    scheduler._released_for_phase.clear()
    assert not eligible('p1')
    assert eligible('other')
    scheduler._ready.append(SimpleNamespace(stage_id='stage', partition_id='p1'))
    assert not eligible()
    scheduler._ready.clear()
    scheduler._composition_by_allocation['a'] = {'stage_ids': ['stage', 'shared']}
    assert not eligible()


def test_ray_early_release_defers_before_closing_peers_until_drain_and_mailbox_fit():
    from types import SimpleNamespace
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    from demiflow.execution.scheduler.control_budget import ControlBudget

    budget = ControlBudget(capacity_bytes=16 << 20, completion_bytes=2 << 20,
        ingress_bytes=7 << 20, failure_bytes=2 << 20, optional_bytes=65536)
    pull = budget.acquire(('sibling', 'mailbox'), 4096 + 3 * MAX_DOCUMENT_BYTES, lane='ingress')
    assignment = SimpleNamespace(capture_cohort=(), restore_index=None, stages=[SimpleNamespace(occurrences=())])
    endpoint = SimpleNamespace(logical_worker_identity=('a', None),
        execution_view=lambda: SimpleNamespace(assignment=assignment))
    owner = DataflowExecution.__new__(DataflowExecution)
    owner._policy = SimpleNamespace(provider='ray_core')
    owner._control_residency = SimpleNamespace(budget=budget)
    owner._last_released_work = {'a': ('done', 1, 'ref')}
    owner._operator_checkpoint = object()
    owner._operator_completed_work = {'done'}
    owner._state, owner._stopping, owner._cancelled = 'running', False, False
    owner._durable_residency = owner._fit = owner._publication_future = None
    owner._phases, owner._chunk_domains, owner._polled_events = (1,), (), ()
    owner._worker_renewals, owner._whole_pending = {}, {}
    owner._current_work_endpoints = lambda: ('sibling',)
    owner._scheduler = SimpleNamespace(can_retire_released_worker=lambda *a, **k: True)
    owner._exchange = SimpleNamespace(worker_deliveries_drained=lambda ep: True)
    owner._endpoints, owner._graph = {'a': endpoint}, SimpleNamespace(nodes=())
    calls = []
    owner._retire_worker_readers = lambda ids: calls.append(('readers', ids)) is None
    owner._retire_worker = lambda key, ep, early: calls.append(('drain', key, early))
    owner._retire_released_worker()
    assert not calls and not pull.released and 'a' in owner._last_released_work
    pull.release()
    owner._retire_released_worker()
    assert calls == [('readers', {'a'}), ('drain', 'a', True)]
    assert not owner._last_released_work


def test_delivery_drain_is_specific_to_both_ends_of_the_worker():
    from types import SimpleNamespace
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    exchange = DeliveryExchange.__new__(DeliveryExchange)
    a, b, other = object(), object(), object()
    exchange._inflight = {'body': SimpleNamespace(producer=a, receiver=b)}
    exchange._parked = {}
    assert not exchange.worker_deliveries_drained(a)
    assert not exchange.worker_deliveries_drained(b)
    assert exchange.worker_deliveries_drained(other)
    exchange._parked['waiting'] = {}
    assert not exchange.worker_deliveries_drained(other)
