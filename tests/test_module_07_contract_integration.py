"""Real contract consumers around M07, without claiming a sealed SDK run.

Source fixtures carry explicit local facts. Physical-provider tests launch only
a sleeping test process; no business kernel, GPU job or service is started.
"""
from dataclasses import asdict, replace
from types import SimpleNamespace as NS
import sys
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_module_07_scheduler_alignment import scheduler, prepare
from test_runtime_v3_e import make_work, _ref
from test_runtime_v3_real_seams import SourceOpenings, _open_reader


@pytest.mark.parametrize('model_stop_fails', [False, True])
def test_real_driver_terminal_stop_preserves_real_scheduler_owners(model_stop_fails):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.control_errors import COOPERATIVE_TERMINAL_STOP_REASON
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    epoch = sched.assign_work(lease, work, chunk_frontiers={})
    sched.enqueue(make_work())
    before = (dict(sched.leases), dict(sched._work_assignments), sched._resident_used,
              sched._cumulative_cost, len(resources.applied))
    calls = []
    execution = object.__new__(DataflowExecution)
    execution._terminal = NS(publication_progress=lambda: None)
    execution._stopping, execution._state = False, 'running'
    execution._chunk_domains = {}  # This component has no chunk-prefix owner.
    execution._operator_checkpoint = None
    execution._limit = None
    execution._action = NS(action_id='action', context=NS(limits={'cancel_grace_s': 2}))
    execution._start_checkpoint_deadline = lambda: None
    execution._current_work_endpoints = lambda: {}
    execution._completed_allocations = lambda endpoints: set()
    execution._scheduler = sched
    def stop_models(reason):
        assert reason == COOPERATIVE_TERMINAL_STOP_REASON
        calls.append('models')
        if model_stop_fails:
            raise OSError('model cleanup outcome unknown')
    execution._services = NS(journal_service=NS(stop_model_admission=stop_models),
        execution_shares=NS(stop_action=lambda action: calls.append(('shares', action))))
    execution._fit = NS(cancel=lambda: calls.append('fit'))
    if model_stop_fails:
        with pytest.raises(OSError, match='outcome unknown'):
            execution.satisfy_terminal()
    else:
        execution.satisfy_terminal()
    assert calls == ['models', ('shares', 'action'), 'fit']
    execution.satisfy_terminal()
    assert len(calls) == 3
    assert execution._state == 'running' and execution._terminal_completion == 'terminal_satisfied'
    assert not sched._ready and not sched._ready_index
    assert before == (sched.leases, sched._work_assignments, sched._resident_used,
                      sched._cumulative_cost, len(resources.applied))
    with pytest.raises(DataflowError, match='CANCELLED'):
        sched.enqueue(make_work())
    sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    sched.retire_worker(lease, deadline_ms=1000)
    assert sched._resident_used == 0


def reader_fixture():
    from demiflow.data.sources import RangeSource
    from demiflow.execution.contracts.dataflow import (
        RuntimeServices, WorkerLease, WorkerAssignment, SealedExecution, LoadedProgram,
    )
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    policy, bounds = resolve_runtime_policy({}, {'max_row_bytes': 4096,
        'max_batch_bytes': 8192, 'memory_bytes': 8 << 20}, provider='local')
    source = RangeSource(3)
    snapshot = snapshot_source(source, action=NS(action_id='reader-action'),
        source_id=identity('reader-source'), store=None, bounds=bounds, policy=policy)
    split, = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds,
                               required_domain='m07-range-deployment')
    ref = _ref()
    lease = WorkerLease('reader-allocation', 'reader-boot', 'reader-stage', ('p0',),
                        'local', 'reader-endpoint', ref, 2**62)
    sealed = SealedExecution(ref, ref, (), ref, ref, (), ref)
    assignment = WorkerAssignment(schema='demiflow.dataflow_assignment.v3',
        run_id='reader-run', action_id='reader-action', attempt=1, fence='reader-fence',
        plan_id=identity('reader-plan'), plan_revision=1, lease=lease, sealed=sealed,
        stages=(), inputs=(), outputs=(), source_splits=(split,), restore_refs=(), bounds=bounds)
    services = RuntimeServices(store=NS(store_id='m07-reader-store'), journal=None, bounds=bounds, assignment=assignment,
        clock_ms=lambda: 0, check_stop=lambda: None, constants={},
        programs={snapshot.source_id: LoadedProgram('source', source, identity('reader-program'))},
        host_source_domains=('m07-range-deployment',), host_store_domains=('m07-reader-store',),
        request_bindings=assignment.request_bindings)
    return snapshot, split, services


def test_real_source_opening_is_registered_and_closed_by_the_original_fixture():
    snapshot, split, services = reader_fixture()
    owners = SourceOpenings()
    with owners:
        reader = _open_reader(snapshot, split, cursor=None, services=services, owners=owners)
        opening, = owners.pending
        assert opening.reader is reader and opening.chunk_reader is None
        values = [reader.next_record() for _ in range(3)]
        assert [value.record.inline['id'] for value in values] == [0, 1, 2]
        assert reader.next_record().status == 'eoi'
    assert opening.cleanup_complete and reader.cleanup_complete and not owners.pending


@pytest.mark.parametrize('domain_field', ['host_source_domains', 'host_store_domains'])
def test_real_source_domain_failure_registers_owner_before_verification(monkeypatch, domain_field):
    from demiflow.execution.sources import snapshots as sources
    snapshot, split, services = reader_fixture()
    monkeypatch.setattr(sources, 'verify_source_snapshot',
        lambda *a, **k: pytest.fail('Missing source domain reached verification IO'))
    owners = SourceOpenings()
    with pytest.raises(DataflowError, match='FENCED'):
        _open_reader(snapshot, split, cursor=None,
                     services=replace(services, **{domain_field: ()}), owners=owners)
    opening, = owners.pending
    assert opening.reader is None and opening.cleanup_complete
    owners.close()
    assert not owners.pending


def test_real_failed_source_open_keeps_same_cleanup_owner_for_retry(monkeypatch):
    from demiflow.execution.sources.source_readers import RangeReader
    snapshot, split, services = reader_fixture()
    calls = []
    class Handle:
        def close(self):
            calls.append('close')
            if len(calls) <= 2:
                raise OSError('close remains unknown')
    setup = RangeReader._setup
    def fail(reader, split):
        setup(reader, split)
        reader._rows = Handle()  # Fault at the original reader-owned handle boundary.
        raise DataflowError('SOURCE_CHANGED', 'source failed during open')
    monkeypatch.setattr(RangeReader, '_setup', fail)
    owners = SourceOpenings()
    with pytest.raises(DataflowError, match='SOURCE_CHANGED'):
        _open_reader(snapshot, split, cursor=None, services=services, owners=owners)
    opening, = owners.pending
    assert opening.reader is None and not opening.cleanup_complete
    assert calls == ['close', 'close']
    owners.close()
    assert opening.cleanup_complete and not owners.pending and calls == ['close'] * 3
    owners.close()
    assert calls == ['close'] * 3


def test_scheduler_consumes_actual_local_birth_capacity_and_k3_proof(tmp_path):
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.process_unit import ManagedProcessUnit
    from demiflow.resources.contracts import ResourceProfile, WorkerLaunchSpec, WorkerRequest, RESOURCE_PROTOCOL_VERSION
    from demiflow.execution.hosts.endpoints import DataflowLocalConnector
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    control = DataflowLocalConnector()
    # Explicit host-boundary fixture: preserves the scheduler's original boot.
    # The sleeping process never executes a business program.
    control._staged[lease.allocation_id] = dict(boot_id=lease.boot_id,
        dataflow_v3=dict(entrypoint='dataflow_worker_v3', bounds=asdict(sched._bounds)))
    control._expected_boots[lease.allocation_id] = lease.boot_id
    pool = LocalCapacityPool(tmp_path / 'capacity', capacity={'cpu_millis': 2000, 'memory_bytes': 4096})
    provider = LocalResourceProvider(pool, ManagedProcessUnit(tmp_path / 'units'), control=control)
    resources.provider = provider
    launch = WorkerLaunchSpec(artifact_refs={'plan': {'digest': '0' * 64, 'location': 'file:///tmp/test-plan'}},
        entrypoint='worker', argv=(sys.executable, '-B', '-c', 'import time; time.sleep(30)'),
        bootstrap_ref='bootstrap', access_refs={}, runtime_protocol_version=RESOURCE_PROTOCOL_VERSION)
    request = WorkerRequest('worker', lease.allocation_id,
        ResourceProfile({'cpu_millis': 1000, 'memory_bytes': 1024}), launch, 1000).to_dict()
    normalized = provider.describe_and_normalize({}, None, request)
    immutable = dict(scope_id=sched.scope_id, request=request, binding={},
        spec_hash=normalized['spec_hash'], effective=normalized['effective'])
    observed = None
    try:
        observed = provider.ensure_present(lease.allocation_id, immutable, deadline=time.monotonic() + 3)
        resources.allocations[lease.allocation_id] = observed
        assert sched._matches_running_worker(lease, observed, work_authority=False)
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            sched.assign_work(lease, work, chunk_frontiers={})
        assert sched._assignment_epoch == 0 and sched._resident_used == 16
        provider.confirm_running_observation(sched.scope_id, lease.allocation_id, lease.boot_id, observed)
        assert not sched._matches_running_worker(lease, observed, work_authority=True)
        control.confirm_worker_birth(provider, sched.scope_id, lease.allocation_id, lease.boot_id, observed)
        assert sched._matches_running_worker(lease, observed, work_authority=True)
        assert not sched._matches_running_worker(lease, dict(observed, observation='STALE_UNKNOWN'),
                                                 work_authority=True)
        assert sched.assign_work(lease, work, chunk_frontiers={}) == 1
        control.driver_socks[lease.allocation_id].close()
        assert not sched._matches_running_worker(lease, observed, work_authority=True)
        assert sched._resident_used == 16
    finally:
        result = provider.ensure_absent(dict(scope_id=sched.scope_id, allocation_id=lease.allocation_id,
            provider_uid=None if observed is None else observed['provider_uid']), 3000)
        assert result['cleanup'] == 'CONFIRMED'
    assert pool.snapshot()['charged'] == {'cpu_millis': 0, 'memory_bytes': 0}
