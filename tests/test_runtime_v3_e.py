"""E001–E019 against integrated contracts, real driver and native journal.

Only the scheduler's resource-provider observation boundary is simulated. The
execution cases launch real managed workers; no replacement DTO/module graph.
"""
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace as NS
import time
import uuid

import pytest
import demiflow
from demiflow import data
from demiflow.data.plan import CallableSpec, LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.action_driver import dataflow as E
from demiflow.execution.executors import dataflow_api as API
from demiflow.execution.scheduler import placement as S
from demiflow.execution.contracts import dataflow as dto
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.action_driver.services import admitted_worker_host, make_driver_services
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.resources.contracts import ResourceProfile

WORKTREE = Path(__file__).resolve().parents[1]
assert Path(demiflow.__file__).resolve().is_relative_to(WORKTREE)


def _ref(key='fixture'):
    return dto.ArtifactRef(identity(key), 1, 'store-1', identity(key), 'application/json')


@contextmanager
def inspection_run(directory):
    class InspectionEnded(Exception):
        pass
    try:
        with RunContext.start(directory, execution=ExecutionConfig(workers=4)) as run:
            yield run
            # Lifecycle inspection deliberately ends before a business cut.
            # Mark it interrupted instead of falsely finishing the run green.
            if run.journal.incomplete_execution():
                raise InspectionEnded()
    except InspectionEnded:
        assert run.journal.execution_status()['status'] == 'failed'


@contextmanager
def runtime(tmp_path, *, kind='take_all'):
    with inspection_run(tmp_path/'run') as run:
        dataset = data.from_items([{'x': 1}, {'x': 2}])
        source, plan = dataset._source, dataset._plan
        arguments = {'max_rows': 128, 'max_bytes': 1 << 20} if kind == 'take_all' else {}
        declaration = API.declare_action_v3(source, plan, kind=kind, arguments=arguments, sink_declaration=None)
        with run.action(declaration) as action:
            request = API.make_action_request(dataset._executor, source, plan,
                                               kind=kind, arguments=arguments)
            policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
            deadline = time.monotonic() + min(bounds.timeout_ms, policy.control_timeout_ms) / 1000
            host = admitted_worker_host(request)
            services = make_driver_services(action, policy=policy, bounds=bounds,
                                            deployment=host.control, deadline=deadline)
            execution = E.DataflowExecution(request, services=services)
            execution._preparation_deadline = deadline
            try:
                yield execution
            finally:
                execution.close()


class ResourceObservations:
    """Provider observations only; production scheduler constructs all grants."""
    def __init__(self, *, phase='RUNNING', cleanup='CONFIRMED'):
        self.state = NS(resource_owner=lambda: ('run-1', 1, 'fence-1'),
                        runtime_revision=lambda: 'test-runtime')
        self.provider = NS(worker_argv=lambda host: ('fixture-worker',),
                           verifies_running_observation=self.verifies_running_observation)
        self.phase, self.cleanup = phase, cleanup
        self.allocations, self.applied = {}, []
        self.boots = {}

    def verifies_running_observation(self, scope, allocation, boot, observation, *, work_authority):
        # Explicit provider-boundary double; no claim of a real K3/host proof.
        return (self.boots.get(allocation) == boot and observation.get('boot_id') == boot
                and observation.get('observation') == 'FRESH'
                and observation.get('phase') == 'RUNNING' and observation.get('cleanup') != 'CONFIRMED')

    def prepare(self, lease, stage, *, deadline_ms):
        self.boots[lease.allocation_id] = lease.boot_id
        return lease

    def apply(self, context, plan):
        self.applied.append(plan)
        for worker in plan.desired_workers:
            self.allocations[worker.allocation_id] = dict(allocation_id=worker.allocation_id,
                phase=self.phase, boot_id=self.boots[worker.allocation_id], cleanup='PENDING', observation='FRESH',
                effective_resources=worker.profile.to_dict()['requests'])
        for release in plan.retirements:
            self.allocations[release.allocation_id]['cleanup'] = self.cleanup
        return {'desired_revision': len(self.applied)}

    def reconcile_once(self, *args): pass
    def get(self, *args, **kwargs): return {'allocations': list(self.allocations.values())}


def test_resource_authority_leaves_with_the_original_run_owner(tmp_path):
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.resources.contracts import ResourceError

    directory = tmp_path / 'run'
    original = RunJournal(directory)
    with pytest.raises(ResourceError) as failure:
        RunResourceState(original).resource_owner()
    assert failure.value.code == 'FENCED'
    assert not original.path.exists()

    with RunContext.start(directory) as run:
        state = RunResourceState(run.journal)
        assert state.resource_owner() == (run.ref.run_id, run.attempt, run.fence)
    with pytest.raises(ResourceError) as failure:
        state.resource_owner()
    assert failure.value.code == 'FENCED'


def make_physical(*, duplicate=False):
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    bounds = replace(bounds, max_resident_bytes=1024, max_pending_events=10)
    stage = dto.StageSpec('stage-0', ('occurrence-0',), ('p0',),
        ResourceProfile(requests={'cpu_millis': 100, 'memory_bytes': 16}),
        1, 1, 1, 16, 1, 1, (_ref('kernel'),))
    return dto.PhysicalDataflow('demiflow.physical_dataflow.v3', identity('dag'), identity('plan'),
        0, (stage, stage) if duplicate else (stage,), (), dto.ResidencyPlan((('stage-0',),), 0, 1, 0),
        (), (), (), policy, bounds, 'checkpoint', (), _ref('constants'))


def make_sealed(physical):
    # These tests simulate only provider observations. Even that boundary must
    # carry the same launch-root DTO as a production scheduler.
    return dto.SealedExecution(_ref('logical'), _ref('physical'), (), _ref('pin'),
                               _ref('bridge'), (), physical.constants_ref)


def make_host(physical, *, name='local', cpu_millis=8000, memory_bytes=1 << 30):
    stores = {physical.policy.store_id, physical.constants_ref.store_id, 'store-1'}
    stores.update(ref.store_id for stage in physical.stages for ref in stage.kernel_refs)
    return dto.HostDescriptor(name, physical.policy.provider, 'test-runtime', tuple(sorted(stores)),
        {'cpu_millis': cpu_millis, 'memory_bytes': memory_bytes}, ('cpu-map', 'stream'),
        source_domains=tuple(sorted({split.required_domain for split in physical.splits})))


def new_scheduler(**kwargs):
    physical = make_physical()
    return S.DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(**kwargs), sealed=make_sealed(physical),
                               hosts=(make_host(physical),))


def make_work(*, stage_id='stage-0', partition_id='p0', resident=16, op=None):
    return dto.ReadyWork(stage_id, partition_id, (), resident, op or identity(uuid.uuid4().hex))


def make_logical_work(partition_id='p0', *, stage_id='stage-0', resident=16):
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    work = dto.PartitionWork('demiflow.partition_work.v1', compute_whole_work_id('fixture', 0, stage_id, partition_id),
                             stage_id, partition_id, (), ())
    return dto.ReadyWork(work=work, resident_bytes=resident)


def place(scheduler, work):
    return scheduler.place(work, prepare=scheduler._resources.prepare, deadline_ms=1000)


def test_e001(tmp_path, monkeypatch):
    with runtime(tmp_path) as execution:
        handle = E.execute_action(execution._request, policy=execution._policy, bounds=execution._bounds)
        try:
            assert [dict(record.inline) for record in handle.rows()] == [{'x': 1}, {'x': 2}]
            assert handle.result().complete
        finally:
            handle.close()
    closed = []
    original = E.DataflowExecution.close
    def close(self):
        try: return original(self)
        finally: closed.append(self._closed)
    def fail(request, *, execution):
        raise DataflowError('INTERNAL_PROTOCOL', 'terminal failed')
    monkeypatch.setattr(E.DataflowExecution, 'close', close)
    monkeypatch.setattr(E, 'open_terminal', fail)
    with runtime(tmp_path/'failure') as execution:
        with pytest.raises(DataflowError, match='terminal failed'):
            E.execute_action(execution._request, policy=execution._policy, bounds=execution._bounds)
        assert closed and all(closed)


def test_e002(tmp_path):
    with runtime(tmp_path) as execution:
        assert execution._state == 'preparing' and not execution._started and not execution._prepared
        with pytest.raises(DataflowError): E.DataflowExecution(object(), services=execution._services)
        with pytest.raises(DataflowError): E.DataflowExecution(execution._request, services=None)


def test_e003(tmp_path):
    with runtime(tmp_path) as execution:
        sealed = execution.prepare()
        assert isinstance(sealed, dto.SealedExecution) and execution._prepared
        assert execution._scheduler is not None and execution._checkpoint is not None
        assert execution.prepare() is sealed
        binding = execution._action.context.journal.source_binding(execution._action.action_id+'-dataflow-sealed')
        assert binding and not hasattr(execution, '_acquisition')  # retired queue owner stays absent


def test_e004(tmp_path):
    with runtime(tmp_path) as execution:
        with pytest.raises(DataflowError): execution.start()
        execution.prepare(); execution.start()
        assert execution._started and execution._state == 'running'
        assert execution._scope_open and execution._endpoints
        allocations = execution._services.resources.get(execution._scheduler.scope_id)['allocations']
        assert allocations and all(a['phase'] == 'RUNNING' for a in allocations)
        old = dict(execution._endpoints)
        execution.start()
        assert execution._endpoints == old


def test_e005(tmp_path, monkeypatch):
    with runtime(tmp_path) as execution:
        execution.prepare(); execution.start()
        status = execution.pump(deadline_ms=100)
        assert isinstance(status, dto.ExecutionStatus)
        with pytest.raises(DataflowError): execution.pump(deadline_ms=0)
        allocation, endpoint = next(iter(execution._endpoints.items()))
        lease = execution._scheduler.leases[allocation]
        bad = dto.WorkerEvent('demiflow.dataflow_event.v3', 'progress', identity('bad-event'),
            execution._run_id(), execution._attempt()+1, execution._fence(), allocation, lease.boot_id,
            execution._physical.plan_revision, execution._scheduler.scope_id, execution._attempt(), None, {'rows': 1})
        monkeypatch.setattr(endpoint, 'poll', lambda **kwargs: (bad,))
        with pytest.raises(DataflowError) as exc: execution.pump(deadline_ms=100)
        assert exc.value.code == 'FENCED'


def test_e006(tmp_path):
    with runtime(tmp_path, kind='run') as execution:
        execution.prepare(); execution.start()
        with pytest.raises(DataflowError): execution.finish()  # no fabricated success before cut
        deadline = time.monotonic()+30
        while execution._terminal_result is None:
            assert time.monotonic() < deadline
            execution.pump(deadline_ms=50)
        result = execution.finish()
        assert result.complete and result.rows == 2 and result.scalar is None and execution.finish() is result
        facts = execution._action.context.journal.execution_commits(execution._action.action_id)
        assert facts and facts[-1]['status'] == 'acked'
        carrier = execution._checkpoint._artifacts.read(facts[-1]['prepared']['state']['dataflow-cut-v3'])
        from demiflow.execution.contracts.dataflow_codec import decode_wire_document
        image = decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=execution._bounds)
        assert image.cut.final


def test_e007(tmp_path, monkeypatch):
    with runtime(tmp_path) as execution:
        execution.prepare(); execution.start()
        calls = []
        for endpoint in execution._endpoints.values():
            original = endpoint.cancel
            def cancel(reason, *, deadline_ms, progress=None, native=original):
                calls.append(reason); return native(reason, deadline_ms=deadline_ms, progress=progress)
            monkeypatch.setattr(endpoint, 'cancel', cancel)
        execution.cancel('user-stop'); execution.cancel('again')
        assert execution._cancelled and execution._state == 'cancelled'
        assert calls and set(calls) == {'user-stop'}
        with pytest.raises(DataflowError): execution.finish()
        assert not execution._action.context.journal.execution_commits(execution._action.action_id)


def test_e008(tmp_path):
    with runtime(tmp_path) as execution:
        execution.prepare(); execution.start()
        scope = execution._scheduler.scope_id
        execution.close(); execution.close()
        assert execution._closed and execution._services.journal_service._closed
        allocations = execution._services.resources.get(scope)['allocations']
        assert allocations and all(a['cleanup'] == 'CONFIRMED' for a in allocations)


def test_e009():
    scheduler = new_scheduler()
    assert scheduler.scope_id == 'df-'+identity('plan') and not scheduler.leases
    with pytest.raises(DataflowError): S.DataflowScheduler(object(), action_id='fixture', resources=ResourceObservations())
    with pytest.raises(DataflowError): S.DataflowScheduler(make_physical(), action_id='fixture', resources=None)
    with pytest.raises(DataflowError): S.DataflowScheduler(make_physical(duplicate=True), action_id='fixture', resources=ResourceObservations())


def test_e010():
    scheduler, work = new_scheduler(), make_work()
    scheduler.enqueue(work); scheduler.enqueue(work)
    assert len(scheduler._ready) == 1
    for fields in ({'stage_id':'unknown'}, {'partition_id':'nope'}, {'resident':0}, {'resident':100000}):
        with pytest.raises(DataflowError): scheduler.enqueue(make_work(**fields))
    with pytest.raises(DataflowError): scheduler.enqueue(replace(work, resident_bytes=2))


def test_e011():
    scheduler = new_scheduler()
    assert scheduler.choose(now_ms=0).reason == 'idle'
    scheduler.enqueue(make_work(resident=16))
    choice = scheduler.choose(now_ms=0)
    assert choice.work is not None and choice.retry_after_ms == 0 and not scheduler._ready
    scheduler._resident_used = scheduler._resident_budget
    scheduler.enqueue(make_work(resident=16))
    assert scheduler.choose(now_ms=0).reason == 'resident_backpressure'


def test_e012():
    scheduler, work = new_scheduler(), make_work()
    lease = place(scheduler, work)
    assert isinstance(lease, dto.WorkerLease) and lease.allocation_id in scheduler.leases
    assert scheduler._resident_used == scheduler._cumulative_cost == 16
    assert scheduler._resources.applied and scheduler.grants[lease.allocation_id]
    assert not scheduler._work_assignments
    assert place(scheduler, work) == lease
    assert len(scheduler._resources.applied) == 1
    with pytest.raises(DataflowError, match='changed its payload'):
        place(scheduler, make_work(op=work.operation_id, resident=17))
    pending, item = new_scheduler(phase='PENDING'), make_work()
    for _ in range(2):
        with pytest.raises(DataflowError) as exc: place(pending, item)
        assert exc.value.code == 'CAPACITY_PENDING' and exc.value.retryable
    assert len(pending.leases) == len(pending._resources.applied) == 1
    assert pending._resident_used == 16  # pending retains its one grant
    with pytest.raises(DataflowError) as exc: place(new_scheduler(phase='FAILED'), make_work())
    assert exc.value.code == 'RESOURCE_INFEASIBLE'


def test_e013():
    scheduler, work = new_scheduler(), make_logical_work()
    lease = place(scheduler, make_work())
    epoch = scheduler.assign_work(lease, work.work)
    scheduler.complete(work.operation_id, assignment_epoch=epoch, completion_ref=_ref('completion'))
    scheduler.complete(work.operation_id, assignment_epoch=epoch, completion_ref=_ref('completion'))
    assert scheduler._resident_used == 16  # actual process still owns its memory
    assert scheduler._cumulative_cost == 16 and work.operation_id in scheduler._released_for_phase
    with pytest.raises(DataflowError, match='changed its original evidence'):
        scheduler.complete(work.operation_id, assignment_epoch=epoch, completion_ref=_ref('changed'))
    with pytest.raises(DataflowError):
        scheduler.complete(identity('unknown'), assignment_epoch=epoch, completion_ref=_ref())
    with pytest.raises(DataflowError):
        scheduler.complete(work.operation_id, assignment_epoch=epoch, completion_ref='not-a-ref')
    scheduler.complete_phase(commit_id='a' * 64, completed_work_ids=(work.operation_id,))
    assert not scheduler._released_for_phase
    scheduler.drain('stage-0', deadline_ms=100)
    assert scheduler._resident_used == 0 and scheduler._cumulative_cost == 16


def test_e014():
    scheduler = new_scheduler()
    place(scheduler, make_work())
    scheduler.drain('stage-0', deadline_ms=100)
    assert not scheduler.leases
    with pytest.raises(DataflowError): scheduler.drain('unknown', deadline_ms=100)
    running = new_scheduler()
    lease = place(running, make_work())
    running.assign_work(lease, make_logical_work().work)
    with pytest.raises(DataflowError) as exc: running.drain('stage-0', deadline_ms=100)
    assert exc.value.code == 'DEADLINE_EXCEEDED'
    pending = new_scheduler(cleanup='PENDING')
    place(pending, make_work())
    with pytest.raises(DataflowError) as exc: pending.drain('stage-0', deadline_ms=100)
    assert exc.value.code == 'DEADLINE_EXCEEDED' and pending._resident_used == 16


def test_e015(tmp_path, monkeypatch):
    with inspection_run(tmp_path/'run') as run:
        calls, native = [], run.action
        def action(declaration): calls.append(declaration); return native(declaration)
        monkeypatch.setattr(run, 'action', action)
        source, plan = ItemsSource(items=()), LogicalPlan()
        request = API.make_action_request(NS(NAME='local'), source, plan, kind='take', arguments={})
        assert request.worker_host_ref is run.worker_host
        assert admitted_worker_host(request).provider == 'local' and len(calls) == 1
        monkeypatch.setattr(API, 'current_action', lambda: request.action)
        reused = API.make_action_request(NS(NAME='local'), source, plan, kind='run', arguments={})
        assert reused.action is request.action and len(calls) == 1
        # An adapter name cannot replace this run's already admitted host.
        with pytest.raises(DataflowError, match='executor conflicts'):
            API.make_action_request(NS(NAME='ray'), source, plan, kind='take', arguments={})
        with pytest.raises(DataflowError): API.make_action_request(NS(NAME='local'), source, plan, kind='bad', arguments={})


def test_e016(tmp_path, monkeypatch):
    calls, native = [], API.execute_action
    def execute(request, **kwargs):
        calls.append(admitted_worker_host(request).provider)
        return native(request, **kwargs)
    monkeypatch.setattr(API, 'execute_action', execute)
    with RunContext.start(tmp_path/'run'):
        assert data.from_items([{'x':1}, {'x':2}]).count().take_all(max_rows=1, max_bytes=1 << 20) == [{'count': 2}]
    assert calls == ['local']


def test_e017():
    op = API.make_native_operation('embedding', {'model':'m'}, bindings={'port':'p'})
    from demiflow.data.dataflow_operation import NativeOperation
    assert type(op) is NativeOperation and op.configuration == {'model':'m'}
    assert callable(op.factory.target)
    with pytest.raises(DataflowError): op.factory.target()  # never construct runtime on driver
    for kind, config in (('not-a-native-op', {}), ('', {}), ('embedding', {'x':float('nan')}),
                         ('embedding', {'client':object()})):
        with pytest.raises(DataflowError): API.make_native_operation(kind, config, bindings={})


def test_e018(monkeypatch):
    from demiflow.planning import dataflow_place
    seen, original = [], dataflow_place.infer_recovery
    def infer(graph, snapshots, *, policy):
        seen.append(snapshots); return original(graph, snapshots, policy=policy)
    monkeypatch.setattr(dataflow_place, 'infer_recovery', infer)
    report = API.explain_dataset(ItemsSource(items=()), LogicalPlan(), provider='local', options={})
    assert isinstance(report, dto.CapabilityReport) and seen == [()]
    with pytest.raises(DataflowError): API.explain_dataset(ItemsSource(items=()), LogicalPlan(), provider='bad', options={})


def test_e019():
    historical = API.declare_action_v3(None, LogicalPlan(), kind='take', arguments={'n':1}, sink_declaration=None)
    assert historical['kind'] == 'take' and historical['operations'] == []
    assert historical['arguments'] == {'n':1}
    op = API.make_native_operation('embedding', {'model':'m'}, bindings={})
    declared = API.declare_action_v3(None, LogicalPlan(operations=(op,)), kind='take', arguments={}, sink_declaration=None)
    native = declared['operations'][0]['native']
    assert native['contract'] == 'demiflow.native.operation.v3' and native['kind'] == 'embedding'
    assert 'code_identity' in native
    with pytest.raises(DataflowError): API.declare_action_v3(None, LogicalPlan(), kind='bogus', arguments={}, sink_declaration=None)


@pytest.mark.parametrize('committed', [False, True])
def test_uncertain_worker_acceptance_preserves_original_mutation_and_reservation(committed):
    scheduler = new_scheduler()
    resources = scheduler._resources
    submit = resources.apply
    snapshots = resources.get
    calls = []

    receipt = None
    def lose_first_receipt(context, plan):
        nonlocal receipt
        calls.append((context, plan))
        if len(calls) == 1:
            if committed:
                receipt = submit(context, plan)
            raise ConnectionError('receipt unavailable')
        # Model the ResourceManager's original operation/payload dedup receipt.
        assert calls[0] == (context, plan)
        if receipt is None:
            receipt = submit(context, plan)
        return receipt

    resources.apply = lose_first_receipt
    resources.get = lambda scope: dict(snapshots(scope), desired_revision=len(resources.applied))
    work = make_work()
    with pytest.raises(DataflowError, match='acceptance remains unconfirmed'):
        place(scheduler, work)
    assert not scheduler.leases and scheduler._resident_used == 0
    with pytest.raises(DataflowError, match='another worker acceptance'):
        place(scheduler, make_work())
    assert len(calls) == len(resources.boots) == 1
    lease = place(scheduler, work)
    assert len(calls) == 2 and calls[0] == calls[1]
    assert len(resources.applied) == len(resources.boots) == len(scheduler.leases) == 1
    assert resources.boots[lease.allocation_id] == lease.boot_id
    assert scheduler._resident_used == scheduler._cumulative_cost == work.resident_bytes


def test_group_placement_reserves_publication_and_checks_each_host():
    physical = make_physical()
    stage = replace(physical.stages[0], replica_target=2, replica_max=2)
    physical = replace(physical, stages=(stage,))
    hosts = tuple(make_host(physical, name=name, cpu_millis=2000, memory_bytes=512)
                  for name in ('one', 'two'))
    scheduler = S.DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=hosts,
                                    publication_reservation=NS(reserved=lambda stages: 128))
    work = make_work(resident=400)
    too_big = replace(stage, profile=ResourceProfile(requests={'cpu_millis': 3000, 'memory_bytes': 16}))
    oversized = S.DataflowScheduler(replace(physical, stages=(too_big,)), action_id='fixture',
        resources=ResourceObservations(), hosts=hosts,
        publication_reservation=NS(reserved=lambda stages: 128))
    with pytest.raises(DataflowError, match='No verified host'):
        oversized.place_hosts([(too_big, work)])
    with pytest.raises(DataflowError, match='sealed stage'):
        scheduler.place_hosts([(too_big, work)])
    with pytest.raises(DataflowError, match='memory budget'):
        scheduler.place_hosts([(stage, work), (stage, make_work(resident=500))])
    assert scheduler.place_hosts([(stage, work)]) == {work.operation_id: 'one'}
    assert not scheduler._resources.applied and not scheduler.leases


def test_two_live_leases_rotate_through_eight_sealed_work_bindings():
    physical = make_physical()
    partitions = tuple(f'p{i}' for i in range(8))
    stage = replace(physical.stages[0], partitions=partitions, replica_target=2, replica_max=2)
    physical = replace(physical, stages=(stage,), policy=replace(physical.policy, max_active_workers=2))
    host = make_host(physical, name='machine', cpu_millis=2000, memory_bytes=512)
    resources = ResourceObservations()
    scheduler = S.DataflowScheduler(physical, action_id='fixture', resources=resources, hosts=(host,), sealed=make_sealed(physical))
    works = tuple(make_logical_work(partition) for partition in partitions)
    previous = {}

    for offset in range(0, len(works), 2):
        batch = works[offset:offset + 2]
        hosts = scheduler.place_hosts([(stage, work) for work in batch])
        selected = set()
        for work in batch:
            lease = scheduler.place(work, prepare=resources.prepare, host_id=hosts[work.operation_id],
                                    deadline_ms=100, excluded_allocations=selected)
            assert lease.partition_ids == partitions and lease.allocation_id not in selected
            selected.add(lease.allocation_id)
            saved = _ref(work.partition_id)
            epoch = scheduler.assign_work(lease, work.work, restore_ref=saved)
            assert scheduler.assign_work(lease, work.work, restore_ref=saved) == epoch
            with pytest.raises(DataflowError, match='changed its payload'):
                scheduler.assign_work(lease, work.work, restore_ref=_ref('changed'))
            if lease.allocation_id in previous:
                old_work, old_epoch, old_ref = previous[lease.allocation_id]
                assert old_epoch < epoch
                scheduler.complete(old_work, assignment_epoch=old_epoch, completion_ref=old_ref)
                assert scheduler._allocation_by_work[work.operation_id] == lease.allocation_id
            previous[lease.allocation_id] = (work.operation_id, epoch, saved)
        assert len(resources.applied) == 2 and scheduler._resident_used == 32
        for allocation_id in selected:
            work_id, epoch, saved = previous[allocation_id]
            scheduler.complete(work_id, assignment_epoch=epoch, completion_ref=saved)
        scheduler.complete_phase(commit_id='a' * 64, completed_work_ids=tuple(w.operation_id for w in batch))

    assert len(resources.boots) == 2 and scheduler._assignment_epoch == 8
    with pytest.raises(DataflowError, match='admission pending'):
        place(scheduler, make_work())  # physical-only preparation cannot borrow an idle lease
    assert len(resources.applied) == 2 and scheduler._resident_used == scheduler._cumulative_cost == 32


def test_unknown_retirement_preserves_resident_and_phase_evidence_until_original_confirmation():
    scheduler = new_scheduler()
    resources = scheduler._resources
    lease = place(scheduler, make_work())
    work = make_logical_work()
    epoch = scheduler.assign_work(lease, work.work)
    original = resources.apply
    calls = []

    def lose_receipt(context, plan):
        calls.append((context, plan))
        if len(calls) == 1:
            original(context, plan)
            raise ConnectionError('fixture lost the retirement acknowledgement')
        return {'desired_revision': len(resources.applied)}

    resources.apply = lose_receipt
    with pytest.raises(DataflowError, match='original logical release'):
        scheduler.retire_worker(lease, deadline_ms=100)
    assert not calls and scheduler._allocation_by_work[work.operation_id] == lease.allocation_id
    scheduler.complete(work.work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    with pytest.raises(DataflowError, match='retirement remains unconfirmed'):
        scheduler.retire_worker(lease, deadline_ms=100)
    assert scheduler._resident_used == 16 and lease.allocation_id in scheduler.leases
    assert work.operation_id in scheduler.released_work_ids
    scheduler.retire_worker(lease, deadline_ms=50)
    assert len(calls) == 2 and calls[0] == calls[1]
    assert not scheduler.leases and not scheduler._allocation_by_work and scheduler._resident_used == 0
    assert work.operation_id in scheduler.released_work_ids  # Physical exit is not a phase ACK.
    scheduler.complete_phase(commit_id='a' * 64, completed_work_ids=(work.operation_id,))
    assert work.operation_id not in scheduler.released_work_ids


@pytest.mark.parametrize('failure', ['before_accept', 'after_accept', 'second_activate'])
def test_partial_group_launch_retires_original_workers(tmp_path, monkeypatch, failure):
    from demiflow import data
    from demiflow.resources.manager import ResourceManager
    from demiflow.execution.scheduler import native_limits
    resolve = native_limits.resolve_runtime_policy

    def policy(*args, **kwargs):
        policy, bounds = resolve(*args, **kwargs)
        return replace(policy, default_partitions=8, max_replicas=8), bounds

    monkeypatch.setattr(native_limits, 'resolve_runtime_policy', policy)

    starts, activated = [], []
    original_apply = ResourceManager.apply
    original_prepare = E.DataflowExecution._prepare_launch
    original_activate = E.DataflowExecution._activate

    def prepare(execution, lease, stage, *, deadline_ms):
        staged = original_prepare(execution, lease, stage, deadline_ms=deadline_ms)
        starts.append((execution, staged))
        return staged

    def apply(resources, context, plan):
        if len(plan.desired_workers) == 2 and failure != 'second_activate':
            if failure == 'after_accept':
                original_apply(resources, context, plan)
            # Interrupt the phase without offering driver-level retries.
            raise KeyboardInterrupt('second worker interrupted')
        return original_apply(resources, context, plan)

    def activate(execution, lease, stage, *, deadline_ms):
        if failure == 'second_activate' and activated:
            raise KeyboardInterrupt('second worker interrupted')
        activated.append(lease.allocation_id)
        return original_activate(execution, lease, stage, deadline_ms=deadline_ms)

    monkeypatch.setattr(E.DataflowExecution, '_prepare_launch', prepare)
    monkeypatch.setattr(E.DataflowExecution, '_activate', activate)
    monkeypatch.setattr(ResourceManager, 'apply', apply)
    with pytest.raises(KeyboardInterrupt, match='second worker'):
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(workers=2)) as run:
            data.from_items([{'n': n} for n in range(8)]).map(lambda row: {'n': row['n'] + 1}).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(starts) == 2
    assert activated == ([starts[0][1].allocation_id] if failure == 'second_activate' else [])
    execution = starts[0][0]
    assert execution._scheduler.physical_exit_confirmed
    connector = execution._services.resources.provider._control
    assert not connector._staged
    # Inspect the actual journal after the owning context closes.
    import sqlite3
    with sqlite3.connect(str(run.journal.path)) as db:
        rows = dict(db.execute("SELECT allocation_id,cleanup FROM resource_allocations"))
    assert rows == {lease.allocation_id: 'CONFIRMED' for _, lease in
                    (starts[:1] if failure == 'before_accept' else starts)}


def test_scheduler_refuses_undersized_instance_before_any_provider_mutation():
    scheduler = new_scheduler()
    for admit in (scheduler.enqueue, lambda work: place(scheduler, work)):
        with pytest.raises(DataflowError, match='understates'):
            admit(make_work(resident=15))
    assert not scheduler._ready and not scheduler._resources.applied and not scheduler._resources.boots
