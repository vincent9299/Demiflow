"""Action ownership survives failures and one poll shares one bounded budget."""
from collections import deque
from contextlib import contextmanager
from types import SimpleNamespace
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver import dataflow as driver
from demiflow.execution.action_driver.fit import FitDependencies
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext


def driver_double():
    """Explicit original driver state for component-only lifecycle fixtures."""
    execution = object.__new__(driver.DataflowExecution)
    execution._worker_renewals = {}
    execution._confirmed_readonly = False
    execution._control_residency = None
    execution._operator_checkpoint = None
    return execution


class EndpointDouble(SimpleNamespace):
    """A test provider of 08's public views; private fields are fixture inputs."""

    @property
    def worker_identity(self):
        lease = getattr(self, '_lease', getattr(getattr(self, '_assignment', None), 'lease', None))
        return (getattr(self, '_allocation_id', getattr(lease, 'allocation_id', None)),
                getattr(self, '_boot_id', getattr(lease, 'boot_id', None)))

    @property
    def logical_worker_identity(self):
        return self.worker_identity, getattr(self, '_work_binding', None)

    def execution_view(self):
        return SimpleNamespace(assignment=getattr(self, '_assignment', None),
            lease=getattr(self, '_lease', None), activated=getattr(self, '_activated', False),
            activity_generation=getattr(self, '_activity_generation', 0))

    def binding_snapshot(self):
        return SimpleNamespace(work_started=getattr(self, '_work_started', False),
            installed_transport=getattr(self, '_transport_endpoint', None))

    def input_dispatch_ready(self, command):
        return True  # This fixture has no pending material capture.

    def retire_receive_buffers(self, *, deadline_ms):
        assert deadline_ms > 0
        getattr(self, '_events', deque()).clear()



@contextmanager
def prepared(tmp_path, dataset, *, limits=None, options=None):
    """Full lifecycle fixture under the public default control envelope.

    The historical 1 MiB control case is independently asserted to refuse
    before startup below. Its old lifecycle assertions all remain here; this
    fixture is not evidence that a 1 MiB whole execution can be admitted.
    """
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request, declare_action_v3
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import make_driver_services
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    class PreparationOnly(Exception):
        pass
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2,
                'max_scratch_bytes': 64 * 1024**2, 'max_state_bytes': 1024**2,
                'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                **(limits or {})}) as run:
            declaration = declare_action_v3(dataset._source, dataset._plan, kind='take_all',
                arguments={'max_rows': 100, 'max_bytes': 1048576}, sink_declaration=None)
            with run.action(declaration):
                request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                    kind='take_all', arguments={'max_rows': 100, 'max_bytes': 1048576})
                policy, bounds = resolve_runtime_policy({'fusion': False, 'max_active_workers': 8, **(options or {})},
                    run.limits, provider='local')
                services = make_driver_services(request.action, policy=policy, bounds=bounds,
                    deployment=request.worker_host_ref.control)
                execution = DataflowExecution(request, services=services)
                try:
                    execution.prepare()
                    yield execution
                finally:
                    execution.close()
                raise PreparationOnly()



@pytest.mark.parametrize('case', ['close-range', 'source-range', 'external'])
def test_original_one_mib_control_refuses_before_lifecycle_start(tmp_path, monkeypatch, case):
    from dataclasses import asdict
    from demiflow.objects import LocalObjectStore
    from demiflow.execution.storage import owned_content
    from test_module_15_external_challenge import external_reader
    dataset = data.range(1 if case == 'close-range' else 3)
    if case == 'external':
        root = tmp_path / 'external'
        reference = LocalObjectStore(root, store_id='external').put(b'original provider content')
        dataset = data.from_items([{'ref': asdict(reference)}]).map(external_reader(root))
    def forbidden(*args, **kwargs):
        pytest.fail('Infeasible original control must refuse before external binding or worker startup')
    monkeypatch.setattr(driver.DataflowExecution, 'start', forbidden)
    monkeypatch.setattr(owned_content, 'prepare_external_bindings', forbidden)
    options = {'max_active_workers': 1}
    if case != 'close-range':
        options['worker_mode'] = 'thread'
    with pytest.raises(DataflowError, match='Original control reservation') as refused:
        with prepared(tmp_path, dataset, limits={'max_control_bytes': 1024**2}, options=options):
            pytest.fail('Original 1 MiB envelope must not be represented as a successful preparation')
    assert refused.value.code == 'RESOURCE_INFEASIBLE'


def test_external_prepare_proves_original_domain_before_worker_start(tmp_path, monkeypatch):
    from dataclasses import asdict
    from demiflow.objects import LocalObjectStore
    from demiflow.execution.storage import owned_content
    from demiflow.execution.contracts.dataflow import ExternalContent
    from demiflow.execution.journal.run_journal import RunJournal
    from test_module_15_external_challenge import external_reader

    root = tmp_path / 'external'
    body = b'original provider content'
    reference = LocalObjectStore(root, store_id='external').put(body)
    registrations, calls = [], []
    register = RunJournal.register_external_content_binding
    prepare = owned_content.prepare_external_bindings
    def observe_register(journal, fence, **kwargs):
        register(journal, fence, **kwargs)
        registrations.append(kwargs)
    def observe_prepare(action, **kwargs):
        assert action.context.journal.source_binding(action.action_id + '-dataflow-sealed') is not None
        prepare(action, **kwargs)
        calls.append((action, kwargs))
    monkeypatch.setattr(RunJournal, 'register_external_content_binding', observe_register)
    monkeypatch.setattr(owned_content, 'prepare_external_bindings', observe_prepare)
    dataset = data.from_items([{'ref': asdict(reference)}]).map(external_reader(root))
    with prepared(tmp_path, dataset, options={'max_active_workers': 1, 'worker_mode': 'thread'}) as ex:
        assert not ex._endpoints
        action, arguments = calls.pop()
        assert not calls and registrations
        assert action is ex._action
        assert arguments['graph'] is ex._graph and arguments['hosts'] is ex.services.hosts
        assert arguments['store'] is ex._store and arguments['bounds'] is ex._bounds
        assert arguments['provider'] is ex.services.resources.provider
        assert arguments['deadline'] == ex._preparation_deadline
        for entry in registrations:
            proof = entry['proof']
            assert proof.host_id in {host.host_id for host in ex.services.hosts}
            material = ExternalContent(kind='external_content', provider='local_sha256_v1', store_id='external',
                object_ref=asdict(reference), size_bytes=len(body),
                domain=proof, retention='provider_persistent')
            binding = ex._action.context.journal.external_content_binding(material, bounds=ex._bounds)
            assert binding['action_id'] == ex._action.action_id
            assert binding['occurrence_id'] == entry['occurrence_id']


def test_external_prepare_failure_prevents_start_and_closes_original_services(tmp_path, monkeypatch):
    from demiflow.execution.storage import owned_content

    acquired = []
    make = driver.make_driver_services
    def observe_services(*args, **kwargs):
        result = make(*args, **kwargs)
        acquired.append(result)
        return result
    def rejected(action, **kwargs):
        assert action.context.journal.source_binding(action.action_id + '-dataflow-sealed') is not None
        raise DataflowError('FENCED', 'original external proof rejected')
    def unexpected_start(ex):
        pytest.fail('External preparation failure must precede worker startup')
    monkeypatch.setattr(driver, 'make_driver_services', observe_services)
    monkeypatch.setattr(owned_content, 'prepare_external_bindings', rejected)
    monkeypatch.setattr(driver.DataflowExecution, 'start', unexpected_start)
    with pytest.raises(DataflowError, match='original external proof rejected'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(memory_bytes=256 << 20)):
            data.range(1).take_all(max_rows=1, max_bytes=4096)
    services, = acquired
    assert services.journal_service.physically_stopped()
    assert services.store._writer_closed


def test_source_custody_cleanup_attempts_independent_roots_and_retains_unknown_owners(monkeypatch):
    from demiflow.execution.action_driver import chunk_domains
    from demiflow.execution.contracts.dataflow import ArtifactRef

    entries = [dict(source_ref=ArtifactRef(char * 64, 1, 'store', char, 'application/json'),
                    source_hold='owner-' + char, chunk=char) for char in 'abc']
    first, second = OSError('first source owner unknown'), OSError('second source owner unknown')
    failures, calls = {'owner-a': first, 'owner-b': second}, []
    def release(ref, *, owner):
        calls.append((ref, owner))
        if owner in failures:
            raise failures[owner]
        return SimpleNamespace(present=None, charged_bytes=0)
    store = SimpleNamespace(release_closure=release)
    monkeypatch.setattr(chunk_domains, '_scope_store', lambda ex, chunk: store)
    def state(entry):
        return dict(ready={0: entry}, active={}, completed={}, retained={}, last_ready=entry)
    ex = SimpleNamespace(_chunk_domains={char: state(entry) for char, entry in zip('abc', entries)})
    with pytest.raises(OSError) as caught:
        chunk_domains.release_source_custody(ex)
    assert caught.value is first
    assert any('second source owner unknown' in note for note in first.__notes__)
    assert [owner for ref, owner in calls] == ['owner-a', 'owner-b', 'owner-c']
    assert not entries[0].get('source_hold_released', False)
    assert not entries[1].get('source_hold_released', False)
    assert entries[2]['source_hold_released']
    failures.clear()
    chunk_domains.release_source_custody(ex)
    assert [owner for ref, owner in calls] == ['owner-a', 'owner-b', 'owner-c', 'owner-a', 'owner-b']
    assert all(entry['source_hold_released'] for entry in entries)


def test_close_settles_original_driver_io_before_retiring_worker_binding(tmp_path, monkeypatch):
    from demiflow.execution.storage import staging

    calls = []
    with prepared(tmp_path, data.range(1), options={'max_active_workers': 1}) as ex:
        control = ex.services.journal_service
        original_close = control.close
        original_stopped = control.physically_stopped
        original_recover = staging.recover_staging
        lease = object()
        def close(**kwargs):
            original_close(**kwargs)
            assert original_stopped()
            calls.append('io-exited')
        def discard_replies(actual):
            assert actual is lease and original_stopped()
            assert calls == ['io-exited']
            calls.append('replies-retired')
        def discard_prepared():
            assert calls == ['io-exited', 'replies-retired']
            calls.append('binding-retired')
        def recover(action, **kwargs):
            assert action is ex._action and original_stopped()
            assert calls == ['io-exited', 'replies-retired', 'binding-retired']
            original_recover(action, **kwargs)
            calls.append('staging-reconciled')
        monkeypatch.setattr(control, 'close', close)
        monkeypatch.setattr(control, 'discard_exited_worker_replies', discard_replies)
        monkeypatch.setattr(staging, 'recover_staging', recover)
        ex._endpoints['original'] = EndpointDouble(_assignment=SimpleNamespace(lease=lease),
            discard_prepared=discard_prepared, _events=deque())
        ex._close_owned_handles(physical_closed=True, deadline_ms=1000)
        assert ex._control_physically_closed and not ex._endpoints
        assert calls == ['io-exited', 'replies-retired', 'binding-retired', 'staging-reconciled']


def test_pending_terminal_borrower_keeps_original_parents_for_close_retry(tmp_path, monkeypatch):
    from demiflow.execution.seal import thread_programs
    from demiflow.execution.outputs.terminals import TerminalSubscription

    calls = []
    original_error = OSError('original replay reader still owns its mapping')
    with prepared(tmp_path, data.range(1), options={'max_active_workers': 1}) as ex:
        terminal = TerminalSubscription(ex._bounds, ex._exchange, batch_commands=lambda: None,
                                        store=ex._store)
        ex._terminal = terminal
        attempts = []

        def close_reader():
            attempts.append(1)
            if len(attempts) == 1:
                raise original_error

        terminal._replay = SimpleNamespace(close=close_reader)
        for obj, name in ((ex.services.journal_service, 'journal'), (ex._store, 'store')):
            original = obj.close
            def close(*args, original=original, name=name, **kwargs):
                assert not terminal.close_pending
                calls.append(name)
                return original(*args, **kwargs)
            monkeypatch.setattr(obj, 'close', close)
        release = thread_programs.release
        def release_owner(owner):
            assert not terminal.close_pending
            calls.append('program-owner')
            return release(owner)
        monkeypatch.setattr(thread_programs, 'release', release_owner)
        stop = ex._stop_endpoints
        def stop_workers(*args, **kwargs):
            calls.append('stop-workers')
            return stop(*args, **kwargs)
        monkeypatch.setattr(ex, '_stop_endpoints', stop_workers)
        with pytest.raises(OSError) as caught:
            ex.close()
        assert caught.value is original_error
        assert terminal.close_pending and not ex._control_physically_closed
        assert calls == ['stop-workers']
        ex.close()
        assert len(attempts) == 2 and not terminal.close_pending
        assert ex._control_physically_closed
        assert calls == ['stop-workers', 'stop-workers', 'journal', 'store', 'program-owner']


@pytest.mark.parametrize('failure_at', [None, 'ack', 'journal', 'endpoint', 'expired'])
def test_renewal_advances_only_after_original_ack_and_stops_unknown_owner(failure_at, monkeypatch):
    from dataclasses import dataclass
    from demiflow.execution.scheduler import placement

    @dataclass(frozen=True)
    class Lease:
        allocation_id: str = 'original-allocation'
        boot_id: str = 'original-boot'
        expires_at_ms: int = 1400 if failure_at != 'expired' else 999

    monkeypatch.setattr(placement, 'lease_ttl_ms', lambda policy: 1000)
    ex = driver_double()
    ex._cancelled = False
    ex._policy = SimpleNamespace(control_timeout_ms=200)
    ex._bounds = SimpleNamespace(timeout_ms=10000)
    ex._began_at = time.monotonic()
    calls = []
    original = Lease()
    error = OSError('original renewal outcome unknown')
    def step(name, renewed):
        assert renewed.boot_id == original.boot_id and renewed.expires_at_ms == 2000
        calls.append(name)
        assert ex._scheduler.leases[original.allocation_id] is original
        if failure_at == name:
            raise error
    def ack(renewed, *, deadline_ms):
        assert 0 < deadline_ms <= 200
        step('ack', renewed)
    endpoint = SimpleNamespace(renew_lease=ack, update_lease=lambda lease: step('endpoint', lease))
    ex._endpoints = {original.allocation_id: endpoint}
    ex._services = SimpleNamespace(clock_ms=lambda: 1000,
        journal_service=SimpleNamespace(renew_worker=lambda lease: step('journal', lease)))
    ex._scheduler = SimpleNamespace(leases={original.allocation_id: original},
        cancel_ready=lambda: calls.append('ready-stop'))
    def cancel(reason):
        assert reason == 'cooperative:action_failed'
        calls.append('cancel-original')
        ex._cancelled = True
    ex.cancel = cancel
    if failure_at is None:
        ex._renew_workers()
        assert calls == ['ack', 'journal', 'endpoint']
        assert ex._scheduler.leases[original.allocation_id].expires_at_ms == 2000
    else:
        with pytest.raises((OSError, DataflowError)) as caught:
            ex._renew_workers()
        assert caught.value is (ex._failure if failure_at == 'expired' else error)
        assert ex._state == 'failed' and ex._cancelled
        assert calls[-2:] == ['ready-stop', 'cancel-original']
        assert ex._scheduler.leases[original.allocation_id] is original
        assert ex._endpoints[original.allocation_id] is endpoint
        before = list(calls)
        ex._renew_workers()
        assert calls == before


def test_public_observation_snapshot_is_immutable_bounded_and_releases_on_consumer_failure():
    from demiflow.execution.scheduler.control_budget import ControlBudget

    ex = driver_double()
    ex._action = SimpleNamespace(action_id='original-action')
    ex._graph = SimpleNamespace(dag_id='original-dag')
    ex._physical = SimpleNamespace(plan_id='original-plan')
    ex._bounds = object()
    ex._failure, ex._terminal_result = None, None
    ex._state, ex._confirmed_rows = 'running', 7
    ex._services = SimpleNamespace(diagnostics=())
    ex._node_metrics = {('node', 'part'): {'rows_input': None, 'rows_output': 4}}
    ex._unavailable_node_metric_bases = {('node', 'part')}
    ex._restored_metric_output_baseline = 4
    ex._track_input_progress = True
    budget = ControlBudget(capacity_bytes=16384, completion_bytes=1024)
    ex._control_residency = SimpleNamespace(budget=budget,
        acquire=lambda size, lane: budget.acquire(('original-action', 'projection'), size, lane=lane))
    baseline = budget.usage()
    error = OSError('observer failed')
    with pytest.raises(OSError) as caught:
        with ex.observation_snapshot(labels={'node': 'business'}) as view:
            assert budget.usage() != baseline
            assert view['metadata']['confirmed_rows'] == 7
            assert view['metadata']['completion'] is None
            assert view['node_metrics'][('node', 'part')]['rows_input'] is None
            assert view['unavailable_node_metric_bases'] == frozenset({('node', 'part')})
            assert view['labels']['node'] == 'business'
            with pytest.raises(TypeError):
                view['node_metrics'][('node', 'part')]['rows_output'] = 9
            ex._node_metrics[('node', 'part')]['rows_output'] = 8
            assert view['node_metrics'][('node', 'part')]['rows_output'] == 4
            raise error
    assert caught.value is error and budget.usage() == baseline
    with ex.observation_snapshot() as view:
        assert view['labels'] is None
    assert budget.usage() == baseline
    occupied = budget.acquire(('other-original-owner',), budget.capacities['control'] - 1, lane='control')
    with pytest.raises(DataflowError, match='Observation snapshot'):
        with ex.observation_snapshot():
            pytest.fail('unfunded projection escaped')
    occupied.release()
    assert budget.usage() == baseline


def test_chunk_gc_cursor_and_deferred_request_never_substitute_for_settlement(monkeypatch):
    from demiflow.execution.action_driver.chunk_domains import _retire_confirmed_durable
    from demiflow.execution.storage import gc
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id

    domain = 'a' * 64
    chunk = SimpleNamespace(domain_id=domain, split_ordinal=0, chunk_ordinal=0, last_in_split=False)
    entry = dict(chunk=chunk, completion=SimpleNamespace(work_id='terminal'),
        source_ref=None, source_hold='original-source')
    state = dict(retained={(0, 0): entry}, released_position=(0, 0), next_delivery=(0, 1), last_ready=None)
    requested, calls, phases = [], [], []
    cursor = object()
    ex = SimpleNamespace(_physical=SimpleNamespace(chunk_policies={domain: SimpleNamespace(
            handoff_mode='durable_incremental')}),
        _restore_image=SimpleNamespace(schema='demiflow.dataflow_recovery_image.v6',
            drained_outputs=(SimpleNamespace(domain_id=domain),), evidence_refs=('proof',), commit_id='original-ack',
            chunk_frontiers={domain: SimpleNamespace(next_split_ordinal=0, next_chunk_ordinal=1,
                released_position=(0, 0), retained_deliveries={'terminal': 'original-ref'})}),
        _chunk_domains={domain: state}, _works={}, _pending_completions={}, _endpoints={},
        _exchange=SimpleNamespace(release_chunk_material=lambda **kw: None, can_cut=lambda **kw: True),
        _action=SimpleNamespace(action_id='action', context=SimpleNamespace(request_material_gc=requested.append)),
        _bounds=object(), _chunk_gc_cursor=None, _run_id=lambda: 'run',
        _scheduler=SimpleNamespace(released_work_ids=set(), complete_phase=lambda **kw: phases.append(kw)))
    scope = compute_chunk_allocation_scope_id('run', 'action', domain, 0, 0)
    def collect(action, *, bounds, cursor):
        assert action is ex._action and bounds is ex._bounds
        calls.append(cursor)
        if len(calls) == 2:
            raise OSError('original collector interrupted')
        return dict(next_cursor=next_cursor, blocked='reader-live' if len(calls) == 1 else None,
                    settled_scopes=() if len(calls) == 1 else (scope,))
    next_cursor = cursor
    monkeypatch.setattr(gc, 'collect_retired_chunks', collect)
    _retire_confirmed_durable(ex, domain)
    assert ex._chunk_gc_cursor is cursor and calls == [None]
    assert state['released_position'] == (0, 0) and not phases
    with pytest.raises(OSError, match='original collector'):
        _retire_confirmed_durable(ex, domain)
    assert ex._chunk_gc_cursor is cursor and state['released_position'] == (0, 0)
    assert requested == [ex._bounds, ex._bounds]
    _retire_confirmed_durable(ex, domain)
    assert calls == [None, cursor, cursor]
    assert state['released_position'] == (0, 1) and not state['retained']
    assert phases == [dict(commit_id='original-ack', completed_work_ids=())]


def test_event_json_arrays_use_public_codec_and_preserve_original_owner(monkeypatch):
    from types import MappingProxyType
    from demiflow.execution.contracts import dataflow_codec

    monkeypatch.setattr(dataflow_codec, '_thaw_json',
        lambda value: pytest.fail('private codec export was consumed'), raising=False)
    original = MappingProxyType({'phase': 'queue_accepted', 'values': (('original',),)})
    endpoint = object()
    calls = []
    def admission(payload, sender, *, work_id, assignment_epoch):
        assert payload['values'] == [['original']]
        assert sender is endpoint and (work_id, assignment_epoch) == ('original-work', 3)
        calls.append(payload)
        return ()
    ex = driver_double()
    ex._endpoints = {'original-allocation': endpoint}
    ex._scheduler = SimpleNamespace(leases={'original-allocation': object()})
    ex._exchange = SimpleNamespace(receive_admission=admission)
    ex._handle_event(SimpleNamespace(kind='ack', allocation_id='original-allocation',
        payload=original, work_id='original-work', assignment_epoch=3))
    assert len(calls) == 1 and original['values'] == (('original',),)


def test_activation_revalidates_original_endpoint_view_before_loading_programs():
    ex = driver_double()
    lease = SimpleNamespace(allocation_id='original-allocation')
    view = SimpleNamespace(activated=False, assignment=SimpleNamespace(restore_index=None, stages=(SimpleNamespace(occurrences=('node',)),)), lease=lease)
    changed, registered = [], []
    def validate(original):
        assert original is view and changed
        raise DataflowError('FENCED', 'original endpoint view changed')
    endpoint = SimpleNamespace(execution_view=lambda: view, validate_execution_view=validate,
        activate=lambda *args, **kw: pytest.fail('stale endpoint view started program loading'))
    ex._endpoints = {'original-allocation': endpoint}
    def register(lease, occurrences, **kwargs):
        changed.append(True)
        registered.append(kwargs)
    ex._services = SimpleNamespace(journal_service=SimpleNamespace(register_worker=register))
    with pytest.raises(DataflowError, match='original endpoint view changed'):
        ex._activate(lease,
            SimpleNamespace(occurrences=('node',)), deadline_ms=1000)
    assert registered == [dict(business_enabled=False, program_loading=True), dict(business_enabled=False)]


def test_current_endpoint_start_fact_gates_routes_even_with_old_driver_start_cache():
    ex = driver_double()
    producer = SimpleNamespace(allocation_id='producer')
    receiver = SimpleNamespace(allocation_id='receiver', controller_id=None)
    def endpoint(transport, work, started):
        return SimpleNamespace(transport_endpoint=lambda **kw: transport,
            execution_view=lambda: SimpleNamespace(binding=SimpleNamespace(
                work=(work, 2, work + '-partition'), work_started=started)),
            bind_transport_reader=lambda *args, **kw: pytest.fail('Unstarted work received a route'))
    ex._endpoints = {'producer': endpoint(producer, 'source', True),
                     'receiver': endpoint(receiver, 'target', False)}
    ex._started_works = {'source', 'target'}
    with pytest.raises(DataflowError, match='awaits its original started work'):
        ex._bind_transport(producer, receiver, deadline_ms=1000)


def test_compile_inputs_explicit_none_does_not_consult_ambient_binding(monkeypatch):
    from demiflow.execution.compiler_support.dataflow_compile_inputs import compile_inputs
    from demiflow.execution.pipeline import checked

    monkeypatch.setattr(checked, 'current', lambda: pytest.fail('ambient report binding consulted'))
    request = SimpleNamespace(execution=SimpleNamespace(batch_rows=4, block_size=5,
        partitions=2, explicit_limits=frozenset(), limits=None))
    first, second = object(), object()
    assert compile_inputs(request).report is None
    assert compile_inputs(request, report_bindings=first).report is first
    assert compile_inputs(request, report_bindings=second).report is second
    assert compile_inputs(request, report_bindings=None).report is None


def _metric_driver(store, bounds):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.contracts.recovery_contract import identity
    ex = driver_double()
    for field in _RETAINED_FIELDS:
        setattr(ex, field, None if field in ('_chunk_gc_cursor', '_observation_labels') else {})
    ex._action = SimpleNamespace(action_id='action', context=SimpleNamespace())
    ex._polled_events = deque()
    ex._graph = SimpleNamespace(nodes=(SimpleNamespace(occurrence_id='map'),))
    ex._physical = SimpleNamespace(stages=(SimpleNamespace(stage_id=identity('stage'),
        partitions=('p0',), occurrences=('map',)),))
    ex._store, ex._bounds, ex._track_input_progress = store, bounds, False
    ex._unavailable_node_metric_bases = set()
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18)
    ex._control_residency = DriverControlResidency(ex, budget)
    return ex, budget


@pytest.mark.parametrize('missing', [False, True])
def test_driver_installs_actual_journal_metric_projection_on_original_hold(tmp_path, missing):
    from test_module_15_typed_closures import stored, put
    from demiflow.execution.contracts.recovery_contract import identity, document
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    with stored(tmp_path) as (_, store, bounds):
        ex, budget = _metric_driver(store, bounds)
        metrics = {} if missing else {'map': {'rows_input': 8, 'rows_output': 7}}
        ref = put(store, document({'schema': 'demiflow.worker-frontier.v3', 'metrics': metrics}))
        stage = ex._physical.stages[0]
        image = SimpleNamespace(action_id='action', schema='demiflow.dataflow_recovery_image.v5',
            contributions=(SimpleNamespace(participant_id=compute_participant_id(stage.stage_id, 'p0'),
                operator_states={identity(['worker-frontier', 'p0']): ref}),))
        original = ex._control_residency
        ex._restore_node_metrics(image)
        assert ex._control_residency is original and budget.usage()['control'] > 0
        assert ex._unavailable_node_metric_bases == ({('map', 'p0')} if missing else set())
        assert ex._node_metrics == ({} if missing else {('map', 'p0'): {'rows_input': None, 'rows_output': 7}})
        assert ex._restored_metric_output_baseline == (0 if missing else 7)
        original.close()
        assert budget.usage()['control'] == 0


@pytest.mark.parametrize('foreign', ['action_id', 'control_owner'])
def test_restore_projection_cannot_replace_state_or_release_another_owner(monkeypatch, foreign):
    from demiflow.execution.journal import dataflow_operator_observations as observations
    from test_runtime_v3_c import bounds
    ex, budget = _metric_driver(object(), bounds())
    original, previous = ex._control_residency, ex._node_metrics
    def restore(image, **kwargs):
        assert kwargs['control'] is original and kwargs['action_id'] == 'action'
        original.reserve_retained({'projection': 1})
        return {'action_id': 'foreign' if foreign == 'action_id' else 'action',
                'control_owner': object() if foreign == 'control_owner' else original}
    monkeypatch.setattr(observations, 'restore_node_metrics', restore)
    with pytest.raises(DataflowError, match='original action/control owner'):
        ex._restore_node_metrics(object())
    assert ex._node_metrics is previous and budget.usage()['control'] > 0
    original.close()
    assert budget.usage()['control'] == 0


@pytest.mark.parametrize('present', [False, True])
def test_stream_labels_use_actual_seal_validator_and_original_retained_port(present):
    from test_runtime_v3_c import bounds
    ex, budget = _metric_driver(object(), bounds())
    def source_binding(key, *, memory_admission):
        assert key == 'action-dataflow-sealed'
        memory_admission.admit_value({'observation_labels': {'map': 'Map'}})
        return {'observation_labels': {'map': 'Map'}} if present else None
    ex._action.context.journal = SimpleNamespace(source_binding=source_binding)
    labels = ex._load_observation_labels()
    assert labels is ex._observation_labels
    assert labels == ({'map': 'Map'} if present else None)
    if present:
        with pytest.raises(TypeError):
            labels['map'] = 'altered'
    labels = None
    ex._control_residency.close()
    assert ex._observation_labels is None and budget.usage()['control'] == 0


def test_constructor_failure_closes_both_real_service_owners(tmp_path, monkeypatch):
    acquired, closed = [], []
    make = driver.make_driver_services

    def services(*args, **kwargs):
        result = make(*args, **kwargs)
        acquired.append(result)
        close_journal = result.journal_service.close
        close_store = result.store.close

        def journal(**options):
            close_journal(**options)
            closed.append('journal')
            raise OSError('journal-close-notification')

        def store():
            close_store()
            closed.append('store')

        monkeypatch.setattr(result.journal_service, 'close', journal)
        monkeypatch.setattr(result.store, 'close', store)
        return result

    def broken_constructor(*args, **kwargs):
        raise ValueError('construction-failed')

    monkeypatch.setattr(driver, 'make_driver_services', services)
    monkeypatch.setattr(driver, 'DataflowExecution', broken_constructor)
    with pytest.raises(ValueError, match='construction-failed') as caught:
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(memory_bytes=256 << 20)):
            data.from_items([{'n': 1}]).take_all(max_rows=10, max_bytes=1024)
    assert closed == ['journal', 'store']
    assert acquired[0].journal_service.physically_stopped()
    assert acquired[0].store._writer_closed
    assert any('journal-close-notification' in note for note in caught.value.__notes__)


def test_prepare_failure_still_closes_independent_owners(tmp_path, monkeypatch):
    acquired, visited = [], []

    def fail(name):
        visited.append(name)
        raise OSError(name + '-failed')

    def prepare(execution):
        acquired.append(execution)
        execution._cancelled = True
        execution._drain_publication = lambda: fail('publication')
        execution._drain_storage_pause = lambda: fail('storage-pause')
        execution._fit = SimpleNamespace(
            drain_cancel=lambda deadline: fail('fit-drain'),
            release=lambda: visited.append('fit-release'))
        raise ValueError('prepare-failed')

    monkeypatch.setattr(driver.DataflowExecution, 'prepare', prepare)
    with pytest.raises(ValueError, match='prepare-failed') as caught:
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(memory_bytes=256 << 20)):
            data.from_items([{'n': 1}]).take_all(max_rows=10, max_bytes=1024)
    attempt = ['publication', 'storage-pause', 'fit-drain', 'fit-release']
    assert visited[:4] == attempt and len(visited) % 4 == 0
    assert all(visited[index:index + 4] == attempt for index in range(0, len(visited), 4))
    execution, = acquired
    assert execution.services.journal_service.physically_stopped()
    assert execution.services.store._writer_closed
    assert any('publication-failed' in note for note in caught.value.__notes__)
    assert any('storage-pause-failed' in note for note in caught.value.__notes__)
    assert any('fit-drain-failed' in note for note in caught.value.__notes__)


@pytest.mark.parametrize('reject', [False, True])
def test_real_write_replay_preflights_before_startup_and_parent_recovery(tmp_path, monkeypatch, reject):
    from demiflow.data.datasink import FileWriteTarget
    from demiflow.execution.outputs.write_operator import GraphWriteService
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator

    target = FileWriteTarget('json', str(tmp_path / 'result.json'))
    def execute():
        return data.range(2).write(target, mode='create').run()

    class InterruptedAfterWrite(Exception):
        pass

    with pytest.raises(InterruptedAfterWrite):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(memory_bytes=256 << 20)) as run:
            ref = run.ref
            execute()
            original = run.journal.execution_commits('action-1')
            raise InterruptedAfterWrite()
    written = (tmp_path / 'result.json').read_bytes()
    observed = []
    preflight, start = GraphWriteService.preflight_recovery, GraphWriteService.start
    recover = DataflowCheckpointCoordinator.recover

    def check(service):
        assert service.action.replaying
        observed.append('preflight')
        preflight(service)
        if reject:
            raise DataflowError('UNKNOWN_EFFECT', 'original write still unresolved')

    def startup(service):
        observed.append('startup')
        return start(service)

    def parent(coordinator, **kwargs):
        observed.append('parent-recovery')
        return recover(coordinator, **kwargs)

    monkeypatch.setattr(GraphWriteService, 'preflight_recovery', check)
    monkeypatch.setattr(GraphWriteService, 'start', startup)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', parent)
    if reject:
        with pytest.raises(DataflowError, match='original write still unresolved'):
            with RunContext.resume(ref) as run:
                execute()
        assert observed == ['preflight']
    else:
        with RunContext.resume(ref) as run:
            execute()
        assert observed == ['preflight', 'startup', 'parent-recovery']
    assert (tmp_path / 'result.json').read_bytes() == written
    assert run.journal.execution_commits('action-1') == original


@pytest.mark.parametrize(('entry', 'business_fails'), [
    ('prepare', True), ('graph', False), ('graph', True), ('stream', False), ('stream', True)])
def test_driver_metadata_uses_original_sdk_observer_once_after_close(monkeypatch, entry, business_fails):
    from demiflow.data.stats import ExecutionMetadata
    from demiflow.execution.action_driver import services, stream
    from demiflow.execution.journal import run_telemetry
    from demiflow.execution.seal import plan
    from demiflow.planning import dataflow_graph_adapter
    from test_module_15_metadata_projection import inputs
    from test_runtime_v3_c import make, bounds

    primary = ValueError('original-business') if business_fails else None
    request, execution, retired = inputs(failure=primary)
    request.source = SimpleNamespace(declaration={})
    request.action.context.execution = None
    request.action.replaying = False
    request.action.context.check_stop = lambda: None
    calls, received = [], []

    def observe(value):
        assert calls == ['close'] and retired == [True]
        assert type(value) is ExecutionMetadata
        received.append(value)
        raise OSError('original-sdk-observer')

    request.observe = observe
    execution.close = lambda: calls.append('close')
    execution.graph_result = lambda result: result
    result = SimpleNamespace(rows=3)
    def outcome():
        if primary is not None:
            raise primary
        return result
    handle = SimpleNamespace(execution=execution, close=execution.close, result=outcome,
        advance=lambda deadline: SimpleNamespace(state='succeeded'))
    policy, limits = make('RuntimePolicy'), bounds()
    monkeypatch.setattr(services, 'resolve_action_runtime', lambda request: (policy, limits))
    if entry == 'prepare':
        execution.prepare = outcome
        monkeypatch.setattr(services, 'admitted_worker_host', lambda request: SimpleNamespace(control=object()))
        monkeypatch.setattr(driver, 'make_driver_services', lambda *args, **kwargs: object())
        monkeypatch.setattr(driver, 'DataflowExecution', lambda *args, **kwargs: execution)
        invoke = lambda: driver.execute_action(request, policy=policy, bounds=limits)
    elif entry == 'graph':
        monkeypatch.setattr(driver, 'execute_action', lambda *args, **kwargs: handle)
        monkeypatch.setattr(dataflow_graph_adapter, 'graph_credit', lambda *args, **kwargs: object())
        monkeypatch.setattr(plan, 'validate_graph_replay', lambda *args: None)
        invoke = lambda: driver.run_graph_action(request, control_timeout_s=1)
    else:
        monkeypatch.setattr(stream, 'execute_action', lambda *args, **kwargs: handle)
        execution._load_observation_labels = lambda: None
        monkeypatch.setattr(run_telemetry, 'observe_stream_progress', lambda *args, **kwargs: 0)
        invoke = lambda: stream.run_stream_action(request)
    with pytest.raises(ValueError if business_fails else OSError) as caught:
        invoke()
    assert len(received) == 1 and received[0].rows_output == 3
    assert received[0].run_ref is request.action.context.ref
    if business_fails:
        assert caught.value is primary
        assert any('original-sdk-observer' in note for note in primary.__notes__)
    else:
        assert str(caught.value) == 'original-sdk-observer'


def test_control_poll_budget_is_global_and_rotates_between_workers():
    execution = driver_double()
    execution._bounds = SimpleNamespace(max_pending_events=3)
    execution._services = SimpleNamespace(journal_service=SimpleNamespace(poll_replies=lambda **kw: ()))
    execution._polled_events = deque()
    execution._control_residency = None
    execution._control_poll_rotation = 0
    execution._update_checkpoint_wait_clock = lambda: None
    execution._validate_event = lambda event: None
    seen = []
    execution._handle_event = lambda event: seen.append(event.allocation_id)

    def endpoint(allocation):
        def poll(*, max_events, deadline_ms):
            return tuple(SimpleNamespace(kind='data', allocation_id=allocation)
                         for _ in range(max_events))
        return SimpleNamespace(poll=poll, poll_received=poll)

    execution._endpoints = {key: endpoint(key) for key in ('one', 'two', 'three')}
    for key in execution._endpoints:
        processed, _ = execution._poll_control(time.monotonic() + 1, draining=True)
        assert processed == 3
        assert seen[-3:] == [key] * 3
    assert len(seen) == 9


@pytest.mark.parametrize('tracking', [False, True])
@pytest.mark.parametrize('unavailable', [False, True])
def test_progress_uses_sealed_counter_shape_and_aggregates_original_chunks(tracking, unavailable):
    # The real M15 sealed validator and graph observer consume every event.
    execution = driver_double()
    stage = SimpleNamespace(occurrences=('source', 'map'))
    endpoint = EndpointDouble(_assignment=SimpleNamespace(stages=(stage,), track_input_progress=tracking))
    execution._endpoints = {'allocation': endpoint}
    execution._scheduler = SimpleNamespace(leases={'allocation': SimpleNamespace(stage_id='stage')})
    execution._node_metrics = {}
    execution._chunk_metric_origins = {}
    execution._graph_finished = {}
    observations = []
    execution._checked = object()  # The retired checked observer has no API here.
    execution._unavailable_node_metric_bases = ({(occ, part)
        for occ in stage.occurrences for part in ('p0', 'p1')} if unavailable else set())
    execution._driver_diagnostics = SimpleNamespace(submit=lambda event, **kwargs: observations.append(event))
    execution._bounds = SimpleNamespace(max_control_bytes=1 << 20)
    execution._graph = SimpleNamespace(sources=('source',), nodes=tuple(
        SimpleNamespace(occurrence_id=occ, kernel=SimpleNamespace(configuration={'graph_observe': True}))
        for occ in stage.occurrences))
    execution._works, execution._phase_work_assignments = {}, {}

    def observe(work_id, epoch, partition, occurrence, rows, *, override=None):
        execution._works[work_id] = SimpleNamespace(work_id=work_id, partition_id=partition, chunk=object())
        execution._phase_work_assignments[work_id] = ('allocation', 'boot', epoch)
        metrics = dict(rows_output=rows)
        if tracking:
            metrics['rows_input'] = rows + 2
        if override is not None:
            metrics = override
        event = SimpleNamespace(kind='progress', allocation_id='allocation', boot_id='boot',
            work_id=work_id, assignment_epoch=epoch, payload={
                'occurrence_id': occurrence, 'partition_id': partition,
                'metrics': metrics, 'node_finished': True})
        execution._handle_event(event)

    for partition, counts in [('p0', (3, 7)), ('p1', (11, 13))]:
        for ordinal, count in enumerate(counts):
            for occurrence in stage.occurrences:
                for _ in range(2):  # Replayed cumulative observation adds no rows.
                    observe(partition + str(ordinal), ordinal + 1, partition, occurrence, count)
    assert execution._checkpoint_frontiers() == (34, {'map': 34})
    assert len(execution._graph_finished) == 4
    assert len(observations) == 16
    assert all(('rows_input' in event.payload['metrics']) is tracking for event in observations)
    assert bool(execution._unavailable_node_metric_bases) is unavailable
    assert execution._node_metrics[('map', 'p0')] == {
        'rows_input': 14 if tracking else None, 'rows_output': 10}

    # The old permissive rows_input=None wire shape cannot enter a deployment
    # that declared output-only counters; missing input fails a tracking one.
    bad = {'rows_output': 1} if tracking else {'rows_input': None, 'rows_output': 1}
    with pytest.raises(DataflowError) as malformed:
        observe('bad', 1, 'p0', 'map', 1, override=bad)
    assert malformed.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError, match='backwards'):
        observe('p01', 2, 'p0', 'map', 6)
    with pytest.raises(DataflowError, match='int63'):
        observe('next', 3, 'p0', 'map', 2**63 - 4)


def test_restored_metric_and_credit_frontiers_stay_on_original_control_hold():
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget

    execution = SimpleNamespace(_action=SimpleNamespace(action_id='action'), _polled_events=deque())
    for field in _RETAINED_FIELDS:
        setattr(execution, field, None if field == '_chunk_gc_cursor' else {})
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18)
    residency = DriverControlResidency(execution, budget)
    before = residency.retained_bytes()
    rows = {'work': {('occurrence', 'partition'): 19}}
    window = {'work': ('original-cut', {'channel': 2})}
    unavailable = {('occurrence', 'partition')}
    stops = {'allocation': ('boot', 2, 'fence', 'revision', 'work', 3, frozenset({'split'}))}
    residency.reserve_retained((rows, window, unavailable, stops))
    execution._restored_chunk_metric_rows = rows
    execution._restored_window_frontiers = window
    execution._unavailable_node_metric_bases = unavailable
    execution._terminal_stop_sources = stops
    assert residency.retained_bytes() > before
    assert residency._retained.size >= residency._base + residency.retained_bytes()
    residency.close()
    assert not rows and not window and not unavailable and not stops
    assert budget.usage()['control'] == 0


def test_graph_result_keeps_missing_and_unknown_historical_counts_unavailable():
    """The original 15/12 projections receive only a proved complete live base."""
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id

    execution = driver_double()
    stage = SimpleNamespace(stage_id='stage', occurrences=('node',), partitions=('p0', 'p1', 'p2'))
    execution._physical = SimpleNamespace(stages=(stage,), plan_id='plan')
    config = {'graph_observe': True, 'graph_result': {'ancestor': 'node', 'targets': {
        part: {'occurrence_id': 'node', 'partition_id': part} for part in stage.partitions}}}
    execution._graph = SimpleNamespace(dag_id='dag', nodes=(SimpleNamespace(
        occurrence_id='node', kernel=SimpleNamespace(configuration=config)),))
    execution._node_metrics = {('node', 'p0'): {'rows_output': 5}, ('node', 'p1'): {'rows_output': 8}}
    execution._unavailable_node_metric_bases = {('node', 'p0')}
    execution._graph_finished = {('node', part): 1 for part in stage.partitions}
    execution._restore_image = SimpleNamespace(schema='demiflow.dataflow_recovery_image.v7',
        cut=SimpleNamespace(final=True), completed_work={part: part for part in stage.partitions},
        contributions=tuple(SimpleNamespace(participant_id=compute_participant_id('stage', part),
            work_id=part, chunk=None, completion_ref=part) for part in stage.partitions))
    execution._request = SimpleNamespace(action=SimpleNamespace(replaying=False, action_id='action',
        context=SimpleNamespace(journal=SimpleNamespace(execution_commits=lambda action: ()))))
    execution._store, execution._bounds = None, None
    execution._observed_worker_count = 1
    result = execution.graph_result(SimpleNamespace(result_ref=None))
    assert result['egress_rows'] is None
    assert result['target_rows'] == {'p0': None, 'p1': 8, 'p2': None}


def _completed_whole_fixture():
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import ArtifactRef, PhysicalDataflow, ResidencyPlan
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_x import make_bounds
    from test_whole_channel_completion import _stage, _completion

    bounds = make_bounds()
    policy, _ = resolve_runtime_policy({}, {}, provider='local')
    physical = PhysicalDataflow(schema='demiflow.physical_dataflow.v3', dag_id=identity('dag'),
        plan_id=identity('plan'), plan_revision=1, stages=(_stage('p1'),), exchanges=(),
        residency=ResidencyPlan((), 0, 0, 0), scopes=(), sources=(), splits=(), policy=policy,
        bounds=bounds, recovery='checkpoint', limitations=(),
        constants_ref=ArtifactRef(identity('constants'), 2, 'store', 'constants', 'application/json'))
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    return _completion(physical, {}), physical


@pytest.mark.parametrize('schema', ['demiflow.dataflow_recovery_image.v5', 'demiflow.dataflow_recovery_image.v7'])
def test_completed_channel_restore_consumes_original_whole_work_in_new_image(schema):
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.recovery_contract import identity
    value, physical = _completed_whole_fixture()
    bounds = physical.bounds
    raw = encode_wire(value, type_name='WorkCompletion', bounds=bounds)
    ref = ArtifactRef(identity('original-completion'), len(raw), 'store', 'completion',
        'application/vnd.demiflow.work_completion.v1')
    reads = []

    def read(original, *, max_bytes):
        assert original == ref and len(raw) <= max_bytes
        reads.append(original)
        return iter((raw,))

    execution = driver_double()
    execution._bounds, execution._store = bounds, SimpleNamespace(read=read)
    execution._control_residency = None
    execution._physical = physical
    execution._graph = SimpleNamespace(nodes=())
    execution._exchange = SimpleNamespace()
    execution._completed_frontier_coordinates = {}
    # This is the coordinator's authenticated image boundary, not a v7 codec
    # test: the exact newer 13/16 providers are combined in the root candidate.
    execution._restore_image = SimpleNamespace(schema=schema,
        completed_work={value.work_id: ref}, contributions=(), material_roots=())
    execution._restore_completed_channels()
    assert reads == [ref]
    assert execution._completed_frontier_coordinates[value.work_id] == (ref, value.stage_id, value.partition_id)
    execution._restore_image.completed_work = {identity('other-work'): ref}
    with pytest.raises(DataflowError, match='original acknowledged work'):
        execution._restore_completed_channels()


def test_whole_completion_can_share_original_pending_map_with_inline_chunk(schema='demiflow.work_completion.v4'):
    from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.recovery_contract import identity
    from dataclasses import replace
    value, physical = _completed_whole_fixture()
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    boundary = ArtifactRef(identity('completed-boundary'), 1, 'store', 'boundary', COMPLETED_BOUNDARY_MEDIA)
    value = replace(value, schema=schema, source_window_usage=(),
        work_satisfactions=(), boundary_ref=boundary)
    bounds = physical.bounds
    work = PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id,
        value.partition_id, (), ())
    raw = encode_wire(value, type_name='WorkCompletion', bounds=bounds)
    ref = ArtifactRef(identity('completion'), len(raw), 'store', 'completion',
        'application/x-demiflow-work-completion-v1')
    holds, accepted = [], []

    def retain(original, *, owner):
        holds.append((original, owner))
        return SimpleNamespace(present=True, charged_bytes=0)

    from test_runtime_v3_c import make
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    execution = driver_double()
    for field in _RETAINED_FIELDS:
        setattr(execution, field, None if field in ('_chunk_gc_cursor', '_observation_labels', '_terminal_satisfaction') else {})
    execution._polled_events = deque()
    execution._bounds = bounds
    execution._works = {work.work_id: work}
    execution._chunk_domains = {}
    execution._phase_work_assignments = {work.work_id: (value.allocation_id, value.boot_id, value.assignment_epoch)}
    execution._done, execution._idle = {value.allocation_id}, set()
    inline = {'ref': identity('original-inline-completion')}
    execution._pending_completions = {'original-other-domain': inline}
    execution._run_id, execution._attempt, execution._fence = lambda: value.run_id, lambda: value.attempt, lambda: value.fence
    execution._action = SimpleNamespace(action_id=value.action_id)
    execution._physical = physical
    execution._endpoints = {value.allocation_id: EndpointDouble(_assignment=SimpleNamespace(source_splits=()))}
    execution._store = SimpleNamespace(read=lambda original, **kw: iter((raw,)), retain_closure=retain)
    execution._cut = None
    execution._send_completion_accepted = accepted.append
    stage = physical.stages[0]
    execution._graph = make('DataflowGraph', action_id=value.action_id, dag_id=physical.dag_id,
        nodes=(make('GraphNode', occurrence_id=stage.occurrences[0], kind='transform',
                    kernel=make('KernelSpec', kind='map', state='none')),), sources=(), edges=(), value_edges=())
    budget = ControlBudget(capacity_bytes=16 << 20, completion_bytes=8 << 20, ingress_bytes=1 << 20)
    residency = execution._control_residency = DriverControlResidency(execution, budget)
    lease = SimpleNamespace(allocation_id=value.allocation_id, boot_id=value.boot_id)
    residency.reserve_completion(work, lease, graph=execution._graph, physical=physical, stage=stage)
    residency.bind_completion(work, owner=execution._phase_work_assignments[work.work_id])
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='work_finished',
        work_id=work.work_id, allocation_id=value.allocation_id, boot_id=value.boot_id,
        assignment_epoch=value.assignment_epoch, payload_ref=ref, payload=None)
    assert residency.admit_event(event)
    execution._accept_work_completion(event)
    execution._accept_work_completion(event)
    assert execution._pending_completions['original-other-domain'] is inline
    assert execution._pending_completions[work.work_id]['completion'] == value
    assert len(holds) == 1 and holds[0][0] == ref
    assert accepted == [work.work_id, work.work_id]

    residency.finish_event(event)
    residency.close()
    assert not any(budget.usage().values())


def test_late_completion_after_actual_release_does_not_reenter_source_grants_or_worker():
    execution = driver_double()
    execution._capture_round = None
    execution._pending_completions = {'original-work': {'released': True}}
    execution._seal_completed_source_window = lambda completion: pytest.fail(
        'An already released completion must not seal its retired source grant again')
    # No current endpoint belongs to this released work; it may now serve a
    # different assignment. The adopted release already proves receipt.
    execution._endpoints = {}
    execution._send_completion_accepted('original-work')


def test_unknown_exit_retains_original_endpoints_and_control_service():
    execution = driver_double()
    endpoint = object()
    execution._endpoints = {'original-allocation': endpoint}
    execution._channels = None
    execution._terminal = None
    blocked, gc_requests = [], []
    execution._bounds = object()
    execution._action = SimpleNamespace(context=SimpleNamespace(
        register_cleanup_blocker=lambda action, **kw: blocked.append((action, kw)),
        request_material_gc=gc_requests.append))
    # Closing a live owner must not even require accessing journal/store close.
    execution._services = SimpleNamespace()
    with pytest.raises(DataflowError) as caught:
        execution._close_owned_handles(physical_closed=False, deadline_ms=1)
    assert caught.value.code == 'UNKNOWN_EFFECT'
    assert execution._endpoints == {'original-allocation': endpoint}
    assert blocked[0][0] is execution._action and blocked[0][1]['owner'] is execution
    assert blocked[0][1]['retry'] == execution.close
    assert gc_requests == [execution._bounds]


@pytest.mark.parametrize('operation', ['cancel', 'drain_cancel', 'release'])
def test_fit_cleanup_attempts_all_original_controls(operation):
    fit = object.__new__(FitDependencies)
    visited = []

    def stop(name):
        visited.append(name)
        raise OSError(name)

    fit.controls = {key: SimpleNamespace(cancel=lambda key=key: stop(key),
        release_active=lambda key=key: stop(key)) for key in ('first', 'second')}
    fit.results = dict.fromkeys(fit.controls)
    args = (time.monotonic() + 1,) if operation == 'drain_cancel' else ()
    with pytest.raises(OSError, match='first') as caught:
        getattr(fit, operation)(*args)
    assert visited == ['first', 'second']
    assert any('second' in note for note in caught.value.__notes__)



@pytest.mark.parametrize('operation', ['cancel', 'drain_cancel', 'release'])
@pytest.mark.parametrize('broken_diagnostic', ['format', 'note'])
def test_fit_cleanup_diagnostics_cannot_skip_original_owner(operation, broken_diagnostic):
    class Unprintable(OSError):
        def __str__(self):
            raise RuntimeError('secondary error formatting failed')

    class Unnotable(OSError):
        def add_note(self, note):
            raise RuntimeError('primary error annotation failed')

    first = Unnotable('first') if broken_diagnostic == 'note' else OSError('first')
    second = Unprintable() if broken_diagnostic == 'format' else OSError('second')
    visited = []
    fit = object.__new__(FitDependencies)
    def stop(key):
        visited.append(key)
        if key == 'first':
            raise first
        if key == 'second':
            raise second
        return True
    fit.controls = {key: SimpleNamespace(cancel=lambda key=key: stop(key),
        release_active=lambda key=key: stop(key)) for key in ('first', 'second', 'last')}
    fit.results = dict.fromkeys(fit.controls)
    args = (time.monotonic() + 1,) if operation == 'drain_cancel' else ()
    with pytest.raises(OSError) as caught:
        getattr(fit, operation)(*args)
    assert caught.value is first
    assert visited == ['first', 'second', 'last']
    assert tuple(fit.controls) == ('first', 'second', 'last')


def test_service_assembly_cleanup_keeps_primary_and_closes_store_when_error_cannot_format(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import services

    class Unprintable(OSError):
        def __str__(self):
            raise RuntimeError('cleanup formatting failed')

    primary = ValueError('service assembly failed after acquiring both owners')
    acquired, closed = [], []
    factory = services.DriverJournalService
    def make_journal(*args, **kwargs):
        control = factory(*args, **kwargs)
        acquired.append((control, kwargs['store']))
        close_control, close_store = control.close, kwargs['store'].close
        def close_journal(**options):
            close_control(**options)
            closed.append('journal')
            raise Unprintable()
        def close_artifacts():
            close_store()
            closed.append('store')
        monkeypatch.setattr(control, 'close', close_journal)
        monkeypatch.setattr(kwargs['store'], 'close', close_artifacts)
        return control
    def reject_services(**kwargs):
        raise primary
    monkeypatch.setattr(services, 'DriverJournalService', make_journal)
    monkeypatch.setattr(services, 'DriverServices', reject_services)
    with pytest.raises(ValueError) as caught:
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(memory_bytes=256 << 20)):
            data.range(1).take_all(max_rows=1, max_bytes=4096)
    assert caught.value is primary
    assert closed == ['journal', 'store']
    control, store = acquired.pop()
    assert not acquired and control.physically_stopped() and store._writer_closed


@pytest.mark.parametrize('failed_kind', ['checkpoint_storage_pause', 'checkpoint_storage_resume'])
def test_storage_pause_failure_still_resumes_independent_original_owners(failed_kind):
    from demiflow.execution.action_driver.checkpoint_storage import StoragePauseRound

    pause = object.__new__(StoragePauseRound)
    pause.pause_id = 'a' * 64
    pause.deadline = time.monotonic() + 10
    pause.generation = {'revision': 1, 'confirmed_commit_id': 'b' * 64}
    pause.commands = {key: dict(kind='checkpoint_storage_pause', pause_id=pause.pause_id,
        work_id=None, assignment_epoch=None, expected_revision=1,
        confirmed_commit_id='b' * 64, deadline_ms=10000) for key in ('first', 'second', 'last')}
    pause.sent = set() if failed_kind == 'checkpoint_storage_pause' else set(pause.commands)
    pause.resume_sent, pause.quiesced, pause.resumed = set(), set(), set()
    pause.resume_commands = None
    pause.driver_started = pause.driver_quiesced = pause.driver_resumed = False
    pause.resuming, pause.complete, pause.invalidated = True, False, False
    pause.failure = pause.result = None
    first = OSError('original first sender is unknown')
    second = OSError('original second sender is unknown')
    failures = {'first': first, 'second': second}
    calls, driver_facts = [], []
    def send(key, command):
        calls.append((key, command))
        if command['kind'] == failed_kind and key in failures:
            raise failures[key]
    def store_pause(pause_id):
        assert pause_id == pause.pause_id
        driver_facts.append('paused')
        return {'original': 'pause'}
    def store_resume(pause_id):
        assert pause_id == pause.pause_id
        driver_facts.append('resumed')
        return {'original': 'resume'}
    def record(fence, action, **kwargs):
        assert kwargs['facts'] == {'original': 'resume'}
        assert kwargs['pause_id'] == pause.pause_id
        driver_facts.append('recorded')
    pause.execution = SimpleNamespace(_endpoints={key: SimpleNamespace(
        request_checkpoint_storage=lambda command, key=key: send(key, command)) for key in pause.commands},
        _store=SimpleNamespace(pause_checkpoint_storage=store_pause, resume_checkpoint_storage=store_resume),
        _action=SimpleNamespace(action_id='action', context=SimpleNamespace(journal=SimpleNamespace(
            end_checkpoint_storage_pause=record))), _fence=lambda: 'fence', _bounds=object())
    with pytest.raises(OSError) as caught:
        pause.advance()
    assert caught.value is first and pause.failure is first
    assert [key for key, command in calls if command['kind'] == failed_kind] == ['first', 'second', 'last']
    assert {key for key, command in calls if command['kind'] == 'checkpoint_storage_resume'} == set(pause.commands)
    assert driver_facts == ['paused', 'resumed', 'recorded']
    assert pause.driver_resumed and not pause.complete
    assert not pause.resumed  # A successful send is not a physical resume receipt.
    assert set(pause.commands) == {'first', 'second', 'last'}
    failures.clear()
    previous = len(calls)
    pause.advance()
    assert [key for key, _ in calls[previous:]] == ['first', 'second']
    assert not pause.complete and pause.failure is first
    assert driver_facts == ['paused', 'resumed', 'recorded']

@pytest.mark.parametrize('failed_step', ['physical_pause', 'record_pause'])
def test_storage_driver_pause_failure_still_resumes_original_workers(failed_step, monkeypatch):
    from demiflow.execution.action_driver.checkpoint_storage import StoragePauseRound
    from demiflow.execution.storage import gc

    pause = object.__new__(StoragePauseRound)
    pause.pause_id, pause.deadline = 'a' * 64, time.monotonic() + 10
    pause.commands = {key: dict(kind='checkpoint_storage_pause', pause_id=pause.pause_id,
        deadline_ms=10000) for key in ('first', 'last')}
    pause.sent = set(pause.commands)
    pause.quiesced = set(pause.commands)
    pause.resume_sent, pause.resumed = set(), set()
    pause.resume_commands = None
    pause.driver_started = pause.driver_quiesced = pause.driver_resumed = False
    pause.resuming = pause.complete = pause.invalidated = False
    pause.failure = pause.result = None
    calls, resumes = [], []
    failure = OSError('driver pause did not settle')
    pause_fact, resume_fact = object(), object()
    def physical_pause(pause_id):
        assert pause_id == pause.pause_id
        calls.append('physical_pause')
        if failed_step == 'physical_pause':
            raise failure
        return pause_fact
    def record_pause(*args, **kwargs):
        assert kwargs['facts'] is pause_fact
        calls.append('record_pause')
        raise failure
    def physical_resume(pause_id):
        assert pause_id == pause.pause_id
        calls.append('physical_resume')
        return resume_fact
    def record_resume(*args, **kwargs):
        assert kwargs['facts'] is resume_fact and kwargs['pause_id'] == pause.pause_id
        calls.append('record_resume')
    pause.execution = SimpleNamespace(_endpoints={key: SimpleNamespace(
        request_checkpoint_storage=lambda command, key=key: resumes.append((key, command)))
        for key in pause.commands}, _store=SimpleNamespace(
            pause_checkpoint_storage=physical_pause, resume_checkpoint_storage=physical_resume),
        _action=SimpleNamespace(action_id='action', context=SimpleNamespace(journal=SimpleNamespace(
            record_checkpoint_storage_pause=record_pause, end_checkpoint_storage_pause=record_resume))),
        _fence=lambda: 'fence', _bounds=object())
    monkeypatch.setattr(gc, 'collect_retired_checkpoint_material',
        lambda *a, **k: pytest.fail('Failed quiescence must never authorize collection'))
    pause.advance()
    assert [key for key, _ in resumes] == list(pause.commands)
    assert all(command['kind'] == 'checkpoint_storage_resume' for _, command in resumes)
    assert calls == ['physical_pause'] + (['record_pause'] if failed_step == 'record_pause' else []) + [
        'physical_resume', 'record_resume']
    assert pause.failure is failure and pause.resuming and pause.driver_resumed
    assert not pause.complete and not pause.resumed
    assert set(pause.commands) == {'first', 'last'}


@pytest.mark.parametrize('failed_kind,take_met', [
    ('pause', False), ('pause', True), ('satisfy', True),
    ('execution_stop', True), ('fit_stop', True), ('ready_stop', True), ('model_stop', True),
    (None, False), (None, True)])
def test_terminal_stop_attempts_all_original_owners_without_inventing_completion(monkeypatch, failed_kind, take_met):
    from demiflow.execution.action_driver import work_satisfaction
    monkeypatch.setattr(work_satisfaction, 'request_terminal_frontier',
        lambda ex, endpoint, work, epoch: endpoint.send_business({'kind': 'request_work_frontier'}))
    if failed_kind == 'satisfy':
        failed_kind = 'request_work_frontier'
    execution = driver_double()
    calls, held = [], []
    first, second = OSError('first send outcome unknown'), OSError('second send outcome unknown')
    execution._terminal = SimpleNamespace(publication_progress=lambda: ('last-work', 3))
    execution._control_residency = SimpleNamespace(finish_control_step=lambda:None, reserve_retained=held.append)
    execution._chunk_domains = {}
    execution._stopping, execution._state = False, 'running'
    execution._action = SimpleNamespace(action_id='action', context=SimpleNamespace(limits={'cancel_grace_s': 2}))
    execution._start_checkpoint_deadline = lambda: calls.append('deadline')
    execution._limit, execution._terminal_seen = (3 if take_met else None), 3
    execution._terminal_stop_sources = {}
    execution._physical = SimpleNamespace(plan_revision='revision')
    execution._attempt, execution._fence = lambda: 2, lambda: 'fence'
    def stop_admission(kind):
        calls.append(('action', kind))
        if kind == failed_kind:
            raise first
    execution._services = SimpleNamespace(execution_shares=SimpleNamespace(
        stop_action=lambda action: stop_admission('execution_stop') if action == 'action' else pytest.fail('wrong action')),
        journal_service=SimpleNamespace(stop_model_admission=lambda reason:
            stop_admission('model_stop') if reason == 'cooperative:terminal_satisfied' else pytest.fail('wrong reason')))
    execution._fit = SimpleNamespace(cancel=lambda: stop_admission('fit_stop'))
    def send(key, command):
        # The original permission must survive an ambiguous send, without
        # deriving any acknowledgement or next-work authority from it.
        assert key in execution._terminal_stop_sources
        calls.append((key, command['kind']))
        if command['kind'] == failed_kind and key != 'last':
            raise first if key == 'first' else second
    workers = {key: EndpointDouble(_allocation_id=key, _boot_id=key + '-boot',
        _work_binding=(key + '-work', 4),
        send_business=lambda command, key=key: send(key, command)) for key in ('first', 'second', 'last')}
    execution._scheduler = SimpleNamespace(leases={key: SimpleNamespace(boot_id=key + '-boot') for key in workers},
        cancel_ready=lambda: stop_admission('ready_stop'))
    execution._current_work_endpoints = lambda: workers
    execution._completed_allocations = lambda endpoints: set()
    execution._current_work = lambda endpoint: SimpleNamespace(work_id=endpoint._work_binding[0], source_split_ids=('split',))
    if failed_kind is None:
        execution.satisfy_terminal()
    else:
        with pytest.raises(OSError) as caught:
            execution.satisfy_terminal()
        assert caught.value is first
    assert execution._stopping and execution._state == 'running'
    assert execution._terminal_stop_progress == {'work_id': 'last-work', 'consumed_rows': 3}
    assert held[0] == execution._terminal_stop_progress and not execution._idle
    assert held[1:] == [(key, execution._terminal_stop_sources[key]) for key in workers]
    assert calls[1:5] == [('action', 'ready_stop'), ('action', 'model_stop'),
                         ('action', 'execution_stop'), ('action', 'fit_stop')]
    assert [(key, kind) for key, kind in calls[1:] if kind == 'pause'] == [(key, 'pause') for key in workers]
    if take_met:
        assert ('last', 'request_work_frontier') in calls
    else:
        assert all(kind != 'request_work_frontier' for _, kind in calls[1:])
    assert execution._terminal_stop_sources == {key: (key + '-boot', 2, 'fence', 'revision',
        key + '-work', 4, frozenset({'split'})) for key in workers}
    original_calls = list(calls)
    execution.satisfy_terminal()
    assert calls == original_calls


@pytest.mark.parametrize('stopping,cancelled', [(True, False), (False, True)])
def test_stopped_action_cannot_restart_waiting_fit_or_launch_a_new_phase(stopping, cancelled):
    execution = driver_double()
    execution._stopping, execution._cancelled = stopping, cancelled
    execution._waiting_for_fit = True
    execution._fit = SimpleNamespace(ready=lambda *a, **k: pytest.fail('Stopped action cannot admit training'))
    execution._launch_phase()
    execution._resume_workers()
    execution._resume_workers(publishing=True)
    assert execution._waiting_for_fit  # The waiting dependency was not completed.


def test_cancelled_pump_still_advances_terminal_release_receipts():
    execution = driver_double()
    released = []
    execution._closed, execution._started, execution._cancelled = False, True, True
    execution._confirmed_rows = 5
    execution._completed_save = None
    execution._terminal = SimpleNamespace(drain_releases=lambda: released.append('actual-release'))
    status = execution._pump_once(deadline_ms=1)
    assert status.state == 'cancelled'
    assert released == ['actual-release']


def test_publication_drain_waits_for_actual_exit_after_other_cleanup_errors():
    execution = driver_double()
    execution._publication_future = object()
    execution._completed_save = None
    execution._current_work_endpoints = lambda: {}
    execution._completed_allocations = lambda workers: set()
    progress = []

    def release():
        progress.append('release')
        raise OSError('release-notification-failed')

    def control(*args, **kwargs):
        progress.append('control')
        raise RuntimeError('control-failed')

    def publication():
        progress.append('publication')
        if progress.count('publication') == 2:
            execution._publication_future = None

    execution._terminal = SimpleNamespace(drain_releases=release)
    execution._poll_control, execution._poll_publication = control, publication
    execution._renew_workers = lambda: None
    with pytest.raises(OSError, match='release-notification-failed') as caught:
        execution._drain_publication()
    assert execution._publication_future is None
    assert progress == ['release', 'control', 'publication'] * 2
    assert len(caught.value.__notes__) == 1
    assert 'control-failed' in caught.value.__notes__[0]


@pytest.mark.parametrize('changed', ['work_id', 'assignment_epoch', None])
def test_terminal_stop_authority_cannot_cross_reused_worker_work(changed):
    execution = driver_double()
    event = SimpleNamespace(allocation_id='allocation', boot_id='boot', attempt=2,
        fence='fence', plan_revision='revision', work_id='original-work', assignment_epoch=3)
    execution._terminal_stop_sources = {'allocation':
        ('boot', 2, 'fence', 'revision', 'original-work', 3, frozenset({'split'}))}
    if changed is not None:
        setattr(event, changed, 'other-work' if changed == 'work_id' else 4)
    assert execution._terminal_stop_authorized(event, 'split') == (changed is None)


def test_demand_proof_is_bounded_across_deep_shared_subgraphs():
    execution = driver_double()
    # A deep chain of diamonds used to recurse exponentially before proving
    # the only actual terminal-satisfied edge, or hit Python's stack bound.
    edges = []
    for n in range(1100):
        for side in ('left', 'right'):
            edges.extend((SimpleNamespace(edge_id=f'{n}-{side}-out', producer=str(n), consumer=f'{n}-{side}'),
                SimpleNamespace(edge_id=f'{n}-{side}-in', producer=f'{n}-{side}', consumer=str(n + 1))))
    edges.append(SimpleNamespace(edge_id='satisfied', producer='1100', consumer='terminal'))
    execution._graph = SimpleNamespace(edges=edges)
    execution._physical = SimpleNamespace(stages=(), exchanges=[
        SimpleNamespace(edge_id=edge.edge_id, consumer_partitions=('p',)) for edge in edges])
    checked = []

    def satisfied(edge_id, partitions):
        checked.append(edge_id)
        return edge_id == 'satisfied'

    execution._exchange = SimpleNamespace(consumers_satisfied=satisfied)
    assert execution._source_demand_satisfied('0')
    assert len(checked) == len(edges)
    assert not execution._source_demand_satisfied('terminal')


@pytest.mark.parametrize('failed_lane', ['retained', 'auxiliary'])
def test_close_retries_control_hold_after_physical_exit_without_restarting_cleanup(monkeypatch, failed_lane):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget

    execution = driver_double()
    execution._action = SimpleNamespace(action_id='original-action')
    execution._polled_events = deque()
    for field in _RETAINED_FIELDS:
        setattr(execution, field, None if field == '_chunk_gc_cursor' else {})
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18, optional_bytes=0)
    residency = DriverControlResidency(execution, budget)
    auxiliary = [residency.acquire(size, lane='control') for size in (128, 256)]
    residency._auxiliary.update((id(hold), hold) for hold in auxiliary)
    failed = residency._retained if failed_lane == 'retained' else auxiliary[0]
    attempts, release = [], budget.release

    def fail_original_hold_once(hold):
        attempts.append(hold)
        if hold is failed and attempts.count(failed) == 1:
            raise OSError('control-release-incomplete')
        release(hold)

    monkeypatch.setattr(budget, 'release', fail_original_hold_once)
    execution._control_physically_closed = execution._control_observations_delivered = True
    execution._control_residency = residency
    execution._cleanup_registered = False
    service = SimpleNamespace(_control_ingress=residency)
    def unbind(original):
        assert original is residency and budget.usage()['control'] == 0
        service._control_ingress = None
    service.unbind_control_ingress = unbind
    execution._services = SimpleNamespace(journal_service=service)
    before = budget.usage()['control']
    assert before > 0
    with pytest.raises(OSError, match='control-release-incomplete'):
        execution.close()
    assert execution._control_residency is residency
    assert execution._services.journal_service._control_ingress is residency
    assert budget.usage()['control'] == failed.size
    assert not failed.released
    assert all(hold.released for hold in (*auxiliary, residency._retained) if hold is not failed)
    execution.close()
    assert attempts.count(failed) == 2
    assert budget.usage()['control'] == 0 and residency._retained.released
    assert execution._control_residency is None
    assert execution._services.journal_service._control_ingress is None
    count = len(attempts)
    execution.close()
    assert len(attempts) == count


@pytest.mark.parametrize('kind', ['event', 'frame'])
def test_received_control_retirement_retains_original_owner_until_release_succeeds(monkeypatch, kind):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget

    execution = SimpleNamespace(_action=SimpleNamespace(action_id='action'), _polled_events=deque())
    for field in _RETAINED_FIELDS:
        setattr(execution, field, None if field == '_chunk_gc_cursor' else {})
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18, ingress_bytes=1 << 18)
    residency = DriverControlResidency(execution, budget)
    value, hold = SimpleNamespace(work_id=None), residency.acquire(1024)
    owners = residency._events if kind == 'event' else residency._frames
    owners[id(value)] = hold
    residency._received_values[id(hold)] = value
    operation = residency.discard_event if kind == 'event' else residency.finish_frame
    release = budget.release
    failure = OSError('original control hold release failed')
    attempts = []
    def fail_once(candidate):
        attempts.append(candidate)
        if candidate is hold and attempts.count(hold) == 1:
            raise failure
        release(candidate)
    monkeypatch.setattr(budget, 'release', fail_once)
    before = budget.usage()['ingress']
    with pytest.raises(OSError) as caught:
        operation(value)
    assert caught.value is failure and not hold.released
    assert owners[id(value)] is hold and residency._received_values[id(hold)] is value
    assert budget.usage()['ingress'] == before
    operation(value)
    assert hold.released and id(value) not in owners and id(hold) not in residency._received_values
    assert budget.usage()['ingress'] == 0
    residency.close()


@pytest.mark.parametrize('present', [False, True])
def test_control_retirement_drops_immutable_gc_cursor_and_returns_original_hold(present):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.storage.gc import ChunkGCCursor

    ex = SimpleNamespace(_action=SimpleNamespace(action_id='original-action'), _polled_events=deque())
    for field in _RETAINED_FIELDS:
        setattr(ex, field, None if field == '_chunk_gc_cursor' else {})
    original = ChunkGCCursor(after=('store', 'a' * 64), scope_after='scope') if present else None
    ex._chunk_gc_cursor = original
    budget = ControlBudget(capacity_bytes=65536, completion_bytes=8192)
    residency = DriverControlResidency(ex, budget)
    assert budget.usage()['control'] > 0
    residency.close()
    assert ex._chunk_gc_cursor is None and budget.usage()['control'] == 0
    if original is not None:
        assert original.scope_after == 'scope' and original.after == ('store', 'a' * 64)
    residency.close()


def test_drained_control_reader_releases_siblings_but_keeps_failed_original_holds(monkeypatch):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget

    execution = SimpleNamespace(_action=SimpleNamespace(action_id='action'), _polled_events=deque())
    for field in _RETAINED_FIELDS:
        setattr(execution, field, None if field == '_chunk_gc_cursor' else {})
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18, ingress_bytes=1 << 18)
    residency = DriverControlResidency(execution, budget)
    endpoint = object()
    admission = residency.frame_admission(endpoint)
    admission.decode_host(b'first', lambda raw: None)
    admission.decode_host(b'last', lambda raw: None)
    assert admission.before_read(0, 64)
    first, last = admission._host_holds
    raw = residency._raw[id(endpoint)]
    release, attempts = budget.release, []
    primary = OSError('first owner not released')
    class Unprintable(OSError):
        def __str__(self):
            raise RuntimeError('diagnostic cannot replace primary')
    def fail_once(hold):
        attempts.append(hold)
        if attempts.count(hold) == 1:
            if hold is first:
                raise primary
            if hold is raw:
                raise Unprintable()
        release(hold)
    monkeypatch.setattr(budget, 'release', fail_once)
    with pytest.raises(OSError) as caught:
        admission.drained(0)
    assert caught.value is primary and attempts == [first, last, raw]
    assert admission._host_holds == [first] and residency._auxiliary == {id(first): first}
    assert residency._raw[id(endpoint)] is raw and residency._received_values[id(raw)] is endpoint
    assert not first.released and not raw.released and last.released
    assert budget.usage()['ingress'] == first.size + raw.size
    admission.drained(0)
    assert not admission._host_holds and not residency._auxiliary and not residency._raw
    assert not residency._received_values and budget.usage()['ingress'] == 0
    residency.close()


def test_business_error_keeps_nested_cleanup_failures():
    business = ValueError('business')
    cleanup = OSError('first-owner')
    driver._retain_cleanup_error(cleanup, RuntimeError('second-owner'))
    driver._retain_cleanup_error(business, cleanup)
    assert any('first-owner' in note for note in business.__notes__)
    assert any('second-owner' in note for note in business.__notes__)


def test_worker_failure_survives_model_stop_and_publication_cleanup():
    from demiflow.execution.contracts.dataflow_failures import failure_payload
    from demiflow.execution.contracts.control_errors import COOPERATIVE_FAILURE_STOP_REASON

    execution = driver_double()
    execution._endpoints = {'allocation': object()}
    execution._scheduler = SimpleNamespace(leases={'allocation': object()})
    execution._publication_future, execution._completed_save = object(), None
    attempts = []

    def stop(reason):
        attempts.append(('stop', reason))
        raise OSError('model-stop-failed')

    def drain():
        attempts.append(('publication', None))
        execution._publication_future = None
        failure = RuntimeError('publication-cleanup-failed')
        failure.add_note('original writer cleanup retained')
        raise failure

    execution._services = SimpleNamespace(journal_service=SimpleNamespace(stop_model_admission=stop))
    execution._drain_publication = drain
    event = SimpleNamespace(kind='failure', allocation_id='allocation',
        payload=failure_payload(ValueError('original worker failure')))
    execution._pump_once = lambda **kwargs: execution._handle_event(event)
    with pytest.raises(ValueError, match='original worker failure') as caught:
        execution.pump(deadline_ms=1)
    assert execution._failure is caught.value and execution._state == 'failed'
    assert attempts == [('stop', COOPERATIVE_FAILURE_STOP_REASON), ('publication', None)]
    assert execution._publication_future is None
    assert any('model-stop-failed' in note for note in caught.value.__notes__)
    assert any('publication-cleanup-failed' in note for note in caught.value.__notes__)
    assert 'original writer cleanup retained' in caught.value.__notes__


def _whole_driver(stages, exchanges=()):
    execution = driver_double()
    execution._action = SimpleNamespace(action_id='action')
    execution._graph = SimpleNamespace(sources=())
    execution._node_metrics = {}
    execution._control_residency = SimpleNamespace(finish_control_step=lambda:None, reserve_retained=lambda value, **kwargs: None)
    execution._physical = SimpleNamespace(stages=tuple(stages), splits=(),
        exchanges=tuple(exchanges), plan_revision=1, chunk_policies={}, native_call_schema=None)
    execution._restore_image = None
    execution._track_input_progress = False
    execution._whole_pending = {part: stage.stage_id for stage in stages for part in stage.partitions}
    execution._chunk_domains = {}
    execution._exchange = SimpleNamespace(finite_seals={}, whole_input_refs=lambda work, **kwargs: ())
    execution._checkpoint = SimpleNamespace(validate_whole_work_inputs=lambda work, **kwargs: work)
    execution._works = {}
    execution._endpoints = {}
    execution._stopping = False
    execution._cancelled = execution._publication_stopping = False
    execution._phase_work_assignments = {}
    execution._pending_completions = {}
    for stage in stages:
        for ordinal in range(stage.replica_target):
            execution._endpoints[(stage.stage_id, ordinal)] = EndpointDouble(
                _activated=True, _work_binding=None, _lease=SimpleNamespace(stage_id=stage.stage_id, partition_ids=stage.partitions))
    return execution


def _whole_stage(name, count, replicas):
    return SimpleNamespace(stage_id=name, partitions=tuple(name + str(i) for i in range(count)),
        occurrences=(name,), replica_target=replicas, replica_max=count,
        resident_bytes=1024, profile=SimpleNamespace(requests={'memory_bytes': 1024}))



def _source_window_driver(authority, action):
    from test_module_07_source_window import assigned
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    scheduler, _, lease, work, binding = assigned(authority, action)
    execution = driver_double()
    execution._observation_rows = 0
    execution._track_input_progress = False
    for field in _RETAINED_FIELDS:
        setattr(execution, field, None if field == '_chunk_gc_cursor' else {})
    execution._polled_events = []
    execution._action = SimpleNamespace(action_id=action,
        context=SimpleNamespace(ref=SimpleNamespace(run_id='run'), attempt=1, fence='fence'))
    execution._physical, execution._bounds = scheduler._physical, authority._bounds
    execution._policy = SimpleNamespace(checkpoint_rows=2)
    execution._services = SimpleNamespace(execution_shares=authority)
    execution._control_residency = DriverControlResidency(execution,
        ControlBudget(capacity_bytes=65536, completion_bytes=8192))
    sent = []
    endpoint = EndpointDouble(_allocation_id=lease.allocation_id, _boot_id=lease.boot_id,
        _work_binding=(work.work_id, binding[-1]), send_business=sent.append)
    execution._endpoints = {lease.allocation_id: endpoint}
    execution._current_work_endpoints = lambda: execution._endpoints
    execution._completed_allocations = lambda workers: set()
    execution._has_source_work = lambda current: current is endpoint
    execution._source_done, execution._idle = set(), {lease.allocation_id}
    execution._stopping = execution._cancelled = execution._publication_stopping = False
    execution._storage_pause_round = execution._publication_future = execution._capture_round = None
    execution._cut, execution._restore_image = None, None
    execution._durable_residency = None
    execution._checkpoint_requested = execution._publication_resumed = False
    execution._state = 'running'
    return execution, endpoint, binding, sent


def test_source_windows_share_original_run_and_seal_without_refunding():
    from dataclasses import replace
    from test_module_07_source_window import state
    from demiflow.execution.contracts.execution_shares import SourceWindowUsage
    authority = state(rows=6, size=60, max_row_bytes=10)
    a, ae, ab, _ = _source_window_driver(authority, 'a')
    b, be, bb, _ = _source_window_driver(authority, 'b')
    try:
        first = a._source_window_credit(ae, source_count=1)
        b._source_window_credit(be, source_count=1)
        ag = a._source_windows[ab]['grant']
        bg = b._source_windows[bb]['grant']
        assert first == a._source_window_credit(ae, source_count=1)
        assert a._source_windows[ab]['grant'] is ag
        assert (ag.rows, ag.bytes, bg.rows, bg.bytes) == (2, 20, 2, 20)
        au = SourceWindowUsage(ag, 1, 7)
        bu = SourceWindowUsage(bg, 2, 14)
        a._seal_source_windows(((('run', 1, 'fence', *ab), au),))
        b._seal_source_windows(((('run', 1, 'fence', *bb), bu),))
        a._source_window_credit(ae, source_count=1)
        assert b._source_window_credit(be, source_count=1) is None
        assert sum(g.bytes for w in authority._source_works.values() for g in w.grants.values()) == 60
        retained_before = a._control_residency._retained.size
        with pytest.raises(DataflowError, match='changed its original grant'):
            a._seal_source_windows(((('run', 1, 'fence', *ab),
                replace(au, grant=replace(ag, bytes=21))),), commit_id='actual-cut-ack')
        assert a._control_residency._retained.size == retained_before
        # Only an actual ACK projection returns the old original grant.
        a._seal_source_windows(((('run', 1, 'fence', *ab), au),), commit_id='actual-cut-ack')
        assert b._source_window_credit(be, source_count=1)['grant_id'] == '2'
        assert a._source_windows[ab]['grant'].grant_id == '2'
        assert not a._source_windows[ab]['sealed']
        assert set(a._source_windows[ab]['grants']) == {'2'}
    finally:
        a._control_residency.close()
        b._control_residency.close()


def test_source_window_waiter_retries_after_another_action_ack_but_respects_legacy_pause():
    from test_module_07_source_window import state
    from demiflow.execution.contracts.execution_shares import SourceWindowUsage
    authority = state(rows=2, size=20, max_row_bytes=10)
    a, ae, ab, _ = _source_window_driver(authority, 'a')
    b, be, bb, sent = _source_window_driver(authority, 'b')
    try:
        a._source_window_credit(ae, source_count=1)
        assert b._source_window_credit(be, source_count=1) is None
        grant = a._source_windows[ab]['grant']
        usage = SourceWindowUsage(grant, 1, 8)
        a._seal_source_windows(((('run', 1, 'fence', *ab), usage),), commit_id='actual-cut-ack')
        b._cut = SimpleNamespace(cut_id='legacy-cut')
        b._checkpoint_requested = b._publication_resumed = True
        b._retry_source_windows()
        assert not sent and b._source_windows[bb]['grant'] is None
        b._cut, b._checkpoint_requested = None, False
        b._retry_source_windows()
        assert len(sent) == 1 and be._allocation_id not in b._idle
        assert sent[0]['source_credit']['schema'] == 'demiflow.source_window_grant.v1'
        assert sent[0]['source_credit']['grant_id'] == '1'
        b._retry_source_windows()
        assert len(sent) == 1
    finally:
        a._control_residency.close()
        b._control_residency.close()


def test_unknown_source_send_and_historical_usage_never_create_a_new_grant():
    from dataclasses import replace
    from test_module_07_source_window import state
    from demiflow.execution.contracts.execution_shares import SourceWindowUsage
    authority = state(rows=2, size=20, max_row_bytes=10)
    execution, endpoint, binding, sent = _source_window_driver(authority, 'action')
    try:
        credit = execution._source_window_credit(endpoint, source_count=1)
        grant = execution._source_windows[binding]['grant']
        def unknown(command):
            sent.append(command)
            raise OSError('unknown-send')
        endpoint.send_business = unknown
        with pytest.raises(OSError, match='unknown-send'):
            execution._resume_endpoint(endpoint, publishing=False, source_credit=credit)
        assert execution._source_window_credit(endpoint, source_count=1) == credit
        assert execution._source_windows[binding]['grant'] is grant
        usage = SourceWindowUsage(grant, 1, 8)
        with pytest.raises(DataflowError, match='Historical source use'):
            execution._seal_source_windows(((('run', 2, 'fence', *binding), usage),), commit_id='unrelated')
        with pytest.raises(DataflowError, match='changed its original grant'):
            execution._seal_source_windows(((('run', 1, 'fence', *binding),
                replace(usage, grant=replace(grant, rows=3))),))
        assert not execution._source_windows[binding]['sealed']
        assert authority._source_works[binding].grants[1].usage is None
    finally:
        execution._control_residency.close()


@pytest.mark.parametrize('commit_fails', [False, True])
def test_publication_keeps_frozen_ack_identities_until_original_commit_finishes(commit_fails):
    from threading import Event
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.scheduler.control_budget import ControlBudget

    exchange = object.__new__(DeliveryExchange)
    first, late = identity('first-delivery'), identity('late-delivery')
    summary = ('original-producer', 'original-reader', 'original-partition', None)
    exchange._released_peers = {first: summary}
    exchange._acked, exchange._edge_acks = 0, {}  # Zero-row ACK still has an identity.
    exchange._inflight, exchange._finite_acks = {}, {}
    exchange._peer_history_limit = 8
    budget = ControlBudget(capacity_bytes=65536, completion_bytes=8192)
    hold = budget.acquire(('publication', 1), 4096, lane='control')

    def reserve(value, *, copies):
        assert hold.grow(copies * owned_control_memory(value, maximum=65536))

    started, finish = Event(), Event()
    image = SimpleNamespace(drained_outputs=(), completed_work={}, commit_id='original-ack')

    def commit(cut_id, **options):
        assert cut_id == 'original-cut'
        started.set()
        assert finish.wait(5)
        if commit_fails:
            raise OSError('original-commit-unconfirmed')
        return image

    execution = driver_double()
    execution._exchange = exchange
    execution._checkpoint = SimpleNamespace(commit=commit,
        sealed_source_window_usage=lambda cut_id: (), confirmed_source_window_usage=lambda image: ())
    execution._cut = SimpleNamespace(cut_id='original-cut', final=True)
    execution._publication_future = execution._completed_save = None
    execution._capture_round = SimpleNamespace(all_released=True)
    execution._capture_progress_frontiers = (2, {'downstream': 2})
    execution._stopping = False
    execution._publication_ack_summaries = {}
    execution._publication_stopping = False
    execution._control_residency = SimpleNamespace(finish_control_step=lambda:None, reserve_retained=reserve)
    execution._checkpoint_frontiers = lambda: (4, {'downstream': 4})
    execution._publication_receipts = lambda: ()
    execution._fit = execution._durable_residency = execution._terminal_satisfaction = None
    execution._chunk_domains, execution._pending_completions, execution._sinks = {}, {}, {}
    execution._checkpoint_deadline = time.monotonic() + 5
    continued = []
    execution._finish_publication_release = lambda actual: continued.append(actual)
    try:
        execution._start_publication()
        assert execution._publication_frontiers[:2] == (2, {'downstream': 2})
        assert started.wait(5)
        frozen = execution._publication_ack_summaries['original-cut']
        assert frozen == ((first, identity(summary)),)
        assert hold.size > 4096
        exchange._released_peers[late] = summary
        execution._poll_publication()
        assert set(exchange._released_peers) == {first, late} and not continued
        finish.set()
        execution._publication_thread.join(5)
        assert not execution._publication_thread.is_alive()
        if commit_fails:
            with pytest.raises(OSError, match='original-commit-unconfirmed'):
                execution._poll_publication()
            assert execution._publication_ack_summaries['original-cut'] is frozen
            assert set(exchange._released_peers) == {first, late} and not continued
        else:
            execution._poll_publication()
            assert not execution._publication_ack_summaries
            assert set(exchange._released_peers) == {late}
            assert continued == [image] and execution._restore_image is image
            assert (execution._last_checkpoint_rows, execution._last_checkpoint_outputs) == (2, {'downstream': 2})
            assert execution._capture_progress_frontiers is None
    finally:
        finish.set()
        if execution._publication_thread is not None:
            execution._publication_thread.join(5)
        hold.release()


@pytest.mark.parametrize('all_confirmed', [False, True])
def test_next_whole_cut_waits_for_original_storage_reclamation(monkeypatch, all_confirmed):
    from demiflow.execution.action_driver import checkpoint_storage

    execution = _whole_driver([_whole_stage('stage', 1, 1)])
    generation = {'revision': 7, 'confirmed_commit_id': 'original-commit'}
    capacity_checks, pauses = [], []

    def capacity(fence, action_id, *, physical_digest):
        capacity_checks.append((fence, action_id, physical_digest))
        return False

    class Pause:
        complete = False

        def __init__(self, owner, original_generation):
            assert owner is execution and original_generation is generation

        def dispatch_pause(self):
            pauses.append(generation)

        def advance(self):
            pass

    monkeypatch.setattr(checkpoint_storage, 'StoragePauseRound', Pause)
    execution._action.context = SimpleNamespace(fence='original-fence', journal=SimpleNamespace(
        ensure_checkpoint_plan_capacity=capacity, recovery_generation=lambda action: generation))
    execution._physical.checkpoint_storage_bytes = 4096
    execution._physical.plan_id = 'original-plan'
    execution._whole_pending.clear()
    execution._storage_pause_round = execution._awaiting_capture_image = None
    execution._awaiting_release_image = execution._durable_residency = None
    execution._cut = execution._capture_round = execution._publication_future = None
    execution._phases, execution._phase_index = (('stage',),), 0
    execution._checkpoint_requested = False
    execution._state = 'running'
    execution._idle, execution._done, execution._checkpoint_deferred = set(), set(), set()
    execution._check_checkpoint_deadline = lambda: None
    execution._current_work_endpoints = lambda: {}
    execution._phase_drained = lambda workers: True
    execution._exchange.can_cut = lambda: True
    if all_confirmed:
        execution._restore_image = SimpleNamespace(completed_work={'work': 'original-completion'})
    else:
        execution._phase_work_assignments['work'] = ('original-allocation', 'original-boot', 2)
        execution._pending_completions['work'] = {'ref': 'original-completion'}
    execution._checkpoint = SimpleNamespace(begin=lambda **kwargs: pytest.fail(
        'A new cut borrowed storage while the original generation still occupied it'))
    owners = dict(execution._phase_work_assignments)
    completions = dict(execution._pending_completions)

    execution._advance_cut()
    execution._advance_cut()  # The same pending pause owns the next control turn.

    assert capacity_checks == [('original-fence', 'action', 'original-plan')]
    assert pauses == [generation]
    assert execution._cut is None
    assert execution._phase_work_assignments == owners
    assert execution._pending_completions == completions


@pytest.mark.parametrize('mode', ['ordinary', 'finite', 'durable'])
def test_whole_capture_registers_busy_actual_work_without_global_pause_or_planned_P(monkeypatch, mode):
    from demiflow.execution.action_driver import checkpoint_capture
    stage = _whole_stage('stage', 1, 1)
    execution = _whole_driver((stage,))
    execution._graph.edges = ()
    execution._physical.checkpoint_storage_bytes = None
    execution._whole_pending.clear()
    work = execution._initial_work(stage, stage.partitions[0])
    execution._works[work.work_id] = work
    owner = ('allocation', 'boot', 1)
    execution._phase_work_assignments[work.work_id] = owner
    calls = []
    endpoint = EndpointDouble(_work_binding=(work.work_id, 1), _boot_id='boot',
        request_capture=lambda command: calls.append(('capture', command)),
        send_business=lambda command: pytest.fail('Normal capture paused the whole graph'),
        request_cut=lambda cut: pytest.fail('Normal capture used a retired synchronous cut'))
    execution._endpoints = {'allocation': endpoint}
    execution._storage_pause_round = execution._awaiting_capture_image = None
    execution._awaiting_release_image = execution._publication_future = None
    execution._cut = execution._capture_round = execution._durable_residency = None
    execution._phases, execution._phase_index = (('stage',),), 0
    execution._completed_stages = set()
    execution._contributions = {}
    execution._state = 'running'
    execution._checkpoint_requested = False
    execution._idle = execution._done = set()
    execution._bounds = object()
    execution._completed_allocations = lambda workers: set()
    execution._clear_checkpoint_wait = lambda: None
    execution._check_checkpoint_deadline = lambda: None
    execution._start_checkpoint_deadline = lambda: setattr(execution, '_checkpoint_deadline', time.monotonic() + 5)
    execution._exchange.can_cut = lambda: pytest.fail('Capture waited for global exchange quiescence')
    execution._phase_drained = lambda workers: False
    execution._has_source_work = lambda endpoint: False
    def begin(**kwargs):
        calls.append(('begin', kwargs))
        return SimpleNamespace(cut_id='original-cut', **kwargs)
    def register(cut_id, **kwargs):
        calls.append(('register', (cut_id, kwargs)))
        assert kwargs['assignments'] == {work.work_id: owner}
        return SimpleNamespace(capture_id='original-capture',
            request=SimpleNamespace(work_assignments=kwargs['assignments']))
    execution._checkpoint = SimpleNamespace(begin=begin, register_capture=register,
        sources_exhausted=lambda: False, inputs_complete=lambda: False,
        satisfied_splits=lambda: (), residency=None, unstarted_output_frontiers=lambda cut_id: {})
    if mode == 'finite':
        execution._phases = (('stage',), ('later',))
    elif mode == 'durable':
        from demiflow.execution.action_driver.durable_residency import DurableResidency
        execution._durable_residency = SimpleNamespace(active_index=0,
            final=lambda *args, **kwargs: False, _confirmed_ids=DurableResidency._confirmed_ids,
            metadata_inputs=lambda *args, **kwargs: kwargs)
    monkeypatch.setattr(checkpoint_capture, 'checkpoint_capture_command',
        lambda request, **kwargs: (request, kwargs))
    execution.request_checkpoint()
    assert not calls and not execution._idle
    execution._advance_cut()
    assert [name for name, _ in calls] == ['begin', 'register', 'capture']
    assert calls[0][1]['checkpoint_storage_bytes'] is None
    assert calls[0][1]['work_specs'] == {work.work_id: work}
    if mode == 'durable':
        assert calls[0][1]['residency_inputs']['active_work_assignments'] == {work.work_id: (work, owner)}
        assert not calls[0][1]['residency_inputs']['completed_work_ids']
    assert execution._capture_round is not None and not execution._cut.final
    execution._advance_cut()
    assert [name for name, _ in calls] == ['begin', 'register', 'capture']


def test_eight_whole_partitions_use_two_physical_demands_and_keep_pending_members():
    from demiflow.execution.contracts.dataflow import PartitionWork
    stage = _whole_stage('stage', 8, 2)
    execution = _whole_driver((stage,))
    demands = execution._instance_demands((stage,))
    assert len(demands) == 2
    assert all(demand.work is None for _, demand in demands)
    assert len({demand.operation_id for _, demand in demands}) == 2
    seen = []
    for _ in range(4):
        cohort = execution._whole_runnable_cohort()
        assert len(cohort) == 2
        assert all(type(work) is PartitionWork for work in cohort)
        seen.extend(work.partition_id for work in cohort)
        for work in cohort:
            del execution._whole_pending[work.partition_id]
        assert execution._phase_drained({}) is (len(seen) == 8)
    assert tuple(seen) == stage.partitions
    with pytest.raises(DataflowError, match='sealed logical partition'):
        execution._initial_work(stage, 'unknown')


def test_forward_cohort_needs_both_matching_slots_before_source_dispatch():
    source, target = _whole_stage('source', 4, 1), _whole_stage('target', 4, 1)
    edge = SimpleNamespace(mode='memory_incremental', routing='forward', chunk_domain_id=None,
        producer_partitions=source.partitions, consumer_partitions=target.partitions)
    execution = _whole_driver((target, source), (edge,))
    cohort = execution._whole_runnable_cohort()
    assert {work.partition_id for work in cohort} == {'source0', 'target0'}
    target_endpoint = execution._endpoints[('target', 0)]
    target_work = next(work for work in cohort if work.stage_id == 'target')
    target_endpoint._work_binding = (target_work.work_id, 1)
    execution._works[target_work.work_id] = target_work
    del execution._whole_pending['target0']
    assert [work.partition_id for work in execution._whole_runnable_cohort()] == ['source0']
    del execution._whole_pending['source0']
    execution._work_completed = lambda stage, part: part == 'source0'
    assert execution._whole_runnable_cohort() == ()


def test_hash_targets_require_original_concurrent_reader_capacity():
    source, target = _whole_stage('source', 4, 1), _whole_stage('target', 4, 1)
    edge = SimpleNamespace(mode='memory_incremental', routing='hash', chunk_domain_id=None,
        producer_partitions=source.partitions, consumer_partitions=target.partitions)
    execution = _whole_driver((target, source), (edge,))
    demands = execution._instance_demands((target, source))
    assert sum(stage.stage_id == 'target' for stage, _ in demands) == 4
    # One existing target slot cannot admit a producer whose other targets
    # would be absent. No optimistic producer start creates a deadlock.
    assert all(work.stage_id == 'target' for work in execution._whole_runnable_cohort())
    target.replica_max = 2
    with pytest.raises(DataflowError, match='concurrent readers'):
        execution._instance_demands((target, source))


def test_whole_finite_consumer_waits_for_original_complete_seal():
    target = _whole_stage('target', 2, 1)
    edge = SimpleNamespace(mode='finite_sealed', routing='hash', chunk_domain_id=None,
        producer_partitions=('producer',), consumer_partitions=target.partitions, channel_id='channel')
    execution = _whole_driver((target,), (edge,))
    assert execution._whole_runnable_cohort() == ()
    execution._exchange.finite_seals['channel'] = object()
    assert [work.partition_id for work in execution._whole_runnable_cohort()] == ['target0']


def test_capture_registers_actual_completed_owner_only_at_local_admission():
    from demiflow.execution.action_driver.checkpoint_capture import CaptureRound
    from demiflow.execution.contracts.dataflow import ArtifactRef
    stage = _whole_stage('stage', 1, 1)
    execution = _whole_driver((stage,))
    execution._graph.edges = ()
    execution._physical.checkpoint_storage_bytes = None
    execution._contributions = {}
    work = execution._initial_work(stage, stage.partitions[0])
    execution._works[work.work_id] = work
    owner = ('allocation', 'boot', 1)
    execution._phase_work_assignments[work.work_id] = owner
    calls = []

    def begin(**kwargs):
        return SimpleNamespace(cut_id='cut', **kwargs)

    def register(cut_id, **kwargs):
        calls.append(kwargs)
        return SimpleNamespace(capture_id='capture', request=None)

    def contribute(cut_id, ref):
        assert calls and calls[0]['completed'] == {work.work_id: ref}
        return SimpleNamespace(participant_id='participant', completion_ref=ref)
    execution._checkpoint = SimpleNamespace(begin=begin, register_capture=register,
        contribute_completion=contribute, unstarted_output_frontiers=lambda cut_id: {})
    capture = CaptureRound(execution, {work.work_id: work}, {work.work_id: owner})
    assert calls == []
    assert not capture.all_released
    # The original work naturally completes while another unit is fixing its
    # boundary. Capture must consume this new reliable completion, not ask a
    # now-idle physical instance to freeze its old business work.
    ref = ArtifactRef('a' * 64, 1, 'store', 'completion', 'application/json')
    execution._capture_round, execution._cut = capture, capture.cut
    execution._done = {owner[0]}
    accepted = []
    execution._send_completion_accepted = accepted.append
    execution._pending_completions[work.work_id] = dict(ref=ref, released=False,
        completion=SimpleNamespace(participant_id='participant'))
    event = SimpleNamespace(schema='demiflow.dataflow_event.v4', payload_ref=ref,
        work_id=work.work_id, allocation_id=owner[0], boot_id=owner[1], assignment_epoch=owner[2])
    assert work.work_id not in capture.registrations and execution._capture_owns(work.work_id)
    execution._accept_work_completion(event)
    assert accepted == [work.work_id] and calls == [] and not execution._contributions
    capture.advance()
    assert calls[0]['assignments'] == {}
    assert calls[0]['completed'] == {work.work_id: ref}
    assert capture.all_released
    assert not capture.sent


def test_stop_broadcasts_before_waiting_and_keeps_original_first_failure():
    execution = driver_double()
    calls = []
    primary = OSError('first-stop-failed')

    class Endpoint:
        def __init__(self, name):
            self.name = name

        def closed(self):
            return False

        def begin_stop(self, *, reason, cancel, deadline):
            calls.append(('begin', self.name, deadline))
            if self.name == 'a':
                raise primary

        def finish_stop(self, *, deadline, progress):
            calls.append(('finish', self.name, deadline))
            assert progress.keywords == {'received_only': True}
            if self.name == 'b':
                raise OSError('second-stop-failed')

    deadline = time.monotonic() + 1
    with pytest.raises(OSError) as caught:
        execution._stop_endpoints((Endpoint('a'), Endpoint('b')),
            reason='test', cancel=True, deadline=deadline)
    assert caught.value is primary
    assert calls == [('begin', 'a', deadline), ('begin', 'b', deadline),
                     ('finish', 'a', deadline), ('finish', 'b', deadline)]
    assert any('second-stop-failed' in note for note in primary.__notes__)


def test_stop_receives_original_reply_even_if_physical_exit_overtakes_it():
    execution = driver_double()
    events = []
    class Endpoint:
        def closed(self):
            return bool(events)
        def begin_stop(self, **kwargs):
            events.append('physical exit')
        def finish_stop(self, **kwargs):
            events.append('original reply consumed')
    execution._stop_endpoints((Endpoint(),), reason='test', cancel=True, deadline=time.monotonic() + 1)
    assert events == ['physical exit', 'original reply consumed']


def test_stop_waits_for_existing_receive_credit_without_reissuing_submitted_stops():
    execution = driver_double()
    events = []
    available = False
    class Endpoint:
        def __init__(self, name):
            self.name = name
        def closed(self):
            return False
        def begin_stop(self, **kwargs):
            events.append(('begin', self.name))
            if self.name == 'waiting' and not available:
                raise DataflowError('CAPACITY_PENDING', 'original receive is occupied', retryable=True)
        def finish_stop(self, **kwargs):
            events.append(('finish', self.name))
    def progress(current, deadline, *, received_only):
        nonlocal available
        assert current is None and received_only and deadline > time.monotonic()
        available = True
        events.append(('drained', None))
    execution._progress_cleanup_controls = progress
    execution._stop_endpoints((Endpoint('waiting'), Endpoint('submitted')),
        reason='test', cancel=True, deadline=time.monotonic() + 1)
    assert events == [('begin', 'waiting'), ('begin', 'submitted'),
        ('finish', 'waiting'), ('finish', 'submitted'), ('drained', None),
        ('begin', 'waiting'), ('finish', 'waiting')]


def test_chunk_initialization_preserves_each_original_source_and_split_order():
    from demiflow.execution.action_driver.chunk_domains import initialize
    stages = tuple(SimpleNamespace(stage_id=name, occurrences=(name,))
                   for name in ('sourceA', 'computeA', 'sourceB', 'computeB'))
    policies = {domain: SimpleNamespace(domain_id=domain, occurrences=(source, compute), source_split_ids=keys)
                for domain, source, compute, keys in (
                    ('domainA', 'sourceA', 'computeA', ('a' * 64, 'b' * 64)),
                    ('domainB', 'sourceB', 'computeB', ('c' * 64,)))}
    splits = tuple(SimpleNamespace(split_id=key, source_id=source, start_cursor={'offset': 0})
                   for key, source in (('a' * 64, 'sourceA'), ('b' * 64, 'sourceA'), ('c' * 64, 'sourceB')))
    execution = SimpleNamespace(_graph=SimpleNamespace(sources=('sourceA', 'sourceB')),
        _physical=SimpleNamespace(chunk_policies=policies, stages=stages, splits=splits),
        _chunk_domains={}, _restore_image=None)
    initialize(execution)
    assert tuple(execution._chunk_domains['domainA']['source_cursors']) == ('a' * 64, 'b' * 64)
    assert tuple(execution._chunk_domains['domainB']['source_cursors']) == ('c' * 64,)
    assert execution._chunk_domains['domainB']['stages'] == ('sourceB', 'computeB')


def test_chunk_publication_owner_uses_work_identity_across_domains():
    from demiflow.execution.action_driver.chunk_domains import _publication_owner
    first = {'completed': {(0, 0): {'completion': SimpleNamespace(work_id='a')}}}
    second = {'completed': {(0, 0): {'completion': SimpleNamespace(work_id='b')}}}
    execution = SimpleNamespace(_chunk_domains={'a': first, 'b': second})
    state, entry = _publication_owner(execution, 'b')
    assert state is second and entry is second['completed'][(0, 0)]
    with pytest.raises(DataflowError, match='one original domain'):
        _publication_owner(execution, 'missing')


def test_completed_saver_retains_real_workspace_until_thread_exit_and_adoption():
    from concurrent.futures import Future
    from threading import Event, Thread
    from demiflow.execution.scheduler.control_budget import ControlBudget
    budget = ControlBudget(capacity_bytes=4096, completion_bytes=1024)
    hold = budget.acquire(('completed-save', 1), 1024)
    future, ready, exit_saver, adopted, polling = Future(), Event(), Event(), Event(), Event()
    execution = driver_double()
    execution._control_residency = SimpleNamespace(_auxiliary={id(hold): hold})
    saved = []
    capture = SimpleNamespace(completed_saved=lambda key, value: saved.append((key, value)))
    execution._capture_round = capture
    completion = object()

    def save():
        future.set_result('original-boundary')
        ready.set()
        assert exit_saver.wait(5)

    def adopt(capture_id, value, *, boundary_ref):
        assert not saver.is_alive() and not hold.released
        assert capture_id == 'capture' and value is completion and boundary_ref == 'original-boundary'
        adopted.set()
        return 'contribution'

    execution._checkpoint = SimpleNamespace(contribute_completed_boundary=adopt)
    saver = Thread(target=save)
    saver.start()
    assert ready.wait(5)
    execution._completed_save = dict(future=future, thread=saver, hold=hold, round=capture,
        registration=SimpleNamespace(capture_id='capture'), completion=completion,
        work=SimpleNamespace(work_id='work'))
    errors = []

    def poll():
        polling.set()
        try:
            execution._poll_completed_save()
        except BaseException as error:
            errors.append(error)

    poller = Thread(target=poll)
    poller.start()
    try:
        assert polling.wait(5)
        assert not adopted.wait(.02)
        assert not hold.released
    finally:
        exit_saver.set()
        poller.join(5)
        saver.join(5)
    assert errors == [] and not poller.is_alive()
    assert adopted.is_set() and saved == [('work', 'contribution')]
    assert hold.released and execution._completed_save is None
    assert execution._control_residency._auxiliary == {}


def test_completed_saver_preserves_failure_if_workspace_retirement_also_fails():
    from concurrent.futures import Future
    from threading import Thread
    execution = driver_double()
    original = OSError('original-save-failed')
    future = Future()
    future.set_exception(original)
    thread = Thread(target=lambda: None)
    thread.start()

    def failed_release():
        raise RuntimeError('hold-release-failed')

    hold = SimpleNamespace(release=failed_release)
    execution._control_residency = SimpleNamespace(_auxiliary={id(hold): hold})
    execution._completed_save = dict(future=future, thread=thread, hold=hold)
    with pytest.raises(OSError) as caught:
        execution._poll_completed_save()
    assert caught.value is original
    assert any('hold-release-failed' in note for note in original.__notes__)
    assert execution._control_residency._auxiliary[id(hold)] is hold
    assert execution._completed_save is None and not thread.is_alive()


def test_source_probe_uses_remaining_preparation_deadline_and_refuses_late_proof(monkeypatch):
    from demiflow.execution.hosts import configuration, capacity
    now, observed = [100.02], []
    monkeypatch.setattr(driver.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(capacity, 'source_access_bindings', lambda: None)
    provider, original_hosts, store = object(), object(), object()

    def probe(hosts, snapshots, **kwargs):
        assert hosts is original_hosts and kwargs['provider'] is provider
        assert kwargs['store'] is store and snapshots == ('snapshot',)
        observed.append(kwargs['deadline_ms'])
        now[0] = 100.11  # The original probe returned after the shared deadline.
        return (), {'source': 'actual-domain'}

    monkeypatch.setattr(configuration, 'source_access_domains', probe)
    execution = driver_double()
    execution._preparation_deadline = 100.1
    execution._bounds = SimpleNamespace(timeout_ms=10000)
    execution._policy = SimpleNamespace(control_timeout_ms=10000)
    execution._store = store
    execution._action = SimpleNamespace(action_id='action', context=SimpleNamespace(
        journal=SimpleNamespace(source_binding=lambda key: None)))
    execution._services = SimpleNamespace(hosts=original_hosts, resources=SimpleNamespace(provider=provider))
    with pytest.raises(DataflowError) as caught:
        execution._bind_source_access(('snapshot',))
    assert caught.value.code == 'DEADLINE_EXCEEDED'
    assert len(observed) == 1 and 79 <= observed[0] <= 80
    assert execution._services.hosts is original_hosts


def test_shared_queue_chunk_choice_keeps_whole_cohort_admission(monkeypatch):
    from demiflow.execution.action_driver import chunk_domains
    from demiflow.execution.contracts.dataflow import ReadyWork
    stage = _whole_stage('whole', 1, 1)
    execution = _whole_driver((stage,))
    work = execution._initial_work(stage, 'whole0')
    execution._whole_runnable_cohort = lambda: (work,)
    execution._chunk_domains = {'domain': {}}
    execution._cut = execution._publication_future = None
    execution._checkpoint_requested = execution._cancelled = False
    execution._policy = SimpleNamespace(control_timeout_ms=1000)
    execution._services = SimpleNamespace(clock_ms=lambda: 1)
    execution._check_stop = lambda: None
    execution._durable_residency = None
    chunk = SimpleNamespace(work=SimpleNamespace(chunk=object(), work_id='chunk'))
    whole = ReadyWork(work=work, resident_bytes=1024)
    choices, calls = iter((chunk, whole)), []
    execution._scheduler = SimpleNamespace(enqueue=lambda ready: None,
        choose=lambda **kwargs: SimpleNamespace(work=next(choices)),
        place=lambda *args, **kwargs: SimpleNamespace(allocation_id=('whole', 0)))
    execution._place_hosts_before_deadline = lambda pending, **kwargs: {whole.operation_id: 'host'}
    execution._dispatch_work = lambda lease, stage, selected, **kwargs: calls.append(('whole', selected))
    execution._await_work_starts = lambda work_ids, **kwargs: calls.append(('started', tuple(work_ids)))
    execution._bind_live_transport = lambda **kwargs: calls.append(('bound', None))
    execution._resume_workers = lambda: calls.append(('resumed', None))
    frontiers = {'domain': object()}
    monkeypatch.setattr(chunk_domains, 'capture_frontiers', lambda ex: frontiers)

    def chosen_chunk(ex, selected, **kwargs):
        assert ex is execution and selected is chunk and kwargs['frontiers'] is frontiers
        calls.append(('chunk', selected))
        return True

    monkeypatch.setattr(chunk_domains, 'dispatch_ready', chosen_chunk)
    execution._dispatch_pending_whole()
    assert calls == [('chunk', chunk), ('whole', work), ('started', (work.work_id,)),
                     ('bound', None), ('resumed', None)]
    assert execution._whole_pending == {}


def test_local_capture_uses_actual_domain_at_admission_without_replacing_prior_context():
    from demiflow.execution.action_driver.checkpoint_capture import CaptureRound
    from demiflow.execution.action_driver.chunk_domains import capture_frontiers
    from demiflow.execution.contracts.dataflow import ArtifactRef
    stage = _whole_stage('source', 1, 1)
    execution = _whole_driver((stage,))
    execution._graph.edges = ()
    execution._physical.checkpoint_storage_bytes = None
    execution._contributions = {}
    work = execution._initial_work(stage, stage.partitions[0])
    execution._works[work.work_id] = work
    owner = ('allocation', 'boot', 1)
    execution._phase_work_assignments[work.work_id] = owner

    def domain(stages):
        return dict(stages=stages, next_delivery=(0, 0), source_cursors={}, ready={},
                    completed={}, retained={}, finished=False, head_output_rows=0, released_position=(0, 0))

    first, other = 'a' * 64, 'b' * 64
    execution._chunk_domains = {first: domain(('source', 'terminal')), other: domain(('other',))}
    calls = []

    def register(cut_id, **kwargs):
        calls.append(kwargs)
        return SimpleNamespace(capture_id='capture', request=SimpleNamespace(**kwargs))

    execution._checkpoint = SimpleNamespace(
        begin=lambda **kwargs: SimpleNamespace(cut_id='cut', **kwargs),
        register_capture=register, confirmed_chunk_handoffs=lambda *args: {},
        confirmed_chunk_sources=lambda *args: (),
        contribute_completion=lambda cut_id, ref: SimpleNamespace(participant_id='participant'))
    execution._durable_residency = None
    initial = capture_frontiers(execution)
    capture = CaptureRound(execution, {work.work_id: work}, {work.work_id: owner},
                           chunk_frontiers=initial)
    # Actual delivery progresses before this source unit can fix its boundary.
    execution._chunk_domains[first]['head_output_rows'] = 2
    ref = ArtifactRef('c' * 64, 1, 'store', 'completion', 'application/json')
    completion = SimpleNamespace(work_id=work.work_id)
    execution._pending_completions[work.work_id] = {'ref': ref, 'completion': completion}
    execution._start_completed_save = lambda *args, **kwargs: False
    capture.advance()
    local = calls[0]
    assert set(local['chunk_frontiers']) == {first}
    assert local['chunk_frontiers'][first].head_output_rows == 2
    assert initial[first].head_output_rows == 0
    assert local['handoff_completions'] == {work.work_id: ref}
    assert local['works'] == {work.work_id: work} and local['assignments'] == {}
    execution._chunk_domains[first]['head_output_rows'] = 3
    capture.advance()
    assert len(calls) == 1 and local['chunk_frontiers'][first].head_output_rows == 2


def test_training_value_inputs_require_whole_work_or_entire_acknowledged_domain():
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import ArtifactRef, ChunkFrontier, SourceCursor, WORK_COMPLETION_MEDIA
    source, compute, whole = (_whole_stage(name, count, 1)
                              for name, count in (('source', 1), ('compute', 1), ('whole', 2)))
    execution = _whole_driver((source, compute, whole))
    domain, split = 'a' * 64, 'b' * 64
    execution._physical.chunk_policies = {domain: SimpleNamespace(
        occurrences=source.occurrences + compute.occurrences, source_split_ids=(split,))}
    frontier = ChunkFrontier('demiflow.chunk_frontier.v1', domain, 1, 0,
        (SourceCursor(split, {'row': 10}, 1, True, None, ()),), (), {}, True, (), 0, (0, 0), {})
    image = SimpleNamespace(chunk_frontiers={domain: frontier}, completed_work={})
    execution._restore_image = image
    execution._checkpoint = SimpleNamespace(is_latest_image=lambda candidate: candidate is image)
    # Neither a historical phase label nor live partition retirement is a
    # sufficient value-input proof. Both whole partitions must be ACKed.
    execution._completed_stages = {'whole', 'source'}
    execution._durable_residency = SimpleNamespace(completed=set(whole.partitions))
    first = execution._initial_work(whole, whole.partitions[0])
    second = execution._initial_work(whole, whole.partitions[1])
    image.completed_work[first.work_id] = object()
    assert execution._confirmed_stage_ids() == {'compute'}
    image.completed_work[second.work_id] = object()
    assert execution._confirmed_stage_ids() == {'compute', 'whole'}
    image.chunk_frontiers[domain] = replace(frontier, retained_deliveries={
        'c' * 64: ArtifactRef('d' * 64, 1, 'store', 'completion', WORK_COMPLETION_MEDIA)})
    assert execution._confirmed_stage_ids() == {'compute', 'whole'}
    for incomplete in (replace(frontier, finished=False),
                       replace(frontier, finished=False, head_output_rows=1),
                       replace(frontier, source_cursors=()),
                       replace(frontier, source_cursors=(SourceCursor(split, {'row': 10}, 1, False, None, ()),))):
        image.chunk_frontiers[domain] = incomplete
        assert execution._confirmed_stage_ids() == {'whole'}
    execution._restore_image = SimpleNamespace(**vars(image))
    with pytest.raises(DataflowError) as caught:
        execution._confirmed_stage_ids()
    assert caught.value.code == 'FENCED'


def test_result_uses_its_original_sealed_sink_and_keeps_historical_identity(monkeypatch):
    from demiflow.execution.outputs import sinks
    execution = driver_double()
    execution._request = SimpleNamespace(kind='collect')
    execution._sinks, execution._services = {}, object()
    prepared = []

    def make(spec, *, services):
        assert services is execution._services
        prepared.append(spec)
        return spec

    monkeypatch.setattr(sinks, 'make_sink_adapter', make)

    def node(kind, config):
        return SimpleNamespace(kind='terminal', kernel=SimpleNamespace(kind=kind, configuration=config))

    final = node('collect', {'sink_id': 'result-occurrence'})
    intermediate = node('fixed_dataset', {'sink_id': 'training-input'})
    graph = SimpleNamespace(nodes=(intermediate, final))
    execution._prepare_sinks(graph)
    assert set(execution._sinks) == {'result-occurrence', 'training-input'}
    assert execution._terminal_sink_id == 'result-occurrence'
    ref = object()
    observed = []
    execution._bounds = SimpleNamespace(max_control_bytes=1024)
    execution._store = SimpleNamespace(read=lambda actual, **kwargs: (
        observed.append(actual) or [b'{"manifest":{"total_rows":3}}']))
    assert execution._publication(SimpleNamespace(confirmed_sinks={'result-occurrence': ref})) == {
        'manifest': {'total_rows': 3}}
    assert observed == [ref]
    execution._sinks = {}
    execution._prepare_sinks(SimpleNamespace(nodes=(node('collect', {}),)))
    assert execution._terminal_sink_id == 'collect' and set(execution._sinks) == {'collect'}
    for invalid in ((final, node('fixed_dataset', {'sink_id': 'result-occurrence'})),
                    (final, node('collect', {'sink_id': 'other-result'}))):
        prepared.clear()
        with pytest.raises(DataflowError) as caught:
            execution._prepare_sinks(SimpleNamespace(nodes=invalid))
        assert caught.value.code == 'INVALID_CONTRACT' and prepared == []


def test_host_proof_callbacks_reuse_original_fenced_fact_and_bound_sql_read(monkeypatch):
    import sqlite3
    from contextlib import closing
    from dataclasses import fields, replace
    from demiflow.execution.action_driver import services
    from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds, DomainProof
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.journal.run_journal import RunJournal
    bounds = Bounds(**{field.name: (1 << 20 if field.name == 'max_resident_bytes' else 4096)
                       for field in fields(Bounds)})
    now = [10.0]
    monkeypatch.setattr(services.time, 'monotonic', lambda: now[0])
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('CREATE TABLE runtime_sources(action_id TEXT PRIMARY KEY, document TEXT)')
        writes = []

        def bind(fence, key, value):
            writes.append((fence, key, value))
            db.execute('INSERT OR IGNORE INTO runtime_sources VALUES(?,?)', (key, document(value).decode()))

        journal = SimpleNamespace(bind_source=bind,
            source_binding=lambda key, **kwargs: RunJournal._control_document(
                db, 'runtime_sources', action_id=key, **kwargs))
        action = SimpleNamespace(action_id='action', context=SimpleNamespace(journal=journal, fence='fence'))
        store, host = SimpleNamespace(store_id='store'), SimpleNamespace(host_id='host')
        read, record = services._domain_proof_callbacks(action, store, bounds, deadline=11.0)
        challenge = ArtifactRef('a' * 64, 32, 'store', 'challenge', 'application/octet-stream')
        proof = DomainProof('host', 'store', challenge.digest, 'b' * 64, True)
        assert read(host) is None
        record(host, challenge, proof)
        assert read(host) == (challenge, proof)
        record(host, challenge, proof)
        assert writes[0] == writes[1] and writes[0][0] == 'fence'
        assert writes[0][2]['proof']['type'] == 'DomainProof'
        with pytest.raises(DataflowError) as changed:
            record(host, challenge, replace(proof, namespace_digest='c' * 64))
        assert changed.value.code == 'INCOMPATIBLE_HISTORY' and len(writes) == 2
        with pytest.raises(DataflowError) as mismatched:
            record(host, challenge, replace(proof, host_id='another'))
        assert mismatched.value.code == 'FENCED' and len(writes) == 2
        # The original journal probes byte length before returning the SQL
        # text. An oversized or corrupt fact cannot reach a JSON decoder.
        db.execute('UPDATE runtime_sources SET document=?', ('x' * (bounds.max_control_bytes + 1),))
        with pytest.raises(DataflowError) as oversized:
            read(host)
        assert oversized.value.code == 'BUDGET_EXCEEDED'
        now[0] = 11.01
        with pytest.raises(DataflowError) as late:
            record(host, challenge, proof)
        assert late.value.code == 'DEADLINE_EXCEEDED' and len(writes) == 2


def test_passive_worker_mode_reuses_original_stream_scan_without_host_admission(monkeypatch):
    from demiflow.execution.action_driver import services
    called = []

    def business(row):
        called.append(row)
        return row

    def no_admission(request):
        raise AssertionError('Passive mode selection must not admit a host')

    monkeypatch.setattr(services, 'admitted_worker_host', no_admission)
    dataset = data.range(1).map(business, execution='thread')
    execution = SimpleNamespace(worker_mode_explicit=False, worker_mode=None)
    assert services.select_worker_mode(dataset._source, dataset._plan, execution,
                                      provider='local', limits={}) == 'thread'
    assert services.select_worker_mode(dataset._source, dataset._plan, execution,
                                      provider='native_remote', limits={}) is None
    execution.worker_mode_explicit, execution.worker_mode = True, 'process'
    assert services.select_worker_mode(dataset._source, dataset._plan, execution,
                                      provider='local', limits={}) == 'process'
    assert called == []
    with pytest.raises(AssertionError, match='Passive mode'):
        services.resolve_action_runtime(object())


@pytest.mark.parametrize('configs,expected', [(({}, {}), ()),
    (({'request_policy_refs': ('alpha', 'beta')}, {'request_policy_ref': 'beta'}), ('alpha', 'beta'))])
def test_assignment_projects_canonical_policy_union_without_outside_occurrences(monkeypatch, configs, expected):
    stage = _whole_stage('stage', 1, 1)
    stage.occurrences = ('first', 'second')
    execution = _whole_driver((stage,))
    execution._graph.nodes = tuple(SimpleNamespace(occurrence_id=occ,
        kernel=SimpleNamespace(configuration=config)) for occ, config in (
            ('first', configs[0]), ('second', configs[1]), ('outside', {'request_policy_ref': 'outside'})))
    execution._physical.plan_id = 'plan'
    execution._scheduler = SimpleNamespace(composition_for=lambda lease: {'stage_ids': ('stage',)})
    execution._action.context = SimpleNamespace(ref=SimpleNamespace(run_id='run'), attempt=1, fence='fence')
    calls, bindings = [], object()

    def project(refs):
        assert type(refs) is tuple and refs == expected
        calls.append(refs)
        return bindings

    execution._services = SimpleNamespace(journal_service=SimpleNamespace(request_bindings=project),
        diagnostics=(), diagnostic_buffer_bytes=0, exchange_shared_min_bytes=4096)
    execution._phase_capture_cohort = ('stage',)
    execution._fit = execution._sealed = execution._native_limits = execution._bounds = None
    monkeypatch.setattr(driver, 'WorkerAssignment', lambda **kwargs: SimpleNamespace(**kwargs))
    assignment = execution._assignment(SimpleNamespace(partition_ids=stage.partitions), stage)
    assert calls == [expected] and assignment.request_bindings is bindings
    assert assignment.schema == 'demiflow.dataflow_assignment.v10' and assignment.chunk_policies == {}



@pytest.mark.parametrize('declared', [True, False])
def test_sdk_prepare_keeps_noquota_routing_and_rejects_undeclared_policy(tmp_path, monkeypatch, declared):
    from demiflow import RequestClient
    from demiflow.execution.contracts.request_shares import RequestPolicyDeclaration, RequestResourceDeclaration
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from test_request_client_resource import fetch

    class PreparedBeforeBusiness(Exception):
        pass

    observed = []
    config = ExecutionConfig(request_policies={'policy': RequestPolicyDeclaration()} if declared else {},
        request_resources={'target': RequestResourceDeclaration('target', 'site',
            origins=('https://site.test',))})
    assert not config.has_request_quotas
    def check_start(ex):
        assert declared and ex._prepared and not ex._endpoints
        assert ex._action.context._request_shares is None
        control = ex.services.journal_service
        assert control._request_shares is None
        original = control.request_bindings(('policy',))
        assert original.policies == config.request_policies
        assert original.resources == config.request_resources
        node, = (node for node in ex._graph.nodes if node.kernel.kind == 'MapOp')
        assert node.kernel.configuration['request_policy_refs'] == ('policy',)
        observed.append(ex)
        raise PreparedBeforeBusiness()
    monkeypatch.setattr(driver.DataflowExecution, 'start', check_start)
    with pytest.raises(PreparedBeforeBusiness if declared else DataflowError) as caught:
        with RunContext.start(tmp_path / 'run', execution=config):
            data.from_items([{'url': 'https://site.test/ok'}]).map(fetch,
                fn_kwargs={'client': RequestClient('policy')}).take_all(max_rows=1, max_bytes=4096)
    if declared:
        ex, = observed
        assert ex.services.journal_service.physically_stopped() and ex.services.store._writer_closed
    else:
        assert not observed and caught.value.code == 'INVALID_CONTRACT'

@pytest.mark.parametrize('writer_still_running', [False, True])
def test_cancel_reconciles_only_exited_driver_cut_and_stops_remaining_owners(writer_still_running):
    execution = driver_double()
    execution._terminal = None
    execution._cancelled = execution._closed = False
    execution._state = 'running'
    execution._cut = object()
    execution._publication_future = None
    execution._completed_save = object()
    calls = []
    first = OSError('fit-cancel')

    def fit_cancel():
        calls.append('fit')
        raise first

    def drain():
        calls.append('drain')
        if not writer_still_running:
            execution._completed_save = None
        raise RuntimeError('drain-notification')

    def abort(cut, *, reason):
        assert cut is execution._cut and reason == 'test-cancel'
        assert execution._completed_save is None
        calls.append('abort')
        raise RuntimeError('pending-cut-retained')

    execution._fit = SimpleNamespace(cancel=fit_cancel)
    execution._services = SimpleNamespace(execution_shares=None,
        journal_service=SimpleNamespace(stop_model_admission=lambda reason: calls.append('model')))
    execution._checkpoint = SimpleNamespace(abort_pending=abort)
    execution._settle_polled_controls = lambda: calls.append('settle')
    execution._drain_publication = drain
    execution._endpoint_drain_order = lambda: ('first-endpoint', 'second-endpoint')
    execution._cleanup_grace_ms = lambda: 100
    execution._stop_endpoints = lambda endpoints, **kwargs: calls.extend(endpoints)
    with pytest.raises(OSError) as caught:
        execution.cancel('test-cancel')
    assert caught.value is first
    assert calls == ['fit', 'model', 'settle', 'drain',
                     *([] if writer_still_running else ['abort']), 'first-endpoint', 'second-endpoint']
    assert any('drain-notification' in note for note in first.__notes__)
    assert any(('original driver writer' if writer_still_running else 'pending-cut-retained') in note
               for note in first.__notes__)


@pytest.mark.parametrize('notice_first', [False, True])
@pytest.mark.parametrize('source_ref', [False, True])
def test_natural_completion_waits_for_both_original_facts_before_driver_save(monkeypatch, notice_first, source_ref):
    from demiflow.execution.action_driver import checkpoint_capture
    from demiflow.execution.contracts.dataflow import ArtifactRef
    capture = object.__new__(checkpoint_capture.CaptureRound)
    capture.parked_frontiers = {}
    capture.unstarted_frontiers = {}
    from demiflow.execution.action_driver.gap_handoff import GapHandoff
    capture.gaps = GapHandoff(capture)
    work_id, digest = 'a' * 64, 'b' * 64
    ref = ArtifactRef(digest, 1, 'store', 'completion', 'application/json') if source_ref else digest
    original = SimpleNamespace(cut_id='cut', handoff_completions={})
    completion = SimpleNamespace(work_id=work_id)
    derived = SimpleNamespace(cut_id='cut', handoff_completions={work_id: ref if source_ref else completion})
    registration = SimpleNamespace(capture_id='capture', request=original)
    event = SimpleNamespace(kind='checkpoint_completed', work_id=work_id, allocation_id='allocation',
        payload={'cut_id': 'cut', 'capture_id': 'capture'})
    # The new v6 closed codec belongs to16. This focused driver test consumes
    # its agreed decoded identity; the actualwire test lives with that owner.
    monkeypatch.setattr(checkpoint_capture, 'decode_checkpoint_completed',
                        lambda event, **kwargs: ref)
    calls = []

    def bind(notice, *, completion):
        assert notice is event and completion is execution._pending_completions[work_id]['completion']
        calls.append('bind')
        return derived

    def save(actual_registration, actual_completion, *, saver_request):
        assert actual_registration is registration and actual_completion is completion
        assert saver_request is derived and registration.request is original
        if execution._completed_save is not None:
            return False
        execution._completed_save = object()
        calls.append('save')
        return True

    def acknowledge(notice, *, completion_ref):
        assert notice is event and completion_ref == ref and work_id in capture.saved
        assert execution._completed_save is None
        calls.append('ack')

    execution = SimpleNamespace(_cancelled=False, _publication_stopping=False, _bounds=None,
        _pending_completions={}, _contributions={}, _completed_save=None,
        _works={work_id: SimpleNamespace(chunk=None if source_ref else object())},
        _checkpoint=SimpleNamespace(bind_completed_capture=bind), _start_completed_save=save,
        _endpoints={'allocation': SimpleNamespace(acknowledge_completed_capture=acknowledge)},
        _send_completion_accepted=lambda key: calls.append('accepted'))
    capture.execution, capture.cut, capture.chunk = execution, original, True
    capture.registrations = {work_id: registration}
    capture.groups, capture.downstream = {work_id: (work_id,)}, {work_id: set()}
    capture.registered, capture.sent = {work_id}, {work_id}
    capture.saved, capture.released = set(), set()
    capture.completed, capture.inline_completed, capture.saver_requests = {}, {}, {}
    capture.captured, capture.completion_frontiers = {}, {}
    if notice_first:
        capture.observe(event)
    else:
        execution._pending_completions[work_id] = {'ref': ref, 'completion': completion}
        capture.advance()
    assert calls == [] and not capture.saved
    execution._pending_completions[work_id] = {'ref': ref, 'completion': completion}
    capture.observe(event)
    capture.advance()
    assert calls == ['bind', 'save'] and not capture.released
    assert original.handoff_completions == {}
    execution._completed_save = None  # Real join/adoption is tested separately above.
    capture.completed_saved(work_id, SimpleNamespace(work_id=work_id, cut_id='cut', participant_id='participant'))
    assert calls == ['bind', 'save', 'ack', 'accepted'] and capture.all_released
    capture.observe(event)
    assert calls == ['bind', 'save', 'ack', 'accepted']


@pytest.mark.parametrize('consumption_head', [(0, 0), (0, 1)])
def test_source_save_demand_keeps_ready_chunks_at_or_after_consumption_head(tmp_path, consumption_head):
    from dataclasses import replace
    from demiflow.execution.action_driver.chunk_domains import capture_frontiers
    from demiflow.execution.exchange.local_capture import completed_source_chunks
    from test_module_11_source_completion import original_source_bodies
    with original_source_bodies(tmp_path) as (done, args, chunks, producer, parent, service):
        original, = args['cut'].chunk_frontiers.values()
        state = dict(next_delivery=consumption_head, source_cursors={done.sources[0].split_id: done.sources[0]},
            ready={(w.chunk.split_ordinal, w.chunk.chunk_ordinal): dict(work=w)
                   for w in original.ready_work}, completed={}, retained={}, finished=False,
            head_output_rows=0, released_position=(0, 0))
        frontiers = capture_frontiers(SimpleNamespace(_chunk_domains={original.domain_id: state}))
        request = replace(args['cut'], chunk_frontiers=frontiers)
        selected = completed_source_chunks(done, **dict({key: args[key] for key in
            ('work', 'physical', 'store', 'bounds', 'frame_call', 'deadline_ms')}, cut=request))
        assert selected == tuple(chunks)
        assert not args['transport']._borrows
        assert all(chunk.input_ref.peer['key'] in producer._buffers for chunk in selected)


@pytest.mark.parametrize('failure', [None, 'publisher', 'format'])
def test_original_driver_source_saver_binds_live_w_and_keeps_same_store(tmp_path, monkeypatch, failure):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.contracts.local_boundary import decode_local_boundary
    from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from test_module_11_source_completion import original_source_bodies
    from test_checkpoint_capture_registration import _amounts
    with original_source_bodies(tmp_path) as (done, args, chunks, producer, parent, service):
        execution = driver_double()
        execution._completed_save = execution._publication_future = None
        execution._cancelled = execution._publication_stopping = False
        execution._physical, execution._bounds = args['physical'], args['bounds']
        snapshot, = args['physical'].sources
        execution._graph = SimpleNamespace(nodes=(SimpleNamespace(kind='source',
            occurrence_id=snapshot.source_id,
            kernel=SimpleNamespace(kind=snapshot.kind, configuration={})),))
        from demiflow.execution.worker import checkpoint_budget
        row_format = checkpoint_budget.checkpoint_row_format_bound
        def original_format(graph, **kwargs):
            assert graph is execution._graph
            assert kwargs['sources'] is execution._physical.sources
            assert kwargs['splits'] is execution._physical.splits
            assert kwargs['policy'] is execution._physical.policy
            assert kwargs['bounds'] is execution._physical.bounds
            return None if failure == 'format' else row_format(graph, **kwargs)
        monkeypatch.setattr(checkpoint_budget, 'checkpoint_row_format_bound', original_format)
        execution._cut = args['cut']
        execution._checkpoint_deadline = time.monotonic() + 5
        execution._pending_completions = {done.work_id: dict(completion=done, hold_released=False)}
        execution._controller_transport = args['transport']
        residency = object.__new__(DriverControlResidency)
        residency.budget = ControlBudget(capacity_bytes=args['bounds'].max_control_bytes, completion_bytes=1024)
        residency._serial, residency.action_id, residency._auxiliary = 0, done.action_id, {}
        execution._control_residency = residency
        calls, adopted = [], []
        def original_store(capture_id, *, completion):
            assert capture_id == 'source-capture' and completion is done
            return args['store']
        def bind(publisher, receiver, *, deadline_ms):
            assert publisher == producer.endpoint and receiver == args['transport'].endpoint
            assert 0 < deadline_ms <= 5000 and execution._completed_save is None
            calls.append(publisher)
            if failure == 'publisher':
                raise OSError('original source publisher unavailable')
        def adopt(capture_id, completion, *, boundary_ref):
            assert capture_id == 'source-capture' and completion is done
            assert execution._completed_save is None and residency._auxiliary
            adopted.append(boundary_ref)
            return boundary_ref
        execution._bind_transport = bind
        execution._checkpoint = SimpleNamespace(completed_capture_store=original_store,
            contribute_completed_boundary=adopt)
        execution._capture_round = SimpleNamespace(completed_saved=lambda key, value:
            calls.append((key, value)))
        registration = SimpleNamespace(capture_id='source-capture', request=args['cut'])
        charge = _amounts(service._journal)[0]
        if failure is not None:
            expected = OSError if failure == 'publisher' else DataflowError
            message = ('original source publisher unavailable' if failure == 'publisher'
                       else 'original sealed row format bound')
            with pytest.raises(expected, match=message):
                execution._start_completed_save(registration, done)
            assert execution._completed_save is None and not residency._auxiliary and not adopted
            if failure == 'format':
                assert not calls  # No publisher binding or body read without F0.
        else:
            assert execution._start_completed_save(registration, done)
            slot = execution._completed_save
            slot['thread'].join(5)
            assert not slot['thread'].is_alive() and not slot['hold'].released
            execution._poll_completed_save()
            assert slot['hold'].released and not residency._auxiliary
            local = decode_local_boundary(b''.join(args['store'].read(adopted[0],
                max_bytes=args['bounds'].max_state_bytes)), bounds=args['bounds'])
            retained = [decode_wire_document(thaw_json(item), type_name='WorkChunk', bounds=args['bounds'])
                        for item in local['chunk_state']['retained_chunks']]
            assert len(retained) == len(chunks) == 2
            assert all(type(chunk.input_ref) is ArtifactRef and parent.inspect(chunk.input_ref) for chunk in retained)
            assert [(c.start_cursor, c.end_cursor, c.row_count) for c in retained] == [
                (c.start_cursor, c.end_cursor, c.row_count) for c in chunks]
            assert local['chunk_state']['completed_digest'] is None
            assert calls[-1] == (done.work_id, adopted[0])
        assert _amounts(service._journal)[0] == charge
        args['transport'].drain_releases()
        assert not args['transport']._borrows
        assert all(chunk.input_ref.peer['key'] in producer._buffers for chunk in chunks)


def test_builtin_source_registers_original_run_authority_without_object_controls(tmp_path):
    with prepared(tmp_path, data.range(3), options={'max_active_workers': 1, 'worker_mode': 'thread'}) as ex:
        assert ex._graph.sources and not any('control_declaration_id' in node.kernel.configuration
                                             for node in ex._graph.nodes)
        authority = ex._action.context.get_execution_shares(bounds=ex._bounds)
        assert ex.services.execution_shares is authority
        assert authority._actions[ex._action.action_id][:2] == (ex._graph, ex._physical)
        assert not authority._source_works and not ex._endpoints


def test_public_actions_reuse_one_run_source_window_across_real_captures(tmp_path, monkeypatch):
    from demiflow.execution.scheduler.execution_shares import ExecutionShareState
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant
    from demiflow.execution.pipeline.execution_config import ExecutionConfig

    issued, confirmed, authorities = [], [], []
    lease = ExecutionShareState.lease_source_window
    acknowledge = ExecutionShareState.acknowledge_source_window
    def observe_lease(authority, binding, **kwargs):
        grant = lease(authority, binding, **kwargs)
        if type(grant) is SourceWindowGrant:
            with authority._lock:
                held = tuple(item for work in authority._source_works.values() for item in work.grants.values())
                assert sum(item.rows for item in held) <= 4
                assert sum(item.bytes for item in held) <= 16384
            issued.append((binding, grant.grant_id))
            if not any(original is authority for original in authorities):
                authorities.append(authority)
        return grant
    def observe_ack(authority, binding, **kwargs):
        acknowledge(authority, binding, **kwargs)
        confirmed.append((binding, kwargs['grant_id'], kwargs['commit_id']))
    monkeypatch.setattr(ExecutionShareState, 'lease_source_window', observe_lease)
    monkeypatch.setattr(ExecutionShareState, 'acknowledge_source_window', observe_ack)
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'),
            limits={'timeout_s': 20, 'checkpoint_rows': 2, 'checkpoint_interval_ms': 60000,
                    'checkpoint_unconfirmed_rows': 4, 'checkpoint_unconfirmed_bytes': 16384,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                    'max_state_bytes': 1024**2, 'max_control_bytes': 4 * 1024**2,
                    'max_scratch_bytes': 64 * 1024**2}):
        for count in (7, 5):
            assert data.range(count).take_all(max_rows=count, max_bytes=65536) == [
                {'id': index} for index in range(count)]
            assert len(authorities) == 1
            assert not any(work.grants for work in authorities[0]._source_works.values())
    actions = {binding[0] for binding, grant_id in issued}
    assert len(actions) == 2 and confirmed
    for action in actions:
        assert any(binding[0] == action and int(grant_id) > 1 for binding, grant_id in issued)
        assert any(binding[0] == action for binding, grant_id, commit in confirmed)


@pytest.mark.parametrize('has_image', [False, True])
@pytest.mark.parametrize('failure', [None, 'run', 'action'])
def test_source_recovery_checks_original_run_and_selected_prefix_in_owner_order(has_image, failure):
    image, calls = object() if has_image else None, []
    ex = driver_double()
    ex._restore_image = image
    def run():
        calls.append('run')
        if failure == 'run':
            raise DataflowError('CAPACITY_PENDING', 'original prior custody unresolved')
    def selected(value):
        assert value is image
        calls.append('action')
        if failure == 'action':
            raise DataflowError('INCOMPATIBLE_HISTORY', 'original source usage absent')
    ex._action = SimpleNamespace(context=SimpleNamespace(confirm_source_window_recovery=run))
    ex._checkpoint = SimpleNamespace(assert_source_window_recovery=selected)
    order = ['action', 'run'] if has_image else ['run', 'action']
    if failure is None:
        ex._assert_source_window_recovery()
        assert calls == order
    else:
        with pytest.raises(DataflowError) as caught:
            ex._assert_source_window_recovery()
        assert caught.value.code == ('CAPACITY_PENDING' if failure == 'run' else 'INCOMPATIBLE_HISTORY')
        assert calls == order[:order.index(failure) + 1]


def test_original_run_recovery_refusal_precedes_any_worker_or_source_lease(tmp_path, monkeypatch):
    calls = []
    def unresolved(context):
        calls.append(context)
        raise DataflowError('CAPACITY_PENDING', 'original prior run custody unresolved')
    # This is a refusal seam for the 01 provider, never an invented success.
    monkeypatch.setattr(RunContext, 'confirm_source_window_recovery', unresolved, raising=False)
    with prepared(tmp_path, data.range(3), options={'max_active_workers': 1, 'worker_mode': 'thread'}) as ex:
        with pytest.raises(DataflowError, match='original prior run custody unresolved'):
            ex.start()
        assert calls == [ex._action.context]
        assert not ex._endpoints and not ex.services.execution_shares._source_works


def test_original_admitted_deployment_is_passed_explicitly_to_resource_assembly(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import services
    admitted, assembled = [], []
    authenticate, assemble = services.admitted_worker_host, services.driver_resources
    primary = ValueError('stop after original preparation')
    def authenticate_host(request):
        host = authenticate(request)
        admitted.append(host.control)
        return host
    def assemble_resources(action, policy, **kwargs):
        assert kwargs['deployment'] is admitted[-1]
        assembled.append(kwargs['deployment'])
        return assemble(action, policy, **kwargs)
    def stop(execution):
        raise primary
    monkeypatch.setattr(services, 'admitted_worker_host', authenticate_host)
    monkeypatch.setattr(services, 'driver_resources', assemble_resources)
    monkeypatch.setattr(driver.DataflowExecution, 'start', stop)
    with pytest.raises(ValueError) as caught:
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(memory_bytes=256 << 20)):
            data.range(1).take_all(max_rows=1, max_bytes=4096)
    assert caught.value is primary
    assert len(assembled) == 1 and all(value is assembled[0] for value in admitted)


@pytest.mark.parametrize('checkpoint_due', [False, True])
def test_pump_resolves_consumed_progress_and_cut_before_any_work_dispatch(monkeypatch, checkpoint_due):
    from demiflow.execution.action_driver import chunk_domains
    ex = driver_double()
    calls = []
    ex._closed = ex._cancelled = ex._waiting_for_fit = ex._stopping = False
    ex._started = True
    ex._state, ex._pending_events, ex._confirmed_rows = 'running', 0, 0
    ex._terminal = SimpleNamespace(drain_releases=lambda: calls.append('borrowers'))
    ex._poll_completed_save = lambda: None
    ex._check_stop = lambda: None
    ex._renew_workers = lambda: calls.append('renew')
    ex._poll_control = lambda deadline: (calls.append('poll') or 1, 0)
    ex._retry_source_windows = lambda: calls.append('existing-source-credit')
    ex._chunk_domains = {'original': {}}
    ex._advance_chunk_frontier = lambda domain: calls.append('consumed-progress')
    ex._checkpoint_progress = lambda: 3
    ex._checkpoint_pending_work_count = lambda: 1
    ex._checkpoint_at = time.monotonic()
    ex._physical = SimpleNamespace(policy=object())
    def due(**kwargs):
        assert calls[-1] == 'consumed-progress' and kwargs['progress_rows'] == 3
        calls.append('checkpoint-policy')
        return checkpoint_due
    ex._checkpoint = SimpleNamespace(should_checkpoint=due)
    ex.request_checkpoint = lambda: calls.append('request-cut')
    ex._retire_confirmed_whole_completions = lambda: calls.append('retire-completions')
    ex._advance_cut = lambda: calls.append('advance-cut')
    ex._dispatch_pending_whole = lambda: calls.append('dispatch-whole')
    monkeypatch.setattr(chunk_domains, 'dispatch_pending', lambda value: calls.append('dispatch-chunk'))
    ex._pump_once(deadline_ms=1)
    assert calls == ['borrowers', 'renew', 'poll', 'existing-source-credit',
                     'consumed-progress', 'checkpoint-policy'] + (
                         ['request-cut'] if checkpoint_due else []) + [
                     'retire-completions', 'advance-cut', 'dispatch-whole', 'dispatch-chunk']


@pytest.mark.parametrize('terminal_remains_open', [False, True])
def test_deferred_cleanup_failure_cannot_skip_other_original_exit_owners(monkeypatch, terminal_remains_open):
    import threading
    from demiflow.execution.hosts import thread
    calls, owners = [], []
    class Deferred:
        def __init__(self, *, target, args, **kwargs):
            self.target, self.args = target, args
        def start(self):
            pass
        def is_alive(self):
            return True
    monkeypatch.setattr(threading, 'Thread', Deferred)
    monkeypatch.setattr(thread, 'live_thread_units', lambda provider: [object()])
    ex = driver_double()
    ex._policy = SimpleNamespace(provider='local', worker_mode='thread')
    ex._services = SimpleNamespace(resources=SimpleNamespace(provider=object()))
    ex._action = SimpleNamespace(context=SimpleNamespace(
        quarantine_worker=lambda owner, **kwargs: owners.append(owner)))
    ex._scheduler = SimpleNamespace(physical_exit_confirmed=False)
    terminal_error = OSError('original terminal mapping still open')
    def terminal_close():
        calls.append('terminal')
        if calls.count('terminal') == 1 or terminal_remains_open:
            raise terminal_error
    ex._terminal = SimpleNamespace(close=terminal_close)
    def drain():
        calls.append('drain')
        raise OSError('original worker drain needs reconciliation')
    endpoint = SimpleNamespace(closed=lambda: False, drain=lambda **kwargs: drain(),
        retire_transport_readers=lambda **kwargs: calls.append('transport'))
    ex._endpoints = {'original': endpoint}
    ex._endpoint_drain_order = lambda: (endpoint,)
    def observe(value):
        calls.append('observations')
    ex._drain_worker_observations = observe
    def scheduler_close(**kwargs):
        calls.append('actual-exit')
        ex._scheduler.physical_exit_confirmed = True
    ex._scheduler.close = scheduler_close
    ex._close_owned_handles = lambda **kwargs: calls.append('owned-handles')
    assert ex._defer_live_thread_cleanup() is True
    owner, = owners
    if terminal_remains_open:
        with pytest.raises(OSError) as caught:
            owner.target(*owner.args)
        assert caught.value is terminal_error and ex._deferred_cleanup_error is terminal_error
    else:
        owner.target(*owner.args)
    assert calls == ['terminal', 'drain', 'observations', 'transport', 'actual-exit',
                     'terminal', 'observations'] + ([] if terminal_remains_open else ['owned-handles'])
    assert ex._endpoints['original'] is endpoint


def test_completed_custody_cleanup_visits_all_roots_and_retains_failed_original_owner():
    from test_runtime_v3_c import make
    ex = driver_double()
    first, second = make('ArtifactRef'), make('ArtifactRef', digest='b' * 64, key='other')
    calls = []
    failure = OSError('original completion root is still owned')
    def release(ref, *, owner):
        assert owner == 'original-owner'
        calls.append(ref)
        if len(calls) == 1:
            raise failure
        return SimpleNamespace(present=None, charged_bytes=0)
    ex._store = SimpleNamespace(release_closure=release)
    completion = SimpleNamespace(chunk=None, sinks={'a': first, 'b': second})
    item = dict(completion=completion, ref='original-inline', owner='original-owner', hold_released=False)
    with pytest.raises(OSError) as caught:
        ex._release_completion_custody(item)
    assert caught.value is failure and calls == [first, second] and not item['hold_released']
    ex._release_completion_custody(item)
    assert calls == [first, second, first, second] and item['hold_released']


def test_cleanup_control_errors_preserve_primary_without_skipping_received_siblings():
    ex = driver_double()
    events = [SimpleNamespace(kind='progress', work_id=str(i)) for i in range(3)]
    ex._polled_events, ex._control_residency = deque(events), None
    calls = []
    primary, additional = KeyboardInterrupt('original interrupted cleanup'), OSError('other original cleanup')
    def validate(event):
        calls.append(event.work_id)
        if event is events[0]:
            raise primary
        if event is events[1]:
            raise additional
    ex._validate_event = validate
    ex._handle_event = lambda event: calls.append('handled-' + event.work_id)
    assert ex._settle_polled_controls() is primary
    assert calls == ['0', '1', '2', 'handled-2']
    assert any('other original cleanup' in note for note in primary.__notes__)
    assert not ex._polled_events


def test_capture_control_budget_refusal_precedes_any_checkpoint_record():
    from demiflow.execution.action_driver.checkpoint_capture import CaptureRound
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from test_runtime_v3_c import make
    ex = SimpleNamespace(_action=SimpleNamespace(action_id='action'), _polled_events=deque(),
                         _restore_image=None)
    for field in _RETAINED_FIELDS:
        setattr(ex, field, None if field == '_chunk_gc_cursor' else {})
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18)
    ex._control_residency = DriverControlResidency(ex, budget)
    ex._freeze_capture_progress = lambda: pytest.fail('Capture began without control room')
    work = make('PartitionWork')
    owner = ('allocation', 'boot', 1)
    # Other live control owners consume the original room. No persistence or
    # physical owner is acquired merely because capture wants to make progress.
    hold = budget.acquire(('other',), budget.capacities['control'] - budget.usage()['control'] - 1,
                          lane='control')
    assert hold is not None
    with pytest.raises(DataflowError, match='original control owner'):
        CaptureRound(ex, {work.work_id: work}, {work.work_id: owner})
    hold.release()
    ex._control_residency.close()
    assert not any(budget.usage().values())


def test_capture_and_storage_round_metadata_remains_charged_until_final_retirement():
    from demiflow.execution.action_driver.checkpoint_storage import StoragePauseRound
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    ex = SimpleNamespace(_action=SimpleNamespace(action_id='action'), _polled_events=deque())
    for field in _RETAINED_FIELDS:
        setattr(ex, field, None if field == '_chunk_gc_cursor' else {})
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18)
    residency = DriverControlResidency(ex, budget)
    before = residency.retained_bytes()
    pause = StoragePauseRound.__new__(StoragePauseRound)
    pause.generation = {'revision': 1, 'confirmed_commit_id': 'original'}
    pause.pause_id, pause.bindings = 'pause', (('allocation', 'boot', 'work', 1, 1),)
    pause.commands = {'allocation': {'kind': 'checkpoint_storage_pause', 'work_id': 'work'}}
    pause.resume_commands = {'allocation': {'kind': 'checkpoint_storage_resume', 'work_id': 'work'}}
    pause.sent = pause.resume_sent = pause.quiesced = pause.resumed = {'allocation'}
    pause.result = {'removed': 1, 'blocked': 0}
    residency.reserve_retained(pause.control_state())
    ex._last_storage_pause = pause
    assert residency.retained_bytes() > before
    assert residency._retained.size >= residency._base + residency.retained_bytes()
    residency.close()
    assert ex._last_storage_pause is None and not any(budget.usage().values())


def test_public_control_wait_rotates_original_endpoints_without_poll_or_private_reads():
    calls = []
    class PublicEndpoint:
        def __init__(self, name): self.name = name
        def wait_control(self, *, deadline_ms): calls.append((self.name, deadline_ms))
        def __getattr__(self, name): pytest.fail('Driver read private carrier field ' + name)
    ex = driver_double()
    ex._services = SimpleNamespace(journal_service=SimpleNamespace(reply_waitable=lambda: None))
    ex._endpoints = {key: PublicEndpoint(key) for key in ('first', 'second')}
    ex._wait_endpoint_index = 0
    for pause in (0, .002, .001, .002): ex._wait_for_control(pause)
    assert calls == [('first', 2), ('second', 1), ('first', 2)]


def test_receive_retirement_failure_keeps_parent_services_and_independent_retry():
    ex = driver_double()
    ex._terminal = ex._channels = None
    calls = []
    failure = OSError('original receive hold still owned')
    def refuse(**kwargs):
        calls.append('first')
        raise failure
    ex._endpoints = {'first': SimpleNamespace(retire_receive_buffers=refuse),
        'second': SimpleNamespace(retire_receive_buffers=lambda **kw: calls.append('second'))}
    ex._retain_cleanup_obligation = lambda: calls.append('retain')
    # Deliberately no _services: failure must precede any parent service access.
    with pytest.raises(OSError) as caught:
        ex._close_owned_handles(physical_closed=True, deadline_ms=100)
    assert caught.value is failure and calls == ['first', 'second', 'retain']
    assert any('receive ownership' in note for note in failure.__notes__)


def _completion_reservation_case(monkeypatch, *, proof=True):
    from test_d14_boundary_proof import fixture
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.contracts.control_memory import CompletionFormatBound
    bounds, store, graph, physical, cut, works, _ = fixture()
    ex, budget = _metric_driver(store, bounds)
    value = CompletionFormatBound(1024, 2048, 8192, 4096) if proof else None
    monkeypatch.setattr(capabilities, 'whole_completion_bound', lambda *a, **kw: value)
    work = works['p']; owner = cut.work_assignments[work.work_id]
    lease = SimpleNamespace(allocation_id=owner[0], boot_id=owner[1])
    return ex, budget, work, owner, lease, dict(graph=graph, physical=physical, stage=physical.stages[0])


def test_whole_completion_reservation_follows_same_pending_owner_until_actual_retirement(monkeypatch):
    ex, budget, work, owner, lease, inputs = _completion_reservation_case(monkeypatch)
    control = ex._control_residency
    control.reserve_completion(work, lease, **inputs)
    reservation = control._completion_reservations[work.work_id]
    hold = reservation['hold']
    control.reserve_completion(work, lease, **inputs)
    assert control._completion_reservations[work.work_id]['hold'] is hold and hold.size == 8192
    control.bind_completion(work, owner=owner)
    control.check_completion(work, owner=owner, encoded_bytes=1024)
    with pytest.raises(DataflowError, match='FENCED'):
        control.check_completion(work, owner=(*owner[:2], owner[2] + 1), encoded_bytes=1)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        control.check_completion(work, owner=owner, encoded_bytes=1025)
    with pytest.raises(DataflowError, match='FENCED'):
        control.reserve_completion(work, SimpleNamespace(allocation_id=owner[0], boot_id='other'), **inputs)
    ex._pending_completions[work.work_id] = {'completion': object()}
    control.adopt_completion(work.work_id)
    # An opaque DTO here proves the retained walker excludes only the adopted
    # completion already covered by the same reserved peak.
    assert control.retained_bytes() > 0
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'): control.retire_completion(work.work_id)
    assert not hold.released
    del ex._pending_completions[work.work_id]
    control.retire_completion(work.work_id)
    assert hold.released and not control._completion_reservations
    control.close()
    assert sum(budget.usage().values()) == 0


def test_unknown_whole_completion_bound_never_acquires_or_dispatches(monkeypatch):
    ex, budget, work, owner, lease, inputs = _completion_reservation_case(monkeypatch, proof=False)
    before = sum(budget.usage().values())
    with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
        ex._control_residency.reserve_completion(work, lease, **inputs)
    assert sum(budget.usage().values()) == before and not ex._control_residency._completion_reservations
    ex._control_residency.close()


def test_completion_hold_release_failure_retains_original_retry(monkeypatch):
    ex, budget, work, owner, lease, inputs = _completion_reservation_case(monkeypatch)
    control = ex._control_residency
    control.reserve_completion(work, lease, **inputs)
    item = control._completion_reservations[work.work_id]
    hold = item['hold']; original_release = type(hold).release
    error = OSError('same reservation release pending')
    def release(value):
        if value is hold: raise error
        return original_release(value)
    monkeypatch.setattr(type(hold), 'release', release)
    with pytest.raises(OSError) as caught: control.retire_completion(work.work_id)
    assert caught.value is error and control._completion_reservations[work.work_id] is item
    assert not hold.released
    monkeypatch.setattr(type(hold), 'release', original_release)
    control.retire_completion(work.work_id)
    control.close()
    assert sum(budget.usage().values()) == 0


def test_driver_work_metadata_uses_real_cut_and_prior_ack_not_pending_completion(monkeypatch):
    from test_module_13_work_residency import setup
    from test_module_13_input_gap_contracts import bare
    from demiflow.execution.action_driver.durable_residency import DurableResidency
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    physical, store, old_cut, previous, _, p, q = setup()
    ex, budget = _metric_driver(store, physical.bounds)
    ex._restore_image = previous
    ex._works = {p.work_id: p, q.work_id: q}
    ex._pending_completions[q.work_id] = {'completion': 'unACKed', 'released': True}
    residency = object.__new__(DurableResidency)
    residency._exchange = SimpleNamespace(finite_seals={}, parked_snapshot=lambda: {}, edge_eoi=(), satisfied_inputs=())
    ex._durable_residency = residency
    ex._checkpoint = SimpleNamespace(satisfied_splits=lambda: ())
    inputs = ex._durable_metadata_inputs(True, owners=dict(old_cut.work_assignments), chunk_frontiers={})
    assert inputs['completed_work_ids'] == {p.work_id}
    assert inputs['active_work_assignments'] == {q.work_id: (q, ('allocation', 'boot', 2))}
    owner, _ = bare(physical, store)
    owner._last_image = previous; owner._previous_owner = None; owner._sequence = 1; owner._route_epoch = 1
    owner._participants = tuple(compute_participant_id(s.stage_id, part) for s in physical.stages for part in s.partitions)
    seen = []
    monkeypatch.setattr(type(owner), '_register_storage', lambda self, pending, *a: seen.append(pending.request))
    cut = owner.begin(final=False, work_specs=dict(old_cut.work_specs), work_assignments=dict(old_cut.work_assignments),
        completed_work={}, chunk_frontiers={}, handoff_completions={}, participants=old_cut.participants, residency_inputs=inputs)
    assert seen == [cut] and owner._pending[cut.cut_id].residency['active_partitions'] == ['q']
    owner.update_residency(cut, residency_inputs=inputs)
    assert owner._pending[cut.cut_id].residency['completed_work_ids'] == [p.work_id]
    ex._control_residency.close()
    assert sum(budget.usage().values()) == 0


def test_business_frontier_seals_explicit_actual_saver_sets_before_send():
    from test_d14_boundary_proof import fixture, evidence
    from demiflow.execution.action_driver.checkpoint_capture import CaptureRound
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_captured, decode_checkpoint_frontier_command
    from demiflow.execution.contracts.dataflow import thaw_json
    bounds, store, graph, physical, cut, works, boundaries = fixture()
    events = evidence(boundaries, cut, graph, bounds)
    producer, receiver = works['p'].work_id, works['c'].work_id
    stream = boundaries[receiver]['inputs'][0]['stream']
    calls = []
    e = SimpleNamespace(_physical=physical, _works=cut.work_specs, _bounds=bounds,
        _control_residency=None,
        _exchange=SimpleNamespace(gap_coverage=lambda **kw:dict(deliveries=(),uncovered={'blocks':[]})),
        _checkpoint=SimpleNamespace(required_gap_coverage=lambda *a,**kw:dict(kind='edge',through_route=0,blocks=[]),
            seal_gap_savers=lambda *a, **kw: calls.append(('seal', kw))),
        _endpoints={cut.work_assignments[receiver][0]: SimpleNamespace(
            send_checkpoint_frontier=lambda value: calls.append(('send', decode_checkpoint_frontier_command(value, bounds=bounds))))})
    capture = object.__new__(CaptureRound)
    capture.parked_frontiers = {}
    capture.unstarted_frontiers = {}
    from demiflow.execution.action_driver.gap_handoff import GapHandoff
    capture.gaps = GapHandoff(capture)
    capture.execution, capture.cut, capture.chunk = e, cut, False
    capture.captured = {producer: decode_checkpoint_captured(events[producer], bounds=bounds)['output_frontier']}
    capture.boundary_digests = {receiver: events[receiver].payload['boundary_digest']}
    capture.input_boundaries = {receiver: {'streams': [{'stream': stream}]}}
    capture.completion_frontiers = {}
    capture.registrations = {receiver: SimpleNamespace(capture_id=events[receiver].payload['capture_id'])}
    capture._forward(receiver, producer)
    assert [name for name, _ in calls] == ['seal', 'send']
    sets = calls[0][1]['saver_sets']
    assert len(sets) == 1 and sets[0]['members'] == [] and sets[0]['closed'] is True
    assert thaw_json(calls[1][1]['saver_sets']) == sets
    def refuse(*args, **kwargs): raise DataflowError('CAPACITY_PENDING', 'Original material saver not adopted')
    e._checkpoint.seal_gap_savers = refuse
    capture.gaps.closed.clear()
    capture._forward(receiver, producer)
    assert capture.gaps.waiting == {(receiver,producer)} and len(calls) == 2


def test_completion_lane_floor_and_existing_holds_refuse_before_dispatch(monkeypatch):
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.contracts.control_memory import CompletionFormatBound
    ex, budget, work, owner, lease, inputs = _completion_reservation_case(monkeypatch)
    control = ex._control_residency
    # Total capacity is sufficient, but the original completion lane is not.
    peak = budget.capacities['completion'] + 1
    monkeypatch.setattr(capabilities, 'whole_completion_bound', lambda *a, **kw: CompletionFormatBound(1024, 2048, peak, peak))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'): control.reserve_completion(work, lease, **inputs)
    assert not control._completion_reservations
    monkeypatch.setattr(capabilities, 'whole_completion_bound', lambda *a, **kw: CompletionFormatBound(1024, 2048, 8192, 4096))
    other = budget.acquire(('actual-other-reply',), budget.capacities['completion'] - 4096, lane='completion')
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'): control.reserve_completion(work, lease, **inputs)
    assert not control._completion_reservations and not other.released
    other.release(); control.reserve_completion(work, lease, **inputs)
    assert control._completion_reservations[work.work_id]['hold'].lane == 'completion'
    control.close()
    assert not any(budget.usage().values())


@pytest.mark.parametrize('fault', [None, 'not_satisfied', 'foreign_work', 'missing_custody'])
def test_actual_take_range_matches_same_13_cut_and_rejects_invented_consumption(fault):
    from test_module_13_terminal_prefix import setup
    from demiflow.execution.action_driver.chunk_domains import terminal_satisfaction
    from demiflow.execution.checkpoint.drained import qualify_terminal
    from demiflow.execution.contracts.terminal_prefix import CONSUMPTION_SCHEMA, terminal_satisfaction_digest
    from demiflow.execution.contracts.dataflow import thaw_json
    owner, cut, completions, expected = setup()
    work = next(iter(cut.work_specs.values()))
    ex, budget = _metric_driver(owner._store, owner._physical.bounds)
    ex._graph, ex._physical, ex._action = owner._boundary_graph(), owner._physical, owner._action
    ex._limit = ex._terminal_seen = 1
    ex._confirmed_rows = 0; ex._restore_image = None
    ex._chunk_domains = {work.chunk.domain_id: dict(released_position=(0, 0), next_delivery=(0, 0),
        retained={}, completed={(0, 0): dict(work=work, completion=completions[work.work_id])})}
    fact = dict(work_id=work.work_id, domain_id=work.chunk.domain_id, sink_id='sink',
        chunk=dict(split_ordinal=0, chunk_ordinal=0), consumed_range=(0, 1), total_rows=2)
    if fault == 'not_satisfied': ex._terminal_seen = 0
    if fault == 'foreign_work': fact['work_id'] = 'other'
    ex._terminal = SimpleNamespace(output_custody=lambda key: None if fault == 'missing_custody' else fact)
    try:
        if fault:
            with pytest.raises(DataflowError, match='FENCED'): terminal_satisfaction(ex)
        else:
            actual = terminal_satisfaction(ex)
            assert terminal_satisfaction_digest(actual, bounds=ex._bounds) == terminal_satisfaction_digest(expected, bounds=ex._bounds)
            consumption = dict(thaw_json(actual), schema=CONSUMPTION_SCHEMA, cut_id=cut.cut_id)
            prefix, members, _, _ = qualify_terminal(owner, cut, completions, consumption)
            assert prefix['ranges'][0]['end'] == 1 and prefix['ranges'][0]['total_rows'] == 2
            assert len(members) == 1 and prefix['prior_ack'] is None
    finally:
        ex._control_residency.close()
        assert not any(budget.usage().values())


def test_driver_renewal_uses_actual_08_socket_and_09_applied_receipt(monkeypatch):
    import socket
    import threading
    from test_runtime_v3_c import make
    from test_runtime_v3_x import make_bounds
    from demiflow.execution.hosts.endpoints import LocalHostEndpoint
    from demiflow.execution.hosts.lease_renewal import application_reply
    from demiflow.execution.hosts.worker_bootstrap import send_message, recv_message, ControlFrameReader
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from demiflow.execution.scheduler import placement
    now = int(time.time() * 1000)
    lease = make('WorkerLease', expires_at_ms=now + 500)
    bounds = make_bounds()
    worker = object.__new__(WorkerJournalClient)
    worker._root = worker; worker._physical_lease = lease; worker._last_lease_renewal = None
    worker._bounds = bounds; worker._lock = threading.RLock()
    worker._grant = lambda: dict(run_id='run', attempt=1, fence='fence')
    endpoint = object.__new__(LocalHostEndpoint)
    endpoint._lease = lease; endpoint._lease_renewal = None; endpoint._activated = True
    endpoint._activity_generation = 0
    endpoint._sent_activity_generation = 0
    endpoint._activity_send_unknown = False
    endpoint._closed_flag = endpoint._cleanup_completed = False
    endpoint._assignment = SimpleNamespace(run_id='run', attempt=1, fence='fence')
    endpoint._services = SimpleNamespace(bounds=bounds); endpoint._control_residency = None
    endpoint._events = deque(); endpoint._stop_pending = None
    endpoint._allocation_id, endpoint._boot_id = lease.allocation_id, lease.boot_id
    endpoint._transport_endpoint = endpoint._work_binding = endpoint._work_dispatch = None
    endpoint._work_started = False
    endpoint.flush_business = endpoint.deliver_pending_journal_replies = lambda: None
    left, right = socket.socketpair(); reader = ControlFrameReader(left, timeout_s=1)
    endpoint._write_process_control = lambda message, deadline: send_message(left, message)
    endpoint._read_control = lambda max_messages, deadline: reader.read_ready(max_messages=max_messages)
    endpoint._wait_for_process_control = lambda remaining: time.sleep(min(.002, remaining))
    failures = []
    def serve():
        try:
            frame = recv_message(right, deadline=time.monotonic() + 2)
            response = application_reply(SimpleNamespace(receive=worker.renew_lease), frame['command'], bounds=bounds)
            send_message(right, response)
        except BaseException as error: failures.append(error)
    thread = threading.Thread(target=serve); thread.start()
    ex = driver_double()
    ex._cancelled = False; ex._began_at = time.monotonic()
    ex._policy = SimpleNamespace(control_timeout_ms=400); ex._bounds = SimpleNamespace(timeout_ms=5000)
    ex._scheduler = SimpleNamespace(leases={lease.allocation_id: lease})
    ex._endpoints = {lease.allocation_id: endpoint}
    calls = []
    def sync(renewed):
        assert worker._physical_lease == endpoint.execution_view().lease == renewed
        assert ex._scheduler.leases[lease.allocation_id] is lease
        calls.append(renewed)
    ex._services = SimpleNamespace(clock_ms=lambda: now, journal_service=SimpleNamespace(renew_worker=sync))
    monkeypatch.setattr(placement, 'lease_ttl_ms', lambda policy: 2000)
    try:
        ex._renew_workers()
        assert len(calls) == 1 and ex._scheduler.leases[lease.allocation_id] is calls[0]
        assert calls[0].expires_at_ms == now + 2000
    finally:
        left.close(); right.close(); thread.join(timeout=2)
    assert not failures and not thread.is_alive()


def test_whole_projection_freezes_owner_order_before_scheduler_and_reuses_exact_restore():
    from dataclasses import replace
    from test_runtime_v3_c import make
    stage = _whole_stage('stage', 1, 1)
    ex = _whole_driver((stage,))
    refs = (make('ArtifactRef', digest='f' * 64), make('ArtifactRef', digest='a' * 64))
    calls = []
    def project(work, *, parked_channels):
        assert parked_channels == {}
        assert not work.input_refs
        calls.append('11')
        return refs
    def validate(work, *, image=None):
        calls.append(('13', work, image))
        assert work.input_refs == refs
        return work
    ex._exchange.whole_input_refs = project
    ex._checkpoint.validate_whole_work_inputs = validate
    work, = ex._whole_runnable_cohort()
    assert work.input_refs == refs and calls[0] == '11' and calls[1] == ('13', work, None)
    ex._restore_image = SimpleNamespace(commit_id='original-ack', cut=SimpleNamespace(work_specs={work.work_id: work}), completed_work={})
    ex._restore_indexes = {'original-ack': dict(image=ex._restore_image, members=(dict(work=work),))}
    ex._exchange.whole_input_refs = lambda work: pytest.fail('Restored work was reconstructed from current inputs')
    assert ex._fixed_whole_work(stage, stage.partitions[0]) is work
    assert calls[-1] == ('13', work, ex._restore_image)
    ex._restore_image = None
    def pending(work, **kwargs): raise DataflowError('CAPACITY_PENDING', 'Original parked typed carrier not ready')
    ex._exchange.whole_input_refs = pending
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'): ex._whole_runnable_cohort()
    assert ex._whole_pending and not ex._phase_work_assignments


def test_dispatch_refuses_missing_completion_proof_before_restore_or_business_io(monkeypatch):
    ex, budget, work, owner, lease, inputs = _completion_reservation_case(monkeypatch, proof=False)
    ex._graph, ex._physical = inputs['graph'], inputs['physical']
    ex._endpoints = {lease.allocation_id: object()}
    ex._services = SimpleNamespace(journal_service=object())
    # No scheduler/store write ports exist: the original proof must fail first.
    with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
        ex._dispatch_work(lease, inputs['stage'], work)
    assert not ex._phase_work_assignments and not ex._work_restore_refs
    assert not ex._control_residency._completion_reservations
    ex._control_residency.close()
    assert not any(budget.usage().values())


def test_terminal_proof_failure_still_stops_all_independent_admission_owners(monkeypatch):
    from demiflow.execution.action_driver import chunk_domains
    ex = driver_double()
    ex._stopping = False; ex._state = 'running'; ex._terminal_satisfaction = None
    ex._terminal = SimpleNamespace(publication_progress=lambda: None)
    ex._chunk_domains = {'original': {}}; ex._limit = ex._terminal_seen = 1
    ex._action = SimpleNamespace(action_id='action', context=SimpleNamespace(limits={'cancel_grace_s': 1}))
    ex._start_checkpoint_deadline = lambda: None
    ex._current_work_endpoints = lambda: {}
    ex._completed_allocations = lambda workers: set()
    calls = []
    ex._scheduler = SimpleNamespace(cancel_ready=lambda: calls.append('ready'))
    ex._services = SimpleNamespace(execution_shares=None,
        journal_service=SimpleNamespace(stop_model_admission=lambda reason: calls.append('model')))
    ex._fit = SimpleNamespace(cancel=lambda: calls.append('fit'))
    error = DataflowError('FENCED', 'Original consumption is not provable')
    def refuse(execution): raise error
    monkeypatch.setattr(chunk_domains, 'terminal_satisfaction', refuse)
    with pytest.raises(DataflowError) as caught: ex.satisfy_terminal()
    assert caught.value is error and ex._stopping and ex._terminal_satisfaction is None
    assert calls == ['ready', 'model', 'fit']


def _memory_retirement_case():
    from dataclasses import replace
    from test_module_13_terminal_prefix import setup
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_chunk_work_id, compute_participant_id
    owner, cut, completions, _ = setup()
    base = next(iter(cut.work_specs.values()))
    domain = base.chunk.domain_id
    policy = replace(owner._physical.chunk_policies[domain], handoff_mode='memory_incremental', max_pending_chunks=1, max_chunk_spill_bytes=0)
    physical = replace(owner._physical, chunk_policies={domain:policy},
        bounds=replace(owner._physical.bounds, max_control_bytes=64 * 1024**2, max_state_bytes=64 * 1024**2),
        exchanges=tuple(replace(e,mode='memory_incremental') for e in owner._physical.exchanges))
    source = PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id(owner._action.action_id, physical.plan_revision, 'stage-p', 'p'),
        'stage-p', 'p', policy.source_split_ids, ())
    state = dict(retained={}, memory_retirements={}, released_position=(0,0), next_delivery=(0,0),
                 source_closed=False, last_ready=None)
    calls, custody = [], {}
    endpoint = SimpleNamespace(worker_identity=('source-a','source-b'),
        logical_worker_identity=(('source-a','source-b'),(source.work_id,1)),
        send_business=lambda value:calls.append(('consumed',value)), flush_business=lambda:None)
    ex = SimpleNamespace(_physical=physical, _action=owner._action, _bounds=physical.bounds,
        _restore_image=None, _control_residency=None, _chunk_domains={domain:state},
        _works={source.work_id:source}, _phase_work_assignments={source.work_id:('source-a','source-b',1)},
        _pending_completions={}, _work_restore_refs={}, _started_works=set(), _contributions={},
        _endpoints={'source-a':endpoint},
        _scheduler=SimpleNamespace(retire_memory_releases=lambda **kw:calls.append(('retired',kw))),
        _exchange=SimpleNamespace(release_chunk_material=lambda **kw:calls.append(('peer',kw)),can_cut=lambda **kw:True),
        _terminal=SimpleNamespace(output_custody=lambda key:custody.get(key)),
        request_checkpoint=lambda:calls.append(('checkpoint',None)))
    def append(ordinal):
        chunk = replace(base.chunk, chunk_ordinal=ordinal,
            start_cursor=replace(base.chunk.start_cursor,next_sequence=ordinal*2,offset={'index':ordinal*2}),
            end_cursor=replace(base.chunk.end_cursor,next_sequence=ordinal*2+2,offset={'index':ordinal*2+2}))
        work = replace(base,chunk=chunk,work_id=compute_chunk_work_id(owner._action.action_id,
            physical.plan_revision,base.stage_id,base.partition_id,domain,0,ordinal))
        completion = replace(next(iter(completions.values())),work_id=work.work_id,chunk=chunk,
            participant_id=compute_participant_id(work.stage_id,work.partition_id,work_id=work.work_id))
        item = dict(completion=completion,ref='original-inline-digest',owner='original-completion',
                    released=True,committed=False,hold_released=False)
        ex._works[work.work_id]=work; ex._phase_work_assignments[work.work_id]=(completion.allocation_id,completion.boot_id,completion.assignment_epoch)
        ex._pending_completions[work.work_id]=item
        entry=dict(chunk=chunk,work=work,completion=completion,source_owner=(source.work_id,('source-a','source-b',1)),
                   source_ref='original-inline-source-digest',source_hold='original-source-holder')
        state['retained'][(0,ordinal)]=entry;state['next_delivery']=(0,ordinal+1)
        custody[work.work_id]=dict(work_id=work.work_id,domain_id=domain,
            chunk=dict(domain_id=domain,split_ordinal=0,chunk_ordinal=ordinal),source=chunk,sink_id='sink',
            total_rows=2,consumed_range=(0,2),read_rows=2,end_of_output=True,complete=True,
            manifest={'total_rows':2},held='accepted',prepared=())
        return work,item
    return ex,state,calls,append


def test_memory_w_cycles_without_ack_and_retains_original_custody():
    from demiflow.execution.action_driver.chunk_domains import _retire_confirmed_memory,memory_retirement_facts
    ex,state,calls,append=_memory_retirement_case()
    original=[]
    for ordinal in range(3):
        work,item=append(ordinal);original.append(item)
        _retire_confirmed_memory(ex,work.chunk.domain_id)
        assert not state['retained'] and state['released_position']==(0,ordinal+1)
        assert work.work_id not in ex._works and work.work_id not in ex._pending_completions
    facts=memory_retirement_facts(ex)
    assert len(facts)==3 and all(not item['committed'] and not item['hold_released'] for item in original)
    assert [kind for kind,_ in calls].count('retired')==3
    assert all(value['work_id']==facts[0].source_work_id and value['assignment_epoch']==1
               for kind,value in calls if kind=='consumed')
    assert all(f.source_ref is None for f in facts)  # Inline identity is not an artifact authority.
    for fact,item in zip(facts,original):
        value=item['completion']
        assert fact.schema=='demiflow.memory_retirement.v2'
        assert fact.terminal_completion is value and fact.terminal_work.work_id==value.work_id
        assert dict(fact.terminal_binding)==dict(allocation_id=value.allocation_id,
            boot_id=value.boot_id,assignment_epoch=value.assignment_epoch)


@pytest.mark.parametrize('blocked', ['work','peer','custody'])
def test_memory_w_waits_for_each_real_owner(blocked):
    from demiflow.execution.action_driver.chunk_domains import _retire_confirmed_memory
    ex,state,calls,append=_memory_retirement_case();work,item=append(0)
    if blocked=='work':item['released']=False
    elif blocked=='peer':ex._exchange.can_cut=lambda **kw:False
    else:ex._terminal.output_custody=lambda key:None
    _retire_confirmed_memory(ex,work.chunk.domain_id)
    assert state['released_position']==(0,0) and work.work_id in ex._works
    assert not state['memory_retirements'] and not any(kind=='retired' for kind,_ in calls)


def test_memory_ack_cleanup_retries_same_transferred_owner():
    from demiflow.execution.action_driver.chunk_domains import _retire_confirmed_memory,acknowledge_memory_retirements
    ex,state,calls,append=_memory_retirement_case();work,item=append(0)
    _retire_confirmed_memory(ex,work.chunk.domain_id)
    chunk=work.chunk
    output=SimpleNamespace(domain_id=chunk.domain_id,sink_id='sink',
        start_cursors={chunk.start_cursor.split_id:chunk.start_cursor},
        end_cursors={chunk.end_cursor.split_id:chunk.end_cursor})
    image=SimpleNamespace(chunk_frontiers={chunk.domain_id:SimpleNamespace(released_position=(0,1))},drained_outputs=(output,))
    original=state['memory_retirements'][(0,0)]
    def fail(value):
        assert value is item
        raise DataflowError('UNKNOWN_EFFECT','original output release pending')
    ex._release_completion_custody=fail
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):acknowledge_memory_retirements(ex,image)
    assert state['memory_retirements'][(0,0)] is original and not item['committed']
    ex._release_completion_custody=lambda value:value.update(hold_released=True)
    acknowledge_memory_retirements(ex,image)
    assert not state['memory_retirements'] and item['hold_released'] and not item['committed']


def _restore_index_case():
    from test_module_13_work_residency import setup, bare
    from test_module_13_input_gap_contracts import FakeStore
    from demiflow.execution.contracts.dataflow import CutContribution,RecoveryImage
    from demiflow.execution.contracts.recovery_contract import identity
    physical,_,cut,previous,_,_,work=setup();store=FakeStore()
    contribution=CutContribution(cut.cut_id,cut.participants[0],'boot',(),{}, {},(),(),{},False,
        schema='demiflow.dataflow_cut_contribution.v4',work_id=work.work_id,allocation_id='allocation',assignment_epoch=2)
    image=RecoveryImage(identity('commit2'),cut,(*previous.contributions,contribution),{},(),
        schema='demiflow.dataflow_recovery_image.v5',completed_work=dict(previous.completed_work),
        resume_work_ids=(work.work_id,),material_roots=previous.material_roots,evidence_refs=(),chunk_frontiers={})
    coordinator,_=bare(physical,store);coordinator._last_image=image;coordinator._last_image_origin=('original-ack',1)
    ex=driver_double()
    ex._restore_image=image;ex._restore_indexes={};ex._work_restore_refs={};ex._restored_window_frontiers={}
    ex._physical=physical;ex._bounds=physical.bounds;ex._checkpoint=coordinator;ex._store=store
    ex._policy=physical.policy
    ex._action=coordinator._action;ex._action.context.attempt=1;ex._endpoints={}
    calls=[]
    ex._control_residency=SimpleNamespace(finish_control_step=lambda:None, reserve_retained=lambda *a,**kw:calls.append('reserve'))
    store.retain_closure=lambda ref,**kw:(calls.append(('retain',ref,kw)) or SimpleNamespace(present=True,charged_bytes=0))
    store.release_closure=lambda ref,**kw:(calls.append(('release',ref,kw)) or SimpleNamespace(present=None,charged_bytes=0))
    return ex,work,calls


def test_restore_index_builds_all_verified_members_before_dispatch_and_retains_same_root():
    from demiflow.execution.action_driver.restore_index import prepare,validate_work,release_unused
    ex,work,calls=_restore_index_case()
    binding=prepare(ex)
    assert binding is prepare(ex) and len([c for c in calls if type(c) is tuple and c[0]=='retain'])==1
    state=ex._restore_indexes[ex._restore_image.commit_id]
    assert set(state['refs'])==set(ex._restore_image.resume_work_ids)
    endpoint=SimpleNamespace(execution_view=lambda:SimpleNamespace(activated=True,assignment=SimpleNamespace(restore_index=binding)))
    ex._endpoints={'original':endpoint}
    validate_work(ex,endpoint,work,state['refs'][work.work_id])
    release_unused(ex)
    assert ex._restore_indexes and not any(type(c) is tuple and c[0]=='release' for c in calls)
    from dataclasses import replace
    with pytest.raises(DataflowError,match='FENCED'):
        validate_work(ex,endpoint,work,replace(state['refs'][work.work_id],digest='f'*64))
    ex._endpoints.clear();release_unused(ex)
    assert ex._restore_indexes  # The next phase still uses this original ACK.
    release_unused(ex, physical_closed=True)
    assert not ex._restore_indexes


def test_restore_index_unknown_retention_and_release_preserve_original_owner():
    from demiflow.execution.action_driver.restore_index import prepare,release_unused
    ex,work,calls=_restore_index_case()
    ex._store.retain_closure=lambda *a,**kw:SimpleNamespace(present=None)
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):prepare(ex)
    state=next(iter(ex._restore_indexes.values()));owner=state['owner']
    ex._store.retain_closure=lambda ref,**kw:SimpleNamespace(present=True)
    binding=prepare(ex)
    assert state['held'] and state['owner']==owner
    ex._store.release_closure=lambda ref,**kw:SimpleNamespace(present=True,charged_bytes=0)
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):release_unused(ex,physical_closed=True)
    assert ex._restore_indexes[binding['commit_id']] is state
    ex._store.release_closure=lambda ref,**kw:SimpleNamespace(present=None,charged_bytes=0)
    release_unused(ex,physical_closed=True)
    assert not ex._restore_indexes


@pytest.mark.parametrize('unknown', [False,True])
def test_restore_activation_retires_read_purpose_only_after_original_installed_receipt(monkeypatch,unknown):
    from demiflow.execution.action_driver import restore_index
    ex,work,calls=_restore_index_case();binding=restore_index.prepare(ex)
    lease=SimpleNamespace(allocation_id='allocation',boot_id='boot');stage=SimpleNamespace(occurrences=('source',))
    assignment=SimpleNamespace(restore_index=binding, stages=(stage,), physical_binding={'original': True})
    view=SimpleNamespace(lease=lease,assignment=assignment,activated=False)
    def activate(*a,**kw):
        calls.append('install')
        if unknown:raise DataflowError('UNKNOWN_EFFECT','original Restore receipt pending')
        view.activated = True
    endpoint=SimpleNamespace(execution_view=lambda:view,validate_execution_view=lambda v:None,
        activate=activate,transport_endpoint=lambda **kw:None)
    ex._endpoints={'allocation':endpoint};ex._active_worker_allocations=set();ex._peak_active_workers=0
    journal=SimpleNamespace(register_worker=lambda *a,**kw:calls.append(('register',kw)),
        bind_worker_restore_index=lambda *a,**kw:(calls.append('authorize') or binding),
        retire_worker_restore_index=lambda *a,**kw:calls.append('retire-purpose'))
    ex._services=SimpleNamespace(journal_service=journal)
    ex._scheduler=SimpleNamespace(confirm_physical_binding=lambda lease,binding,**kw:calls.append('confirm-binding'))
    if unknown:
        with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):ex._activate(lease,stage,deadline_ms=1000)
        assert 'retire-purpose' not in calls
        assert [c[1] for c in calls if type(c) is tuple and c[0]=='register']==[dict(business_enabled=False,program_loading=True)]
    else:
        ex._activate(lease,stage,deadline_ms=1000)
        assert calls.index('authorize')<calls.index('install')<calls.index('retire-purpose')
        assert ex._active_worker_allocations=={'allocation'}
    assert ex._restore_indexes[binding['commit_id']]['held']


def _local_limit_report_case():
    from demiflow.execution.contracts import work_satisfaction as ws
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from test_runtime_v3_c import make,bounds
    b=bounds();occ='c'*64;work=make('PartitionWork',work_id=compute_whole_work_id('action',1,'stage','p'),
        stage_id='stage',partition_id='p',source_split_ids=())
    edge=SimpleNamespace(edge_id='input',producer='a'*64,consumer=occ,input_port='in')
    spec=SimpleNamespace(edge_id='input',route_epoch=1,producer_partitions=('producer',),consumer_partitions=('p','other'))
    assignment=SimpleNamespace(action_id='action',plan_id='b'*64,plan_revision=1,
        stages=(SimpleNamespace(stage_id='stage',occurrences=(occ,)),),inputs=(spec,))
    port=dict(occurrence_id=occ,input_port='in')
    facts=ws.make_work_satisfaction(dict(schema=ws.SCHEMA,action_id='action',plan_id='b'*64,plan_revision=1,
        work_id=work.work_id,assignment_epoch=1,kind='local_limit',occurrence_id=occ,limit=1,accepted_rows=1,
        affected_inputs=[port],consumption_frontier=[dict(port=port,
            stream=dict(kind='edge',edge_id='input',route_epoch=1,producer_partition='producer',target_partition='p'),
            coverage=dict(kind='edge',through_route=1,blocks=[]),cursor=None)]),bounds=b)
    commands=[];satisfied=set();checks=[]
    def close(spec,by_partition):
        checks.append(spec.edge_id)
        assert ('input','other') not in satisfied
        return ()  # The original 11 all-consumer predicate keeps its live sibling.
    endpoint=SimpleNamespace(execution_view=lambda:SimpleNamespace(assignment=assignment),
        send_business=lambda c:commands.append(c),flush_business=lambda:None)
    ex=SimpleNamespace(_cancelled=False,_publication_stopping=False,_state='running',_bounds=b,
        _physical=SimpleNamespace(plan_revision=1,exchanges=(spec,)),
        _graph=SimpleNamespace(nodes=(SimpleNamespace(occurrence_id=occ,kernel=SimpleNamespace(kind='LimitOp',configuration={'limit':1})),),edges=(edge,)),
        _phase_work_assignments={work.work_id:('allocation','boot',1)},_work_satisfactions={},
        _control_residency=SimpleNamespace(finish_control_step=lambda:None, reserve_retained=lambda *a,**kw:None),_run_id=lambda:'run',
        _exchange=SimpleNamespace(record_input_satisfied=lambda e,p:satisfied.add((e,p)),close_satisfied_outputs=close),
        _by_partition={},_idle=set())
    event=SimpleNamespace(payload=facts,work_id=work.work_id,allocation_id='allocation',boot_id='boot',assignment_epoch=1)
    return ex,event,endpoint,work,commands,satisfied,checks


def test_local_limit_authorizes_only_reported_port_and_keeps_other_demand():
    from demiflow.execution.action_driver.work_satisfaction import accept_limit
    ex,event,endpoint,work,commands,satisfied,checks=_local_limit_report_case()
    accept_limit(ex,event,endpoint,work);accept_limit(ex,event,endpoint,work)
    assert commands[0]==commands[1] and commands[0]['schema']=='demiflow.terminal_satisfied_control.v2'
    assert satisfied=={('input','p')} and checks==['input','input']
    assert not ex._cancelled and ex._state=='running'


@pytest.mark.parametrize('fault',['cancelled','epoch','sealed_limit','other_port','changed_replay'])
def test_local_limit_refuses_unproven_or_changed_authorization(fault):
    from demiflow.execution.action_driver.work_satisfaction import accept_limit
    from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction
    from demiflow.execution.contracts.dataflow import thaw_json
    ex,event,endpoint,work,commands,satisfied,checks=_local_limit_report_case()
    if fault=='cancelled':ex._cancelled=True
    elif fault=='epoch':event.assignment_epoch=2
    elif fault=='sealed_limit':ex._graph.nodes[0].kernel.configuration['limit']=2
    else:
        if fault=='changed_replay':accept_limit(ex,event,endpoint,work)
        value=thaw_json(event.payload);value.pop('proof_digest')
        if fault=='other_port':
            value['affected_inputs'][0]['input_port']='foreign'
            value['consumption_frontier'][0]['port']['input_port']='foreign'
        else:value['consumption_frontier'][0]['coverage']['through_route']=2
        event.payload=make_work_satisfaction(value,bounds=ex._bounds)
    previous=len(commands)
    with pytest.raises(DataflowError,match='FENCED'):accept_limit(ex,event,endpoint,work)
    assert len(commands)==previous


def test_chunk_stop_finishes_only_the_original_nonresumed_ack():
    ex=driver_double();ex._chunk_domains={'domain':{}}
    ex._publication_stopping=False;ex._stopping=True;ex._publication_resumed=False
    image=object();seen=[];ex._set_result=seen.append
    ex._advance_after_publication(image)
    assert seen==[image]
    ex._publication_resumed=True;ex._cut=object();ex._contributions={'old':object()};ex._checkpoint_requested=False
    ex._advance_after_publication(image)
    assert seen==[image] and ex._cut is None and not ex._contributions and ex._checkpoint_requested


def test_memory_metadata_pressure_keeps_original_w_until_real_checkpoint():
    from demiflow.execution.action_driver.chunk_domains import _retire_confirmed_memory
    ex,state,calls,append=_memory_retirement_case();work,item=append(0)
    def refuse(*args,**kwargs):raise DataflowError('BUDGET_EXCEEDED','original metadata full')
    ex._control_residency=SimpleNamespace(finish_control_step=lambda:None, reserve_retained=refuse)
    _retire_confirmed_memory(ex,work.chunk.domain_id)
    assert state['released_position']==(0,0) and work.work_id in ex._works
    assert calls[-1]==('checkpoint',None) and not state['memory_retirements']
    assert not item['committed'] and not item['hold_released']


def test_stopping_chunk_still_starts_its_original_capture(monkeypatch):
    from demiflow.execution.action_driver import chunk_domains,checkpoint_capture
    ex,state,calls,append=_memory_retirement_case();work,item=append(0)
    ex._checkpoint_requested=False;ex._stopping=True;ex._cancelled=False;ex._publication_stopping=False
    ex._ensure_checkpoint_capacity=lambda:True
    monkeypatch.setattr(chunk_domains,'capture_frontiers',lambda execution:{'original':'frontier'})
    def capture(execution,works,owners,**kw):
        assert execution is ex and works[work.work_id] is work
        assert owners==ex._phase_work_assignments and kw['completed'][work.work_id] is item['completion']
        assert kw['chunk_frontiers']=={'original':'frontier'}
        return SimpleNamespace(cut='original-cut',advance=lambda:calls.append(('capture',None)))
    monkeypatch.setattr(checkpoint_capture,'CaptureRound',capture)
    chunk_domains.start_capture(ex)
    assert ex._cut=='original-cut' and calls[-1]==('capture',None)
    ex._cancelled=True;calls.clear();chunk_domains.start_capture(ex)
    assert not calls


@pytest.mark.parametrize('late_release',[False,True])
def test_actual_advance_cycles_memory_w_without_forcing_checkpoint(monkeypatch,late_release):
    from demiflow.execution.action_driver import chunk_domains
    ex,state,calls,append=_memory_retirement_case()
    ex._cut=None;ex._checkpoint_requested=False;ex._stopping=False
    state.update(ready={},active={},completed={},head_output_rows=2)
    ex._terminal.publication_progress=lambda:None;ex._terminal.replay_pending=False
    pending=deque();ex._terminal.poll_drained_work=lambda:pending.popleft() if pending else None
    monkeypatch.setattr(chunk_domains,'next_phase',lambda execution:None)
    def checkpoint():
        ex._checkpoint_requested=True
        calls.append(('checkpoint',None))
    ex.request_checkpoint=checkpoint
    for ordinal in range(3):
        work,item=append(ordinal)
        state['completed'][(0,ordinal)]=state['retained'].pop((0,ordinal))
        state['next_delivery']=(0,ordinal);state['head_output_rows']=2
        item['released']=not late_release;pending.append(work.work_id)
        chunk_domains.advance(ex,work.chunk.domain_id)
        assert not ex._checkpoint_requested
        if late_release:
            assert state['released_position']==(0,ordinal)
            item['released']=True
            chunk_domains.advance(ex,work.chunk.domain_id)
        assert state['released_position']==(0,ordinal+1) and not state['retained']
    assert len(state['memory_retirements'])==3 and not any(k=='checkpoint' for k,_ in calls)


def test_installed_restore_retries_original_read_retirement_without_reinstall():
    from demiflow.execution.action_driver import restore_index
    ex,work,calls=_restore_index_case();binding=restore_index.prepare(ex)
    lease=SimpleNamespace(allocation_id='allocation',boot_id='boot');stage=SimpleNamespace(occurrences=('source',))
    assignment=SimpleNamespace(restore_index=binding, stages=(stage,), physical_binding={'original': True})
    view=SimpleNamespace(lease=lease,assignment=assignment,activated=False)
    def install(*a,**kw):view.activated=True;calls.append('install')
    endpoint=SimpleNamespace(execution_view=lambda:view,validate_execution_view=lambda v:None,
        activate=install,transport_endpoint=lambda **kw:None)
    ex._endpoints={'allocation':endpoint};ex._active_worker_allocations=set();ex._peak_active_workers=0
    state=ex._restore_indexes[binding['commit_id']]
    def retire(*a,**kw):raise DataflowError('UNKNOWN_EFFECT','original index read retirement pending')
    journal=SimpleNamespace(register_worker=lambda *a,**kw:calls.append(('register',kw)),
        bind_worker_restore_index=lambda *a,**kw:binding,retire_worker_restore_index=retire)
    ex._services=SimpleNamespace(journal_service=journal)
    ex._scheduler=SimpleNamespace(confirm_physical_binding=lambda lease,binding,**kw:calls.append('confirm-binding'))
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):ex._activate(lease,stage,deadline_ms=1000)
    assert state['loading']=={('allocation','boot')} and state['held']
    journal.retire_worker_restore_index=lambda *a,**kw:calls.append('retired')
    ex._activate(lease,stage,deadline_ms=1000)
    assert not state['loading'] and calls.count('install')==1 and calls.count('retired')==1


def test_new_verified_index_refreshes_original_work_carrier_without_reusing_old_snapshot():
    from dataclasses import replace
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.action_driver.restore_index import prepare
    ex,work,calls=_restore_index_case();first=prepare(ex)
    old=ex._restore_image;old_ref=ex._work_restore_refs[work.work_id]
    cut=replace(old.cut,cut_id=identity('cut3'),sequence=old.cut.sequence+1,
        work_assignments={work.work_id:('allocation','boot',3)})
    contributions=tuple(replace(c,cut_id=cut.cut_id,assignment_epoch=3) if c.work_id==work.work_id else c
                        for c in old.contributions)
    newer=replace(old,commit_id=identity('commit3'),cut=cut,contributions=contributions)
    ex._restore_image=ex._checkpoint._last_image=newer
    second=prepare(ex)
    assert second['commit_id']!=first['commit_id'] and ex._work_restore_refs[work.work_id]!=old_ref
    assert ex._restore_indexes[first['commit_id']]['refs'][work.work_id]==old_ref
    assert all(s['held'] for s in ex._restore_indexes.values())
@pytest.mark.parametrize('native,version,image_kind', [
    (True, None, 'none'), (True, None, 'empty'),
    (True, 'current', 'none'), (True, 'current', 'empty'),
    (True, None, 'final'), (False, None, 'none')])
def test_start_gates_native_continuation_even_without_kernel_images(monkeypatch, native, version, image_kind):
    from demiflow.execution.contracts import dataflow as contracts
    from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA, kinds_with
    from demiflow.execution.hosts import configuration, transport_identity
    from test_runtime_v3_c import make

    class Admitted(Exception):
        pass

    calls = []
    def continue_execution(image):
        calls.append('continue')
        raise Admitted

    physical = make('PhysicalDataflow', schema='demiflow.physical_dataflow.v8',
        native_call_schema=NATIVE_WORK_SCOPE_SCHEMA if version else None)
    node = SimpleNamespace(occurrence_id='a' * 64, kind='transform',
        kernel=SimpleNamespace(kind=next(iter(kinds_with('instance'))) if native else 'map', configuration={}))
    graph = SimpleNamespace(nodes=(node,), edges=(), terminals=())
    image = None if image_kind == 'none' else SimpleNamespace(
        schema=contracts.RECOVERY_IMAGE_SCHEMA, cut=SimpleNamespace(final=image_kind == 'final'),
        confirmed_sinks=('result',) if image_kind == 'final' else (), contributions=())
    execution = driver_double()
    execution._prepared, execution._started = True, False
    execution._confirmed_readonly = False
    execution._closed = execution._cancelled = False
    execution._check_stop = lambda: None
    execution._graph, execution._physical = graph, physical
    execution._bounds, execution._policy = physical.bounds, physical.policy
    execution._active_worker_limit = 1
    execution._fit = None
    execution._action = SimpleNamespace(record={'result': None}, replaying=True,
        context=SimpleNamespace(), action_id='action')
    state = SimpleNamespace(open_scope=lambda *args: None)
    execution._services = SimpleNamespace(diagnostics=None, hosts=(), resources=SimpleNamespace(state=state),
        exchange_shared_min_bytes=1)
    execution._scheduler = SimpleNamespace(scope_id='scope')
    execution._fence = lambda: 1
    execution._run_id = lambda: 'run'
    execution._attempt = lambda: 1
    execution._endpoints, execution._sinks = {}, {}
    execution._store = execution._exchange = None
    execution._verified_completed_image = None
    execution._checkpoint = SimpleNamespace(recover=lambda **kwargs: image, residency=None,
        confirmed_terminal_work=lambda *args: ())
    execution._terminal_sink_id, execution._limit = 'result', None
    execution._publication = lambda image: {'manifest': {'total_rows': 2}}
    execution._set_result = lambda image: calls.append('confirmed-result')
    execution._restore_node_metrics = lambda image: None
    execution._checkpoint_frontiers = lambda: (0, 0)
    execution._graph_write = SimpleNamespace(verify_recovery=continue_execution)
    terminal = SimpleNamespace(bind_transport=lambda *args, **kwargs: None, transport=None,
        restore=lambda *args, **kwargs: None)
    monkeypatch.setattr(driver, 'TerminalSubscription', lambda *args, **kwargs: terminal)
    monkeypatch.setattr(driver, 'ResourceScope', lambda *args: None)
    monkeypatch.setattr(configuration, 'resource_scope_binding', lambda *args, **kwargs: 'binding')
    monkeypatch.setattr(transport_identity, 'control_transport_endpoint', lambda *args, **kwargs: None)
    monkeypatch.setattr(contracts, 'sealed_execution_ceilings', lambda graph: {})
    if image_kind == 'final':
        execution.start()
        assert calls == ['confirmed-result'] and execution._started
    elif native and version is None:
        with pytest.raises(DataflowError, match='sealed work-scoped native calls') as caught:
            execution.start()
        assert caught.value.code == 'INCOMPATIBLE_HISTORY' and not calls
    else:
        with pytest.raises(Admitted):
            execution.start()
        assert calls == ['continue']
    # The gate never stamps a version onto old history.
    assert physical.native_call_schema == (NATIVE_WORK_SCOPE_SCHEMA if version else None)


@pytest.mark.parametrize('storage', ['component', 'sdk'])
def test_fixed_finite_input_registers_before_start_and_acks_original_delivery_once(tmp_path, storage):
    from contextlib import nullcontext
    from dataclasses import replace
    from threading import Condition
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.exchange.dataflow_channels import validate_whole_input_refs
    from demiflow.execution.exchange.dataflow_state import ChannelSetState
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.worker.whole_inputs import install_whole_inputs
    from demiflow.execution.kernels.operator import _SpoolPort
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_finite_borrow import fixture, make_seal
    from test_runtime_v3_c import make
    from test_runtime_v3_x import FakeStore

    class ComponentStore(FakeStore):
        def read(self, ref, *, max_bytes, chunk_bytes=None):
            for raw in super().read(ref, max_bytes=max_bytes):
                size = chunk_bytes or max(1, len(raw))
                for start in range(0, len(raw), size):
                    yield raw[start:start + size]

    original_store = (store_fixture(tmp_path) if storage == 'sdk'
                      else nullcontext((None, ComponentStore(), None)))
    with original_store as (_, store, _):
        services, spec = fixture(store)
        seal, _, expected = make_seal(services, spec)
        stage = make('StageSpec', stage_id='stage', partitions=('c0',))
        physical = make('PhysicalDataflow', bounds=services.bounds, exchanges=(spec,),
            stages=(stage, make('StageSpec', stage_id='producer', partitions=spec.producer_partitions)),
            policy=replace(make('RuntimePolicy'), store_id=store.store_id))
        exchange = DeliveryExchange(bounds=services.bounds, physical=physical, store=store)
        exchange.finite_seals[spec.channel_id] = seal
        services.work = replace(services.work, input_refs=exchange.whole_input_refs(services.work))
        assert services.work.input_refs == (seal,)
        port = _SpoolPort('input', services, 4,
            memory_bytes=services.bounds.max_resident_bytes // 2, allow_spill=False)
        adopted, notices, sent = [], [], []
        def adopt(name, entry):
            assert name == 'input'
            adopted.append(entry['producer'])
            port.adopt(entry)
        kernel = SimpleNamespace(accepts_finite_reference=lambda name: name == 'input',
            adopt_finite_reference=adopt)
        edge = SimpleNamespace(edge_id=spec.edge_id, consumer='kernel', input_port='input')
        executor = SimpleNamespace(_graph=SimpleNamespace(edges=(edge,)),
            _kernels={('kernel', 'c0'): kernel}, _node_specs={'kernel': object()},
            _input_specs=(spec,), _finite_services=services,
            _channels=ChannelSetState((spec,), bounds=services.bounds),
            _work_binding=(services.work, 1),
            _whole_input_facts=validate_whole_input_refs(services.work, physical=physical,
                store=store, bounds=services.bounds))
        runner = object.__new__(WorkerGraphRunner)
        runner.e, runner.services, runner.bounds = executor, services, services.bounds
        runner.partition, runner._work_binding = 'c0', (services.work, 1)
        runner._exchange, runner._condition = {spec.edge_id: spec}, Condition()
        runner._finished, runner._finished_inputs, runner._dirty_metrics = set(), set(), set()
        runner._track_input_progress = False
        runner._finite_delivery_acks = set()
        runner._edge_eoi = lambda edge_id, producer: runner._finished_inputs.add((edge_id, producer))
        runner._send = lambda kind, payload: notices.append((kind, payload))
        def frame_call(function, *args, **kwargs):
            kwargs.pop('_frame_retained', None)
            kwargs.pop('_frame_check_stop', None)
            return function(*args, **kwargs)
        runner._frame_call = frame_call
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        from demiflow.execution.contracts.whole_registration import freeze_whole_input_registration
        from demiflow.execution.contracts.dataflow import thaw_json
        work = replace(services.work, work_id=compute_whole_work_id('action',physical.plan_revision,'stage','c0'))
        services.work = work
        executor._work_binding = runner._work_binding = (work, 1)
        binding = SimpleNamespace(worker_identity=('allocation','boot'), work=None, work_started=False,
            installed_transport=make('TransportEndpoint',allocation_id='allocation',boot_id='boot'))
        assignment = SimpleNamespace(run_id='run',action_id='action',plan_id=physical.plan_id,
            plan_revision=physical.plan_revision,inputs=(spec,),lease=SimpleNamespace(
                allocation_id='allocation',boot_id='boot',partition_ids=('c0',)))
        view = SimpleNamespace(activated=True,binding=binding,assignment=assignment,lease=assignment.lease)
        endpoint = SimpleNamespace(worker_identity=binding.worker_identity,send_business=sent.append,
            binding_snapshot=lambda:binding,execution_view=lambda:view,
            validate_execution_view=lambda original: None if original is view else pytest.fail('changed view'),
            validate_event_identity=lambda event: None)
        execution = driver_double()
        execution._exchange, execution._by_partition = exchange, {'c0':endpoint}
        execution._works={work.work_id:work}
        endpoint.logical_worker_identity=(binding.worker_identity,(work.work_id,1))
        execution._idle={'allocation'}
        try:
            registration=exchange.bind_whole_inputs(work,receiver=endpoint,assignment_epoch=1,parked_channels={})
            assert registration is exchange.bind_whole_inputs(work,receiver=endpoint,assignment_epoch=1,parked_channels={})
            assert not sent and len(exchange._inflight)==1
            executor._whole_input_registration=freeze_whole_input_registration(registration,bounds=services.bounds)
            install_whole_inputs(runner)
            assert len(adopted)==2 and len(notices)==1 and not sent
            kind,ack=notices[0]
            assert kind=='ack' and ack['producer_partition'] is None
            # The original consumer can ACK during startup; retain it pending
            # until the authenticated start activates this same registration.
            binding.work=(work.work_id,1,'c0')
            exchange.acknowledge(ack['delivery_id'],endpoint,work_id=work.work_id,assignment_epoch=1)
            assert exchange._inflight[ack['delivery_id']].pending_ack is not None
            binding.work_started=True
            event=make('WorkerEvent',schema='demiflow.dataflow_event.v4',kind='work_started',run_id='run',allocation_id='allocation',boot_id='boot',
                work_id=work.work_id,assignment_epoch=1,plan_revision=physical.plan_revision,
                payload={'worker_process_id':1,'runner_thread_id':2})
            exchange.activate_whole_inputs(registration,started_event=event)
            assert not exchange._inflight
            exchange.activate_whole_inputs(registration,started_event=event)
            execution._deliver_finite(spec,seal)
            assert not sent and len(adopted)==2 and len(notices)==1
            port.finish()
            assert [dict(record.inline) for record in port.records()]==expected
            command=dict(kind='finite_input',edge_id=spec.edge_id,seal_ref=thaw_json(registration.entries[0]['input_ref']),
                delivery_id=registration.entries[0]['delivery_id'],work_id=work.work_id,assignment_epoch=1)
            runner._receive_finite(command)
            assert len(adopted)==2 and len(notices)==1
            for changed in (dict(command,assignment_epoch=2),dict(command,delivery_id='a'*64),
                            dict(command,seal_ref={**command['seal_ref'],'digest':'b'*64})):
                with pytest.raises(DataflowError) as caught:runner.receive(changed)
                assert caught.value.code=='FENCED'
        finally:
            port.release()


@pytest.mark.parametrize('declared_mode,actual_mode,allowed', [
    ('thread', 'thread', True), (None, None, True),
    (None, 'thread', True), ('thread', None, False)])
def test_driver_control_binding_matches_sealed_completion_layout(declared_mode, actual_mode, allowed):
    from dataclasses import replace
    from demiflow.execution.action_driver.control_residency import bind_control_budget
    from demiflow.execution.scheduler.driver_control import prepare_control_budget, control_budget_layout
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from demiflow.planning.dataflow_place import completion_control_layout
    from test_runtime_v3_c import make, bounds

    physical = make('PhysicalDataflow', bounds=bounds(),
        policy=make('RuntimePolicy', provider='local', worker_mode=declared_mode))
    graph = make('DataflowGraph')
    reservation = PublicationReservation(graph, physical.stages, physical.bounds)
    physical = replace(physical, residency=replace(physical.residency,
        control_reserved_bytes=reservation.maximum, checkpoint_workspace_bytes=0))
    from demiflow.execution.hosts.configuration import control_carrier_requirements
    carrier = control_carrier_requirements(ExecutionConfig(worker_mode=declared_mode),bounds=physical.bounds)
    arguments = dict(capacity_bytes=reservation.base,raw_window_bytes=carrier['raw_window_bytes'],
        operation_bytes=reservation.operation_bytes+carrier['operation_bytes'],
        completion_peak_bytes=0,control_retained_bytes=0)
    sealed = dict(schema='demiflow.control_budget_layout.v2', **arguments,
        **{k:v for k,v in control_budget_layout(**arguments).items() if k not in arguments})
    physical = replace(physical,schema='demiflow.physical_dataflow.v9',control_layout=sealed)
    calls = []
    def bind(**kwargs):
        calls.append(kwargs)
        return prepare_control_budget(None, **kwargs)
    run = SimpleNamespace(bind_driver_control_budget=bind)
    if not allowed:
        with pytest.raises(DataflowError) as caught:
            bind_control_budget(run, physical=physical,
                actual_execution=ExecutionConfig(worker_mode=actual_mode), reservation=reservation)
        assert caught.value.code == 'INCOMPATIBLE_HISTORY' and not calls
        return
    budget = bind_control_budget(run, physical=physical,
        actual_execution=ExecutionConfig(worker_mode=actual_mode), reservation=reservation)
    layout = physical.control_layout
    assert budget.capacities['completion'] == layout['completion_bytes']
    assert len(calls) == 1 and calls[0]['capacity_bytes'] == reservation.base


@pytest.mark.parametrize('fault', ['unknown', 'operation-growth', 'same'])
def test_control_carrier_operation_ceiling_is_checked_before_original_account(monkeypatch, fault):
    from demiflow.execution.action_driver.control_residency import bind_control_budget
    from demiflow.execution.hosts import configuration
    declared_policy, actual_policy = object(), object()
    from demiflow.execution.scheduler.driver_control import control_budget_layout
    arguments = dict(capacity_bytes=1000000,raw_window_bytes=0,operation_bytes=117,
        completion_peak_bytes=0,control_retained_bytes=0)
    sealed = dict(schema='demiflow.control_budget_layout.v2', **arguments,
        **{k:v for k,v in control_budget_layout(**arguments).items() if k not in arguments})
    physical = SimpleNamespace(policy=declared_policy, bounds=object(),control_layout=sealed)
    calls = []
    def projection(policy, *, bounds, hosts=()):
        assert bounds is physical.bounds
        if policy is actual_policy and fault == 'unknown':
            return None
        return dict(raw_window_bytes=0,
            operation_bytes=18 if policy is actual_policy and fault == 'operation-growth' else 17)
    monkeypatch.setattr(configuration, 'control_carrier_requirements', projection)
    run = SimpleNamespace(bind_driver_control_budget=lambda **kwargs: calls.append(kwargs))
    reservation = SimpleNamespace(base=1000000, operation_bytes=100)
    if fault == 'same':
        bind_control_budget(run, physical=physical, actual_execution=actual_policy, reservation=reservation)
        assert calls == [arguments]
    else:
        with pytest.raises(DataflowError) as caught:
            bind_control_budget(run, physical=physical, actual_execution=actual_policy, reservation=reservation)
        assert caught.value.code == ('UNSUPPORTED_CAPABILITY' if fault == 'unknown' else 'INCOMPATIBLE_HISTORY')
        assert not calls


def test_captured_durable_source_does_not_lease_next_window_before_phase_decision():
    from test_module_07_source_window import state
    from demiflow.execution.contracts.execution_shares import SourceWindowUsage
    authority = state(rows=2, size=20, max_row_bytes=10)
    ex, endpoint, binding, sent = _source_window_driver(authority, 'a')
    try:
        ex._source_window_credit(endpoint, source_count=1)
        grant = ex._source_windows[binding]['grant']
        usage = SourceWindowUsage(grant, 2, 12)
        ex._seal_source_windows(((('run', 1, 'fence', *binding), usage),), commit_id='original-ack')
        ex._durable_residency = SimpleNamespace()
        ex._cut = SimpleNamespace(cut_id='original-captured-cut')
        ex._capture_round = SimpleNamespace(captured={binding[-2]: object()})
        ex._retry_source_windows()
        assert not sent and not ex._source_windows[binding]['grants']
        # Only the ordinary keep-current decision opens the next generation.
        ex._cut = ex._capture_round = None
        ex._retry_source_windows()
        assert len(sent) == 1 and sent[0]['source_credit']['grant_id'] == '2'
    finally:
        ex._capture_round = None
        ex._control_residency.close()


def test_tiny_original_retirement_window_keeps_custody_and_requests_real_cut():
    from dataclasses import replace
    from demiflow.execution.action_driver.chunk_domains import _retire_confirmed_memory
    ex, state, calls, append = _memory_retirement_case()
    ex._bounds = replace(ex._bounds, max_control_bytes=65536, max_state_bytes=65536)
    work, item = append(0)
    _retire_confirmed_memory(ex, work.chunk.domain_id)
    assert state['released_position'] == (0, 0) and not state['memory_retirements']
    assert work.work_id in ex._works and ex._pending_completions[work.work_id] is item
    assert not item['committed'] and not item['hold_released']
    assert ('checkpoint', None) in calls and not any(kind == 'retired' for kind, _ in calls)


def test_blocked_whole_dispatch_yields_same_demand_to_outer_control_turn():
    stage = _whole_stage('whole', 1, 1)
    execution = _whole_driver((stage,))
    work = execution._initial_work(stage, 'whole0')
    execution._whole_runnable_cohort = lambda: (work,)
    execution._chunk_domains = {}
    execution._cut = execution._publication_future = None
    execution._checkpoint_requested = execution._cancelled = False
    execution._policy = SimpleNamespace(control_timeout_ms=1000)
    execution._services = SimpleNamespace(clock_ms=lambda: 1)
    execution._check_stop = lambda: None
    enqueued = []
    execution._scheduler = SimpleNamespace(enqueue=enqueued.append,
        choose=lambda **kwargs: SimpleNamespace(work=None, reason='resident_backpressure'))
    execution._poll_control = lambda *args: pytest.fail('Dispatch must yield to completion/cut retirement')
    original = dict(execution._whole_pending)
    execution._dispatch_pending_whole()
    assert len(enqueued) == 1 and enqueued[0].work is work
    assert execution._whole_pending == original


@pytest.mark.parametrize('failed', [False, True])
def test_idle_driver_waits_on_original_local_publisher_without_admitting_its_result(failed):
    from concurrent.futures import Future
    import threading
    execution = driver_double()
    future = Future()
    error = RuntimeError('original publication failure')
    execution._publication_future = future
    execution._completed_save = None
    execution._services = SimpleNamespace(journal_service=SimpleNamespace(reply_waitable=lambda: None))
    execution._endpoints = {'unrelated': SimpleNamespace(wait_control=lambda **kw: pytest.fail('wrong wakeup owner'))}
    def finish():
        if failed: future.set_exception(error)
        else: future.set_result('original result')
    thread = threading.Thread(target=finish)
    thread.start()
    try:
        execution._wait_for_control(.5)
        assert future.done() and execution._publication_future is future
        assert future.exception() is (error if failed else None)
    finally:
        thread.join(1)
