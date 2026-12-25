"""One admission deadline precedes all startup effects and keeps physical duty."""
from types import SimpleNamespace as NS
import time
import sys

import pytest

from demiflow.execution import ExecutionConfig
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import _EndpointBase, LocalHostEndpoint, NativeHostEndpoint
from demiflow.execution.hosts.thread import ThreadHostEndpoint


def _activation_case(send):
    from test_module_16_unified_decisions import physical_pair
    _, assignment, grant = physical_pair()
    endpoint = NS(_send_k3=send, _activated=False, _physical_binding=assignment.physical_binding,
        _original_grant=grant, _scope_id=grant['scope_id'], _allocation_id=assignment.lease.allocation_id,
        _boot_id=assignment.lease.boot_id, _state=NS(read_allocation=lambda *args: {'phase': 'RUNNING'}),
        _provider=NS(confirm_running_observation=lambda *args: None))
    return endpoint, assignment, grant, {'manifest_id': 'manifest', 'sha256': 'a' * 64}


def test_all_k3_steps_spend_the_original_deadline(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    calls = []
    def send(kind, payload, *, timeout_ms):
        calls.append((kind, timeout_ms, payload))
        clock[0] += .2
        if kind == 'Restore':
            return dict(kind='Restored', state='READY', state_checksums=[])
    endpoint, *args = _activation_case(send)
    _EndpointBase._activate_assignment(endpoint, *args, deadline=101.0)
    assert [value[0] for value in calls] == ['VerifyArtifactAndCapabilities', 'Restore', 'Activate', 'Assign']
    assert [value[1] for value in calls] == pytest.approx([1000, 800, 600, 400], abs=1)
    assert calls[-1][2]['assignment']['ready_deadline_ms'] <= 400
    assert endpoint._activated


@pytest.mark.parametrize('stop_at', [1, 2, 3, 4])
def test_late_k3_reply_cannot_authorize_the_next_step(monkeypatch, stop_at):
    clock, calls = [100.0], []
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    def send(kind, payload, *, timeout_ms):
        calls.append(kind)
        clock[0] += 2 if len(calls) == stop_at else .1
        if kind == 'Restore':
            return dict(kind='Restored', state='READY', state_checksums=[])
    endpoint, *args = _activation_case(send)
    with pytest.raises(DataflowError) as error:
        _EndpointBase._activate_assignment(endpoint, *args, deadline=101.0)
    assert error.value.code == 'DEADLINE_EXCEEDED'
    assert len(calls) == stop_at and not endpoint._activated


def test_scheduler_passes_remaining_prepare_time_and_does_not_apply_late(monkeypatch):
    from test_runtime_v3_e import new_scheduler, make_work
    scheduler = new_scheduler()
    clock, seen = [100.0], []
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    grant = scheduler._grant
    def grant_after_setup(*args, **kwargs):
        result = grant(*args, **kwargs)
        clock[0] += .25
        return result
    monkeypatch.setattr(scheduler, '_grant', grant_after_setup)
    def prepare(lease, stage, *, deadline_ms):
        seen.append((lease, deadline_ms))
        clock[0] += 1
        return scheduler._resources.prepare(lease, stage, deadline_ms=deadline_ms)
    with pytest.raises(DataflowError) as error:
        scheduler.place(make_work(), prepare=prepare, deadline_ms=1000)
    assert error.value.code == 'CAPACITY_PENDING'
    assert seen[0][1] == 750
    assert not scheduler._resources.applied
    assert scheduler._pending_apply[1] == seen[0][0]


@pytest.mark.parametrize('failure', ['late_activation', 'activation_error', 'late_confirmation'])
def test_driver_closes_loading_window_and_does_not_renew_transport_timeout(monkeypatch, failure):
    clock, flags, probes = [100.0], [], []
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    lease, stage = NS(allocation_id='allocation'), NS(occurrences=())
    view = NS(lease=lease, activated=False, assignment=NS(
        stages=(stage,), restore_index=None, physical_binding={'original': True}))
    def validate(original):
        assert original is view
    def activate(assignment, *, deadline_ms):
        assert assignment is view.assignment and deadline_ms <= 1000
        clock[0] += .25 if failure == 'late_confirmation' else 2
        if failure == 'activation_error':
            raise DataflowError('UNKNOWN_EFFECT', 'original control reply missing')
        view.activated = True
    def confirm(current, binding, *, deadline_ms):
        assert failure == 'late_confirmation' and deadline_ms == 750
        assert current is lease and binding is view.assignment.physical_binding
        clock[0] += 1
    endpoint = NS(execution_view=lambda: view, validate_execution_view=validate, activate=activate,
        transport_endpoint=lambda **kwargs: probes.append(kwargs))
    journal = NS(register_worker=lambda *args, **kwargs: flags.append(kwargs))
    execution = DataflowExecution.__new__(DataflowExecution)
    execution._endpoints = {'allocation': endpoint}
    execution._services = NS(journal_service=journal)
    execution._scheduler = NS(confirm_physical_binding=confirm)
    execution._active_worker_allocations = set()
    execution._peak_active_workers = 0
    with pytest.raises(DataflowError) as error:
        execution._activate(lease, stage, deadline_ms=1000)
    assert error.value.code == ('UNKNOWN_EFFECT' if failure == 'activation_error' else 'DEADLINE_EXCEEDED')
    assert flags == [{'business_enabled': False, 'program_loading': True}, {'business_enabled': False}]
    assert not probes
    # Even a late successful host reply leaves a physical cleanup obligation.
    # Only a confirmed binding enters the driver's active worker count.
    assert view.activated == (failure != 'activation_error')
    assert execution._endpoints[lease.allocation_id] is endpoint
    assert bool(execution._active_worker_allocations) == (failure == 'late_confirmation')


def test_native_registration_uses_the_callers_absolute_deadline(monkeypatch):
    clock, reads = [100.0], []
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    endpoint = NativeHostEndpoint.__new__(NativeHostEndpoint)
    def read(*, max_messages, deadline):
        reads.append(deadline)
        clock[0] += .02
        return []
    endpoint._read_control = read
    endpoint._wait_for_process_control = lambda remaining: None
    endpoint._operation_deadline = lambda: pytest.fail('startup must not renew the business deadline')
    with pytest.raises(DataflowError) as error:
        endpoint._receive_registration(deadline=100.01)
    assert error.value.code == 'DEADLINE_EXCEEDED' and reads == [100.01]


def test_driver_deadline_interrupts_checkpoint_window_search(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.action_driver import dataflow as driver
    from demiflow.execution.compiler_support import capabilities
    from demiflow.planning import operator_checkpoints

    search = operator_checkpoints.admit_operator_checkpoint_windows
    limits = capabilities.operator_checkpoint_unit_limits
    trials, interrupted = [], []

    def observe_search(*args, **kwargs):
        # Advance only the Driver clock, after a real candidate has been
        # evaluated. The original deadline must stop the next trial here.
        expired = time.monotonic() + kwargs['policy'].control_timeout_ms / 1000
        with monkeypatch.context() as scoped:
            def evaluate(*a, **kw):
                assert not trials, 'another window was evaluated after expiry'
                trials.append(kw['output_rows'])
                result = limits(*a, **kw)
                scoped.setattr(driver, 'time', NS(monotonic=lambda: expired))
                return result
            scoped.setattr(capabilities, 'operator_checkpoint_unit_limits', evaluate)
            try:
                return search(*args, **kwargs)
            except DataflowError as error:
                interrupted.append(error.code)
                raise

    monkeypatch.setattr(operator_checkpoints, 'admit_operator_checkpoint_windows', observe_search)
    monkeypatch.setattr(driver, 'seal_dataflow', lambda *a, **kw: pytest.fail('expired plan was sealed'))
    config = ExecutionConfig(workers=8, partitions=2, worker_mode='thread', block_size=4,
                             native_resources={'max_row_bytes': 8192})
    def source(column):
        return data.from_items([{'k': i, column: i} for i in range(16)])
    joined = source('a').join(source('b'), on='k').join(source('c'), on='k')
    with pytest.raises(DataflowError) as error:
        joined.run(execution=config, directory=tmp_path / 'run')
    assert error.value.code == 'DEADLINE_EXCEEDED'
    assert len(trials) == 1 and interrupted == ['DEADLINE_EXCEEDED']


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_actual_startup_timeout_keeps_resources_until_physical_exit(tmp_path, monkeypatch, mode):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
    trace = tmp_path / 'business-called'
    captures, commands, command_errors = [], [], []
    endpoint_type = ThreadHostEndpoint if mode == 'thread' else LocalHostEndpoint
    activate, close = endpoint_type.activate, DataflowExecution.close
    def bounded_activate(endpoint, assignment, *, deadline_ms):
        # Exercise the real host with a deliberately smaller remaining slice;
        # all parent limits and control/cleanup budgets stay unchanged.
        return activate(endpoint, assignment, deadline_ms=min(deadline_ms, 40))
    monkeypatch.setattr(endpoint_type, 'activate', bounded_activate)
    send = endpoint_type._send_k3
    def send_observed(endpoint, kind, payload, **options):
        try:
            return send(endpoint, kind, payload, **options)
        except BaseException as exc:
            command_errors.append((kind, type(exc).__name__, str(exc)))
            raise
    monkeypatch.setattr(endpoint_type, '_send_k3', send_observed)
    if mode == 'thread':
        handle = HostedDataflowWorker.handle
        def slow_first(host, envelope, *args, **kwargs):
            commands.append(envelope['kind'])
            if envelope['kind'] == 'VerifyArtifactAndCapabilities':
                time.sleep(.15)
            return handle(host, envelope, *args, **kwargs)
        monkeypatch.setattr(HostedDataflowWorker, 'handle', slow_first)
    else:
        initialize = LocalHostEndpoint.__init__
        def paused(endpoint, *args, **kwargs):
            initialize(endpoint, *args, **kwargs)
            endpoint._argv = (sys.executable, '-I', '-c', 'import time; time.sleep(30)')
        monkeypatch.setattr(LocalHostEndpoint, '__init__', paused)
    def observe_close(execution, *args, **kwargs):
        if execution._endpoints and not captures:
            endpoint = next(iter(execution._endpoints.values()))
            allocation = endpoint._allocation_id
            owner = (endpoint._connector.units[allocation].thread if mode == 'thread'
                else endpoint._provider._spawned[allocation])
            assert (owner.is_alive() if mode == 'thread' else owner.poll() is None)
            assert allocation in execution._scheduler.leases
            assert execution._scheduler._resident_used > 0
            assert not endpoint._activated and endpoint._work_binding is None
            assert not trace.exists()
            captures.append((execution, owner))
        return close(execution, *args, **kwargs)
    monkeypatch.setattr(DataflowExecution, 'close', observe_close)
    def mark(row):
        trace.write_text('called')
        return row
    with pytest.raises(DataflowError) as error:
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode=mode, workers=1)):
            data.range(1).map(mark).take_all(max_rows=1, max_bytes=65536)
    assert error.value.code == 'DEADLINE_EXCEEDED'
    assert len(captures) == 1 and not trace.exists()
    execution, owner = captures[0]
    if not execution._scheduler.physical_exit_confirmed:
        import traceback
        frames = sys._current_frames()
        endpoint = next(iter(execution._endpoints.values()))
        unit = endpoint._connector.units.get(endpoint._allocation_id)
        state = {'notes': getattr(error.value, '__notes__', []),
            'commands': commands, 'command_errors': command_errors, 'cleanup_error': repr(getattr(unit, 'cleanup_error', None)),
            'endpoint_cleanup': endpoint._cleanup_completed,
            'stack': ''.join(traceback.format_stack(frames[owner.ident])) if mode == 'thread' and owner.ident in frames else ''}
        (tmp_path / 'startup-cleanup.json').write_text(__import__('json').dumps(state, indent=2))
    assert execution._scheduler.physical_exit_confirmed
    assert not (owner.is_alive() if mode == 'thread' else owner.poll() is None)
    assert not {'Restore', 'Activate', 'Assign'} & set(commands)


def test_ray_k3_wait_is_capped_by_the_original_remaining_time(monkeypatch):
    from demiflow.execution.hosts import ray_endpoints
    clock, waits, commands = [100.0], [], []
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    endpoint = ray_endpoints.RayHostEndpoint.__new__(ray_endpoints.RayHostEndpoint)
    endpoint._transport_deadline = endpoint._pending_k3_command = None
    endpoint._services = NS(policy=NS(control_timeout_ms=1000), bounds=NS(max_pending_events=4))
    endpoint._allocation_id = 'allocation'
    endpoint._connector = NS(_actor=lambda allocation: NS(handle=NS(
        remote=lambda *args, **kwargs: commands.append(args) or 'original-ref')))
    endpoint._k3_envelope = lambda kind, payload: {'kind': kind, 'payload': payload}
    endpoint.flush_business = lambda: None
    endpoint.deliver_pending_journal_replies = lambda: None
    def wait(refs, *, timeout):
        assert refs == ['original-ref']
        waits.append(timeout)
        clock[0] += timeout + .0001
        return [], refs
    monkeypatch.setattr(ray_endpoints, 'ray', NS(wait=wait), raising=False)
    with pytest.raises(DataflowError) as error:
        endpoint._send_k3('VerifyArtifactAndCapabilities', {}, timeout_ms=5)
    assert error.value.code == 'DEADLINE_EXCEEDED'
    assert len(commands) == len(waits) == 1 and waits[0] == pytest.approx(.005)
    assert endpoint._transport_deadline is None
    assert endpoint._pending_k3_command['future'] == 'original-ref'


def test_late_launch_artifact_cannot_stage_a_new_host(monkeypatch):
    clock, staged = [100.0], []
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    endpoint = _EndpointBase.__new__(_EndpointBase)
    endpoint._assignment = None
    endpoint._allocation_id = 'allocation'
    endpoint._connector = NS(stage=lambda *args: staged.append(args))
    def build(assignment, *, deadline):
        assert deadline == 101.0
        clock[0] = 101.1
        return {}, {'scope_id': 'scope'}, {}
    endpoint._build_launch = build
    with pytest.raises(DataflowError) as error:
        endpoint.prepare(object(), deadline_ms=1000)
    assert error.value.code == 'DEADLINE_EXCEEDED' and not staged


def test_fragmented_registration_does_not_restart_socket_timeout(monkeypatch):
    clock, reads, timeouts = [100.0], [], []
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    class SlowSocket:
        timeout = 5.0
        def gettimeout(self):
            return self.timeout
        def settimeout(self, value):
            self.timeout = value
        def recv(self, size):
            reads.append(size)
            timeouts.append(self.timeout)
            clock[0] += .6
            return b"\x00\x00" if len(reads) == 1 else b"\x00\x02"
    endpoint = LocalHostEndpoint.__new__(LocalHostEndpoint)
    endpoint._sock = SlowSocket()
    endpoint._frame_admission = None
    endpoint._allocation_id, endpoint._boot_id = 'allocation', 'boot'
    with pytest.raises(DataflowError) as error:
        endpoint._receive_registration(deadline=101.0)
    assert error.value.code == 'DEADLINE_EXCEEDED'
    assert reads == [4, 2]  # The payload is never read after the header expires.
    assert timeouts == pytest.approx([1.0, .4])
    assert endpoint._sock.gettimeout() == 5.0
