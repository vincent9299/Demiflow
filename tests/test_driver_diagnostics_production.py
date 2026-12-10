"""Actual SDK, original run control holds and optional production exporter."""
import time

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.journal.run_telemetry import Telemetry
from test_embeddings import server


def slow_identity(row):
    time.sleep(.2)
    return row


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_real_sdk_exports_partial_and_reuses_same_control_account(tmp_path, mode):
    # Two independent workers need elastic space above both sealed business
    # minima for the optional ring. A minimal business-only placement may
    # correctly report diagnostics unavailable instead of borrowing that space.
    config = ExecutionConfig(workers=2, worker_mode=mode, memory_bytes=640 << 20,
        diagnostics=(('callback_timing', 1.),), diagnostic_buffer_bytes=65536)
    with RunContext.start(tmp_path/'run', execution=config,
            limits={'memory_bytes': 640 << 20, 'max_row_bytes': 4096, 'max_batch_bytes': 8192,
                    'checkpoint_rows': 2, 'checkpoint_unconfirmed_rows': 4}) as run:
        result = data.range(12).map(slow_identity).run()
        assert result.committed_output_rows == 12
        report = run.report(detail='full')['diagnostics']
        assert report['availability'] == 'partial'
        assert report['points'] and all(point['coverage'] == 'partial' for point in report['points'])
        assert all(point['action_id'] == result.action_id and point['category'] == 'callback_timing'
                   and 0 < point['count'] <= 12 for point in report['points'])
        budget = run._driver_control_budget
        assert not any(value for lane, value in budget.usage().items() if lane != 'optional')
        second = data.range(2).run()
        assert second.committed_output_rows == 2 and run._driver_control_budget is budget
        assert not any(value for lane, value in budget.usage().items() if lane != 'optional')
        owner = run._diagnostic_owner
        deadline = time.monotonic() + 3
        while owner is not None and not owner.reap() and time.monotonic() < deadline:
            time.sleep(.005)
        assert not any(budget.usage().values())


def test_real_disabled_sdk_constructs_no_diagnostic_buffer_or_exporter(tmp_path, monkeypatch):
    from demiflow.execution.journal.diagnostic_buffer import DiagnosticBuffer
    def forbidden(*args, **kwargs):
        raise AssertionError('Disabled diagnostics constructed optional state')
    monkeypatch.setattr(Telemetry, '__init__', forbidden)
    monkeypatch.setattr(DiagnosticBuffer, '__init__', forbidden)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        assert data.range(3).map(lambda row: row).run().committed_output_rows == 3
        assert run._diagnostic_owner is None and not any(run._driver_control_budget.usage().values())
        assert run.report(detail='full')['diagnostics']['availability'] == 'disabled'
        assert not (run.directory/'telemetry.sqlite').exists()


def test_bad_optional_database_cannot_change_real_sdk_result_or_original_budget(tmp_path):
    target = tmp_path/'run'
    target.mkdir()
    bad = target/'telemetry.sqlite'
    before = b'original unrelated bytes'
    bad.write_bytes(before)
    config = ExecutionConfig(worker_mode='thread', diagnostics=(('callback_timing', 1.),),
                             diagnostic_buffer_bytes=65536)
    with RunContext.start(target, execution=config) as run:
        assert data.range(3).map(lambda row: row).run().committed_output_rows == 3
        assert run.report(detail='full')['diagnostics']['availability'] == 'unavailable'
        deadline = time.monotonic() + 3
        while run._diagnostic_owner is not None and not run._diagnostic_owner.reap() and time.monotonic() < deadline:
            time.sleep(.005)
        assert not any(run._driver_control_budget.usage().values())
    assert bad.read_bytes() == before


def test_result_observer_failure_keeps_original_confirmed_result_and_retires_only_live_copies(tmp_path, monkeypatch):
    from demiflow.execution.journal import run_telemetry
    def failed(request, execution):
        assert execution._terminal_result is not None
        raise LookupError('optional result observer failed')
    monkeypatch.setattr(run_telemetry, '_record_execution_metadata', failed)
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(RecoveryContractError, match='unconfirmed actions'):
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
            with pytest.raises(LookupError, match='result observer failed'):
                data.range(3).run()
            # The observer interrupts the outer action-result handoff. Its prior
            # actual terminal ACK is still the original durable result authority.
            original = run.journal.execution_commits('action-1')
            assert original and all(item['status'] == 'acked' for item in original)
            assert original[-1]['receipts']['run']['data']['rows'] == 3
            assert not any(run._driver_control_budget.usage().values())
            assert run.journal.execution_commits('action-1') == original


def test_blocked_original_exporter_cannot_escape_next_unknown_native_reply_with_diagnostics_off(
        tmp_path, monkeypatch, server):
    from dataclasses import replace
    from threading import Event
    from demiflow.execution.journal.control_decode import ControlDecode
    entered, release = Event(), Event()
    write = Telemetry.write
    def blocked(store, value):
        entered.set()
        assert release.wait()  # The test finally block releases the actual blocked writer.
        return write(store, value)
    monkeypatch.setattr(Telemetry, 'write', blocked)
    # As in the export test above, retain room for the optional ring beside
    # both original business owners; an unavailable exporter is not blocked.
    config = ExecutionConfig(worker_mode='thread', memory_bytes=640 << 20, diagnostics=(('callback_timing', 1.),),
                             diagnostic_buffer_bytes=65536)
    with RunContext.start(tmp_path/'run', execution=config,
            limits={'memory_bytes': 640 << 20, 'max_row_bytes': 4096, 'max_batch_bytes': 8192,
                    'checkpoint_rows': 2, 'checkpoint_unconfirmed_rows': 4}) as run:
        try:
            assert data.range(8).map(slow_identity).run().committed_output_rows == 8
            assert entered.wait(3)
            owner, budget = run._diagnostic_owner, run._driver_control_budget
            assert owner.telemetry._exporter.thread.is_alive() and not owner.hold.released
            assert budget.usage()['optional'] == 65536
            # The original config's optional selection is not a durable graph
            # identity or a new reservation; the next real action snapshots off.
            monkeypatch.setattr(run, 'execution', replace(run.execution, diagnostics=(), diagnostic_buffer_bytes=0))
            monkeypatch.setattr(run, 'requested_execution', replace(config, diagnostics=(), diagnostic_buffer_bytes=0))
            observed = []
            decode = ControlDecode.decode
            def measured(port, raw):
                assert port._hold._budget is budget
                assert owner.telemetry._exporter.thread.is_alive() and not release.is_set()
                before = port._hold.size
                result = decode(port, raw)
                observed.append((before, port._hold.size, budget.usage()['optional']))
                assert sum(budget.usage().values()) <= budget.capacity_bytes
                return result
            monkeypatch.setattr(ControlDecode, 'decode', measured)
            rows = data.from_items([{'text': 'one real native response'}]).map_embeddings(
                model=server['model'], inputs={'text': 'text'}, batch_size=1).take_all(max_rows=1, max_bytes=65536)
            assert len(rows) == 1 and len(server['bodies']) == 1
            assert observed and all(after > before and tail == 65536 for before, after, tail in observed)
            assert run._diagnostic_owner is owner and run._driver_control_budget is budget
            assert budget.usage()['optional'] == 65536
            assert not any(value for lane, value in budget.usage().items() if lane != 'optional')
        finally:
            release.set()
        until = time.monotonic() + 3
        while not owner.reap() and time.monotonic() < until:
            time.sleep(.005)
        assert not any(budget.usage().values())


def test_real_native_worker_uses_same_control_holds_and_original_host_session(tmp_path, monkeypatch):
    from test_runtime_v3_native_deployment import _managed_host, _configured_hosts, _RUN_LIMITS
    from demiflow.execution.hosts import remote_session
    from demiflow.execution.hosts.native_deployment import native_worker_deployments
    deployment, start, children = _managed_host(tmp_path)
    monkeypatch.setattr(remote_session, '_start_transport', start)
    with native_worker_deployments([deployment]), RunContext.start(
            deployment.shared_root/'run', execution=_configured_hosts(deployment), limits=_RUN_LIMITS) as run:
        assert data.range(3).run().committed_output_rows == 3
        account = run._driver_control_budget
        assert account is not None and not any(account.usage().values())
        assert data.range(2).run().committed_output_rows == 2
        assert run._driver_control_budget is account and not any(account.usage().values())
        assert len(children) == 1 and children[0].poll() is None
    assert len(children) == 1 and children[0].poll() is not None


def test_actual_late_host_exit_keeps_execution_copies_until_deferred_physical_cleanup(tmp_path, monkeypatch):
    from threading import Event
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    entered, release = Event(), Event()
    original_close, original_start = HostedDataflowWorker.close, DataflowExecution.start
    executions = []
    def blocked(host):
        entered.set()
        assert release.wait(15)
        return original_close(host)
    def capture(execution):
        executions.append(execution)
        return original_start(execution)
    monkeypatch.setattr(HostedDataflowWorker, 'close', blocked)
    monkeypatch.setattr(DataflowExecution, 'start', capture)
    monkeypatch.setattr(DataflowExecution, '_cleanup_grace_ms', lambda self: 30)
    try:
        with pytest.raises(RecoveryContractError, match='isolated while draining'):
            with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
                data.range(3).run()
        assert entered.is_set() and len(executions) == 1
        execution = executions[0]
        assert execution._control_observations_delivered
        assert not execution._control_physically_closed
        assert execution._control_residency is not None
        assert run._driver_control_budget.usage()['control'] > 0
        assert execution._deferred_cleanup.is_alive()
    finally:
        release.set()
    execution._deferred_cleanup.join(8)
    assert not execution._deferred_cleanup.is_alive()
    assert execution._control_physically_closed and execution._control_residency is None
    assert not any(run._driver_control_budget.usage().values())
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(5)
        assert not finalizer.is_alive()


def test_real_completion_artifact_and_channel_frontiers_keep_original_event_hold(tmp_path, monkeypatch):
    from demiflow.execution.journal.control_decode import ControlDecode
    from demiflow.execution.contracts import dataflow_codec
    from demiflow.execution.action_driver.control_residency import DriverControlResidency
    calls = []
    from threading import local
    prepaid = local()
    check = DriverControlResidency.check_completion
    wire = dataflow_codec.decode_wire
    def check_completion(residency, work, **options):
        result = check(residency, work, **options)
        assert residency._completion_reservations[work.work_id]['hold'].size > 0
        prepaid.expected = work.work_id
        return result
    def decode_completion(raw, **options):
        result = wire(raw, **options)
        if options['type_name'] == 'WorkCompletion' and getattr(prepaid, 'expected', None) is not None:
            assert result.work_id == prepaid.expected
            prepaid.expected = None
            calls.append('WorkCompletion')
        return result
    monkeypatch.setattr(DriverControlResidency, 'check_completion', check_completion)
    monkeypatch.setattr(dataflow_codec, 'decode_wire', decode_completion)
    decode, frame = ControlDecode.decode_wire, ControlDecode.frame_call
    def track(port, raw, **options):
        prior = port._hold.size
        result = decode(port, raw, **options)
        assert port._hold.size > prior and not port._hold.released
        calls.append(options['type_name'])
        return result
    def track_frame(port, function, *args, **options):
        result = frame(port, function, *args, **options)
        assert not port._hold.released
        calls.append(function.__name__)
        return result
    monkeypatch.setattr(ControlDecode, 'decode_wire', track)
    monkeypatch.setattr(ControlDecode, 'frame_call', track_frame)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(workers=4, worker_mode='thread')) as run:
        assert data.range(12).repartition(2).run().committed_output_rows == 12
        assert not any(run._driver_control_budget.usage().values())
    assert 'WorkCompletion' in calls and 'decode_metadata' in calls and 'admit_workspace' in calls


def test_original_thread_control_loop_drops_consumed_future_before_next_command(tmp_path, monkeypatch):
    import gc
    import weakref
    from demiflow.execution.hosts.thread import _ThreadUnit
    from demiflow.execution.hosts import dataflow_worker_host
    class Payload:
        pass
    class Shell:
        def __init__(self, *args):
            pass
        def work(self):
            return Payload()
        def close(self):
            pass
    monkeypatch.setattr(dataflow_worker_host, 'HostedDataflowWorker', Shell)
    unit = _ThreadUnit({'boot_id':'boot','dataflow_v3':{'bounds':{'max_pending_events':2}}},
        spec_hash='0'*64, envelope={'allocation_id':'allocation','spec_hash':'0'*64,
            'cpu_millis':1000,'memory_bytes':1024,'resource_directory':str(tmp_path),
            'schema':'demiflow.allocation_envelope.v2','scratch_bytes':0,'control_reserved':None})
    try:
        future = unit.submit('work')
        payload = future.result(timeout=2)
        previous, value = weakref.ref(future), weakref.ref(payload)
        del future, payload
        deadline = time.monotonic()+2
        while (previous() is not None or value() is not None) and time.monotonic() < deadline:
            gc.collect()
            time.sleep(.005)
        assert previous() is None and value() is None
        assert unit.thread.is_alive() and unit.commands.empty()
    finally:
        assert unit.shutdown(timeout_ms=1000)


def test_dispatch_maps_are_admitted_before_original_work_side_effects(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.scheduler.placement import DataflowScheduler
    admitted, dispatched = [], []
    assign = DataflowScheduler.assign_work
    def reserve(owner, value, **options):
        assert not owner.execution._works
        admitted.append(tuple(value.items()))
        raise DataflowError('BUDGET_EXCEEDED', 'No original work metadata room')
    def work(scheduler, lease, value, **options):
        dispatched.append(value.work_id)
        return assign(scheduler, lease, value, **options)
    monkeypatch.setattr(DriverControlResidency,'reserve_retained',reserve)
    monkeypatch.setattr(DataflowScheduler,'assign_work',work)
    with pytest.raises(DataflowError, match='metadata room'):
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')):
            data.range(3).run()
    assert len(admitted) == 1 and not dispatched


def test_actual_cold_completed_work_metadata_borrows_original_control_owner(tmp_path, monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.control_residency import DriverControlResidency
    stopped, reads = [], []
    publish = DataflowExecution._finish_publication
    port = DriverControlResidency.retained_port
    def interrupt(execution, image):
        value = publish(execution, image)
        if image.completed_work and not image.cut.final and not stopped:
            stopped.append(image.commit_id)
            raise RuntimeError('after original completed work ACK')
        return value
    def record(owner):
        reads.append(owner.action_id)
        return port(owner)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', interrupt)
    config = ExecutionConfig(workers=4, worker_mode='thread')
    def pipeline():
        return data.range(12).repartition(2).run()
    with pytest.raises(RuntimeError, match='completed work ACK'):
        with RunContext.start(tmp_path/'run', execution=config,
                limits={'checkpoint_rows':2,'checkpoint_unconfirmed_rows':4}) as run:
            ref = run.ref
            pipeline()
    monkeypatch.setattr(DriverControlResidency,'retained_port',record)
    with RunContext.resume(ref, execution=config) as resumed:
        assert pipeline().committed_output_rows == 12
        assert not any(resumed._driver_control_budget.usage().values())
    assert stopped and reads
