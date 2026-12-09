"""Real output pressure gates new callbacks without refunding active permits."""
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.concurrent_calls import invoke_callback
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_execution_slots_runtime import slots, calls, grant, request, row, OCCURRENCE, wait_until


def test_output_wait_survives_callback_reports_and_reopens_original_waiting_job():
    owner, _ = slots(shared=True, replica=2)
    owner.try_begin(OCCURRENCE)
    original_grant = grant(owner, request(owner))
    queue = calls(owner, count=2, ordered=True)
    entered, allow_finish, second = threading.Event(), threading.Event(), threading.Event()
    def compute(slot):
        def callback(_):
            if slot == 0:
                entered.set()
                assert allow_finish.wait(3)
            else:
                second.set()
            return row(slot)
        yield invoke_callback(callback, None)
    held = None
    try:
        assert list(queue.submit(compute, scope=lambda _: 'd' * 64, input=row(0))) == []
        assert entered.wait(2)
        held = queue.hold_output_wait()
        revision = owner._demand[OCCURRENCE].revision
        for _ in range(5):
            queue._report_demand()
        assert owner._demand[OCCURRENCE].revision == revision
        assert owner._demand[OCCURRENCE].reason == 'output_blocked'
        assert owner.try_begin(OCCURRENCE) is None
        assert owner._active[OCCURRENCE] == 1
        assert owner._grants[original_grant.grant_id].remaining == 2
        assert list(queue.submit(compute, scope=lambda _: 'e' * 64, input=row(1))) == []
        wait_until(lambda: queue._call_states[1]['generation'] is not None)
        assert not second.is_set()
        held(); held()  # Release of this demand fact is idempotent.
        held = None
        queue._activate_controlled()
        assert second.wait(2)
        allow_finish.set()
        assert list(queue.finish()) == [row(0), row(1)]
        assert owner.callbacks_idle(OCCURRENCE)
    finally:
        if held is not None:
            held()
        allow_finish.set()
        queue.close(timeout=2)


@pytest.mark.parametrize('physical', [False, True])
@pytest.mark.parametrize('recover', [False, True])
def test_original_publication_wait_reports_pressure_until_its_exit(physical, recover, parked=False):
    owner, _ = slots(shared=True)
    owner.try_begin(OCCURRENCE)
    grant(owner, request(owner))
    queue = calls(owner)
    value = WorkerGraphRunner.__new__(WorkerGraphRunner)
    value.partition = 'p'
    value._active_outputs = {OCCURRENCE: [False, False]}
    value._condition = threading.Condition()
    value._wake_generation = 0
    value._credits = {} if physical else {'held': object()}
    value._credit_limit = 1
    value._park_mode = parked
    value._terminal_delivery_sequence = 0
    value.bounds = owner._bounds
    value.services = NS(check_stop=lambda: None)
    value.e = NS(_kernels={(OCCURRENCE, 'p'): NS(_calls=queue)},
                 _transport=NS(has_capacity=True), _cancel_event=threading.Event())
    primary = RuntimeError('original output owner stopped')
    observed = []
    def advance():
        if physical and not observed:
            return False  # First local drain precedes the actual put attempt.
        assert owner._demand[OCCURRENCE].reason == 'output_blocked'
        assert owner.try_begin(OCCURRENCE) is None
        observed.append('wait')
        if not recover:
            raise primary
        value._credits.clear()
        return True
    value._advance_local_delivery = advance
    def prepare(*a, **kw):
        if not physical:
            assert queue._output_waits == 0
            raise primary
        return b'original body', 'frames', ()
    value._prepare_transfer_records = prepare
    def put(*a, **kw):
        if observed:
            raise primary
        observed.append('put')
        raise DataflowError('CAPACITY_PENDING', 'actual peer window', retryable=True,
                           context={'transport_publication_pending': True})
    value._peer = NS(put=put)
    try:
        with pytest.raises(RuntimeError) as error:
            value._publish_records((row(0),), edge=None, spec=None, target=None,
                delivery='original-delivery', first_sequence=0, last_sequence=0,
                output_releases=())
        assert error.value is primary
        assert 'wait' in observed
        assert queue._output_waits == 0
        assert owner._demand[OCCURRENCE].reason == 'input_wait'
        assert owner.callbacks_idle(OCCURRENCE)
    finally:
        queue.close(timeout=2)


@pytest.mark.parametrize('physical', [False, True])
@pytest.mark.parametrize('recover', [False, True])
def test_parkable_terminal_wait_keeps_original_output_pressure_and_failure(physical, recover):
    test_original_publication_wait_reports_pressure_until_its_exit(physical, recover, parked=True)


@pytest.mark.parametrize('generator', [False, True])
def test_actual_fused_shared_group_keeps_progress_and_original_callback_bound(tmp_path, generator):
    import time
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from test_module_09_callback_fixture import observed, scalar, assert_lifetimes
    path = str(tmp_path / 'calls.jsonl')
    def expand(record):
        with observed(path, 'A'):
            for offset in range(4):
                yield {'id': record['id'] * 4 + offset}
    limit = 2 if generator else 1
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread',
                memory_bytes=256*1024**2, node_groups={'chain': limit}),
            limits={'timeout_s': 15, 'checkpoint_rows': 1000,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                    # Eight small outputs fit the original memory/storage grants.
                    # The generator still must stop by demand before this cap.
                    'max_output_rows': 8,
                    'max_state_bytes': 1024**2, 'max_control_bytes': 8*1024**2,
                    'max_scratch_bytes': 64*1024**2}):
        dataset = (data.range(2).flat_map(expand, concurrency_group='chain') if generator
                   else data.range(8).map(scalar(path, 'A'), concurrency_group='chain'))
        dataset = dataset.map(scalar(path, 'B'), concurrency_group='chain').map(
            scalar(path, 'C'), concurrency_group='chain')
        rows, result = dataset.iter_rows(), []
        try:
            for record in rows:
                result.append(record['id'])
                time.sleep(.01)
        finally:
            rows.close()
        assert result == list(range(8))
    log, _ = assert_lifetimes(path, limit=limit)
    assert {entry['stage'] for entry in log} == {'A', 'B', 'C'}
