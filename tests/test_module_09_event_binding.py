"""A late original event must never inherit a reused instance's current work."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_runtime_v3_b import worker_env, _start


@pytest.mark.parametrize('binding', [None, (None, None), (object(), 1), ('a'*64, 1),
                                      [None, None], (None, 1)])
def test_business_event_refuses_missing_or_untyped_binding_before_sequence(binding):
    value = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    value._work_binding = (NS(work_id='b'*64), 99)
    value._identity = lambda: pytest.fail('invalid binding reached physical identity/sequence')
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        value._event('progress', payload={}, work_binding=binding)


def test_actual_worker_late_progress_keeps_original_binding(tmp_path):
    from dataclasses import replace
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        value = item.worker
        original = value._work_binding
        later = replace(original[0], work_id='c'*64)
        with value._control_lock:
            value._work_binding = (later, original[1]+1)
        try:
            before = value._event_sequence
            with pytest.raises(DataflowError, match='original work binding'):
                value._event('progress', payload={})
            assert value._event_sequence == before
            event = value._event('progress', payload={}, work_binding=original)
            assert (event.work_id, event.assignment_epoch) == (original[0].work_id, original[1])
            for kind in ('ready', 'closed', 'failure'):
                event = value._event(kind, payload={})
                assert event.work_id is event.assignment_epoch is None
        finally:
            with value._control_lock:
                value._work_binding = original


def test_original_participant_projection_distinguishes_chunks_and_retires_idle_binding():
    from test_chunk_contract import work, chunk
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from demiflow.execution.contracts.chunk_checkpoint import participant
    value = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    value._work_binding = None
    assert value._participant_ids() == ()
    first, second = work(), work(chunk(1))
    seen = []
    for original in (first, second):
        value._work_binding = (original, 1)
        assert value._participant_ids() == (participant(original),)
        seen.extend(value._participant_ids())
    assert len(set(seen)) == 2
    # The whole projection keeps its original stable stage/partition scheme.
    value._work_binding = (NS(stage_id=first.stage_id, partition_id=first.partition_id,
                              work_id=first.work_id, chunk=None), 1)
    assert value._participant_ids() == (compute_participant_id(first.stage_id, first.partition_id),)
    value._work_binding = None
    assert value._participant_ids() == ()
