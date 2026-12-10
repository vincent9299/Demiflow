"""Work-scoped output allocation keeps the original physical owner."""
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_b import worker_env, _start


def test_original_worker_output_port_accounts_alias_and_fences_after_physical_close(tmp_path):
    with worker_env(tmp_path) as env:
        producer = env.make()
        _start(producer.worker)
        worker = producer.worker
        port = worker._services.output_buffer
        assert callable(port) and worker._instance_services.output_buffer is None
        work, epoch = worker._work_binding
        with worker._frame_workspace.business_scope():
            output = port(64, alignment=64, deadline_ms=500)
            assert output._transport is worker._peer
            assert output._state.owner == (work.work_id, epoch)
            assert worker._peer.unpublished_outputs((work.work_id, epoch))
            child = output.buffer[:]
            child[:] = bytes(range(64))
            with pytest.raises(BufferError):
                output.close()
            assert worker._peer.unpublished_outputs((work.work_id, epoch))
            child.release()
            output.close()
        assert not worker._peer.unpublished_outputs((work.work_id, epoch))
    with pytest.raises(DataflowError) as stale:
        port(64, alignment=64, deadline_ms=500)
    assert stale.value.code == 'FENCED'


def test_output_port_checks_actual_work_space_before_allocating(tmp_path):
    with worker_env(tmp_path) as env:
        producer = env.make()
        _start(producer.worker)
        worker = producer.worker
        original = dict(worker._peer._allocations)
        with pytest.raises(DataflowError) as oversized:
            worker._services.output_buffer(worker._frame_workspace.limit + 1,
                alignment=64, deadline_ms=500)
        assert oversized.value.code == 'BUDGET_EXCEEDED'
        assert worker._peer._allocations == original
