"""Finite test envelopes and actual compiled kernels for record consumers."""
from contextlib import contextmanager
from demiflow.execution.contracts.control_memory import SMALL_REPLY_BYTES
from demiflow.execution.contracts import record_codec
from demiflow.execution.scheduler.driver_control import OPTIONAL_TAIL_BYTES
from demiflow.execution.hosts.worker_bootstrap import _CONTROL_READ_CHUNK


def record_limits(rows, *, worker_mode='process'):
    # Original control partitions coexist: control, completion, failure,
    # bounded carrier ingress, and optional tail. This is an explicit test
    # deployment calculation, not a new production grant or a budget fallback.
    raw = 0 if worker_mode == 'thread' else _CONTROL_READ_CHUNK + 4
    minimum = (2 * SMALL_REPLY_BYTES + 16384) + 2 * SMALL_REPLY_BYTES + SMALL_REPLY_BYTES
    minimum += 4096 + 3 * raw + 2 * SMALL_REPLY_BYTES + OPTIONAL_TAIL_BYTES
    payload = max(record_codec.row_bytes(row, max_bytes=4096) for row in rows)
    # Two workers may each coexist with one reply and one worst actual typed
    # row codec workspace. The original plan grants control memory/8.
    row_workspace = max(record_codec.raw_workspace(record_codec.dumps_row(row, max_bytes=4096)) for row in rows)
    control = minimum + 2 * (SMALL_REPLY_BYTES + row_workspace)
    assert payload <= 4096 and control < 2 * 1024**2
    return dict(memory_bytes=8 * control, max_row_bytes=4096, max_batch_bytes=8192,
                max_state_bytes=32768, checkpoint_rows=1, checkpoint_interval_ms=60000)


@contextmanager
def compiled_kernel(tmp_path, dataset):
    from test_runtime_v3_real_seams import prepared, reader_services
    from demiflow.execution.kernels.dataflow import make_kernel
    from demiflow.execution.kernels.operator import OperatorKernel
    with prepared(tmp_path, dataset) as (execution, services):
        runtime = reader_services(execution, services)
        node, = (node for node in execution._graph.nodes if node.kind == 'transform')
        kernel = make_kernel(node.kernel, services=runtime, partition_id='test-partition')
        assert type(kernel) is OperatorKernel
        try:
            kernel.start()
            yield kernel, runtime, node
        finally:
            kernel.close()
