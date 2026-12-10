"""Finite test envelopes and actual compiled kernels for record consumers."""
from contextlib import contextmanager
from demiflow.execution.contracts.control_memory import SMALL_REPLY_BYTES
from demiflow.execution.contracts import record_codec
from demiflow.execution.scheduler.driver_control import OPTIONAL_TAIL_BYTES


def record_limits(rows, *, provider='local'):
    # Explicit finite deployment for these <=4-row/two-worker tests. The real
    # original control trace (source/map/terminal/capture) needs 74,773 bytes of
    # driver metadata and 355,890 bytes for one decoded data event. Round each
    # to ORIGINAL 64-KiB reply blocks: two metadata blocks and six event blocks.
    # Source data and terminal data events can BOTH be live while delivery
    # waits for downstream credit. Each also keeps its actual row workspace.
    # This is not a production grant, sampled RSS, or admission bypass.
    from types import SimpleNamespace
    from demiflow.execution.hosts.configuration import driver_control_raw_window
    raw = driver_control_raw_window(SimpleNamespace(provider=provider, worker_mode='process'))
    control_base = 2 * SMALL_REPLY_BYTES + 16384
    minimum = control_base + 2 * SMALL_REPLY_BYTES + SMALL_REPLY_BYTES
    minimum += 4096 + 3 * raw + 2 * SMALL_REPLY_BYTES + OPTIONAL_TAIL_BYTES
    payload = max(record_codec.row_bytes(row, max_bytes=4096) for row in rows)
    row_workspace = max(record_codec.raw_workspace(record_codec.dumps_row(row, max_bytes=4096)) for row in rows)
    working = 2 * SMALL_REPLY_BYTES + 2 * (6 * SMALL_REPLY_BYTES + row_workspace)
    # bind_run_control reserves 1/8 spare for completion, 1/8 for ingress and
    # 1/4 for failure. The remaining half must cover this actual control owner.
    spare = 2 * (working - control_base)
    control = minimum + spare
    assert payload <= 4096 and working < 1024**2
    assert control < (3 * 1024**2 if provider == 'local' else 9 * 1024**2)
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
