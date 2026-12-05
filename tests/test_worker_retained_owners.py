"""Repeated admission preserves the real owners without rescanning idle state."""
from collections import deque
import threading
from types import SimpleNamespace
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError

from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.kernels.operator import OperatorKernel


def test_idle_known_kernels_keep_exact_hold_while_unknown_state_is_remeasured(monkeypatch):
    observed = []
    def held(kernel):
        observed.append(kernel)
        return kernel.actual
    monkeypatch.setattr(OperatorKernel, 'retained_resident_bytes', property(held))
    def kernel(actual, *, measured=False):
        result = object.__new__(OperatorKernel)
        result.actual, result._measured_task = actual, measured
        result._calls=None
        return result
    left, right, task = kernel(500), kernel(700), kernel(900, measured=True)
    runner = object.__new__(WorkerGraphRunner)
    runner.e = SimpleNamespace(_kernels={('left', 'p'): left, ('right', 'p'): right, ('task', 'p'): task})
    runner._region_members = ()
    first = runner._retained_kernel_bytes()
    assert first > 2100  # The original aggregate's own index is held too.
    observed.clear()
    assert runner._retained_kernel_bytes() == first
    assert observed == [task]
    previous = runner._enter_node('left')
    left.actual += 100
    task.actual += 50  # Unknown business state is never assumed immutable.
    assert runner._retained_kernel_bytes() == first + 150
    runner._leave_node(previous)
    observed.clear()
    assert runner._retained_kernel_bytes() == first + 150
    assert observed == [task]


@pytest.mark.parametrize('direct',[False,True])
def test_original_queue_custody_invalidates_cached_union_on_real_accept_and_remove(monkeypatch,direct):
    from demiflow.execution.contracts import record_codec
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.worker.receiver_admission import ReceiverAdmission, QueuedInput
    runner = object.__new__(WorkerGraphRunner)
    runner._condition = threading.Condition(threading.RLock())
    runner._queue, runner._queue_metadata_bytes = deque(), 0
    runner._frame_metadata_bytes = None
    runner._active_command, runner._active_input_values = None, ()
    runner._checkpoint_ingress, runner._read_batch = {}, None
    runner.bounds = SimpleNamespace(max_pending_events=8)
    runner.e = SimpleNamespace(_frame_workspace=FrameWorkspace(65536, lambda: None))
    admission = runner._receiver_admission = ReceiverAdmission(runner)
    calls, original = [], record_codec.metadata_bytes
    def measure(value):
        calls.append(value)
        return original(value)
    monkeypatch.setattr(record_codec, 'metadata_bytes', measure)
    # Reserved descriptions are held by the original queue grant; the active
    # stack takes that same original object when actual dequeue succeeds.
    command = QueuedInput(dict(kind='data', edge_id='edge', producer_partition='p',
        delivery_id='delivery', first_route_sequence=0, details='x' * 2000))
    with runner._condition:
        assert admission.offer(command)[1]
    assert runner._retained_frame_control_bytes() == 0
    runner._active_command = command
    runner._remove_queued(command)
    actual = runner._retained_frame_control_bytes()
    assert actual > 2000 and not runner._queue
    count = len(calls)
    for _ in range(10):
        assert runner._retained_frame_control_bytes() == actual
    assert len(calls) == count
    # A checkpoint control temporarily owns active_command while the original
    # data iterator is suspended. Its retry must not acquire a second queue.
    original_command=dict(command) if direct else command
    runner._active_delivery=SimpleNamespace(command=original_command)
    runner._active_command={'kind':'cut'}
    original_room=runner.e._frame_workspace.query()
    with runner._condition:
        receipt,queued=admission.offer(QueuedInput(dict(command)))
        assert receipt['phase']=='queue_accepted' and not queued and not runner._queue
        with pytest.raises(DataflowError,match='original receiver description'):
            admission.offer(QueuedInput(dict(command,details='changed')))
    assert runner.e._frame_workspace.query()==original_room
    runner._active_command=command
    runner._active_delivery=None
    admission.complete(original_command)
    runner._active_command=None
    with runner._condition:
        receipt,queued=admission.offer(QueuedInput(dict(command)))
        assert receipt['phase']=='queue_accepted' and not queued and not runner._queue
    retained = admission.retained_bytes
    other = QueuedInput(dict(command, delivery_id='next'))
    admission.complete(other)
    assert admission.retained_bytes == original((admission.blocked, admission.completed))
    assert retained > 0


def test_terminal_scratch_copy_shares_room_with_an_existing_control_owner(tmp_path):
    from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
    from demiflow.execution.contracts.record_codec import frame_parts, _encode_payload
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.segments import block_chunks
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_c import bounds, make
    limits = bounds(max_resident_bytes=14336, max_row_bytes=8192, max_batch_bytes=16384)
    other = bytearray(4000)
    def frame(function, *args, _frame_retained=0, **options):
        return function(*args, resident_bytes=limits.max_resident_bytes,
            retained=len(other) + blocks.retained_bytes + _frame_retained, **options)
    with store_fixture(tmp_path) as (_, store, _):
        blocks = TerminalBlocks(SimpleNamespace(store=store, bounds=limits), 'worker',
            budget={'schema': TERMINAL_WORKSPACE, 'resident_bytes': 14336}, frame_call=frame)
        expected = bytearray()
        try:
            for index in range(8):
                row = {'n': index}
                record = make('Record', inline=row, encoded_bytes=len(_encode_payload(row, max_bytes=8192)))
                size, chunks = frame_parts(record, limits)
                parts = tuple(chunks)
                expected.extend(b''.join(parts))
                blocks.append_parts(record, iter(parts), size=size)
            parts = blocks.manifest_partitions()
            assert len(parts) == 1 and parts[0]['rows'] == 8
            from demiflow.execution.contracts.dataflow import ArtifactRef
            raw = b''.join(block_chunks(store, ArtifactRef(**parts[0]['data_ref']), limits))
            assert raw == bytes(expected)
            assert len(other) == 4000  # No external holding was refunded to fit.
        finally:
            blocks.close()


def test_manifest_stream_preserves_canonical_json_with_closed_unicode_and_numbers():
    import json
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
    from test_runtime_v3_c import bounds
    limits = bounds(max_resident_bytes=1 << 20)
    blocks = TerminalBlocks(SimpleNamespace(bounds=limits), 'worker',
        budget={'schema': TERMINAL_WORKSPACE, 'resident_bytes': 1 << 20})
    value = {'z': [1, -2, 1.25, -0.0, None, True, False],
             'a': {'键': '中文\n"\\', 'empty': [], 'obj': {}},
             'columns': ['column-' + str(n) for n in range(100)]}
    size, chunks = blocks.manifest_chunks(value)
    actual = b''.join(chunks)
    expected = json.dumps(value, sort_keys=True, ensure_ascii=False,
                          allow_nan=False, separators=(',', ':')).encode('utf-8')
    assert actual == expected and size == len(expected)
    blocks.close()
