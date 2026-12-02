"""Cut queue retention keeps the received immutable DTO, not hypothetical copies."""
from types import SimpleNamespace
import pytest
from demiflow.execution.contracts.dataflow import CutRequest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def cut(count):
    return {'kind': 'cut', 'request': CutRequest('a' * 64, 0, 0, 0,
        tuple(str(index).zfill(64) for index in range(count)), False)}


def test_original_cut_dto_fits_14k_without_charging_uncreated_copy_shapes():
    command = cut(40)
    runner = SimpleNamespace(bounds=SimpleNamespace(max_resident_bytes=14336))
    size = WorkerGraphRunner._queued_command_bytes(runner, command)
    from demiflow.execution.contracts.control_memory import owned_control_memory
    peak = owned_control_memory(command, maximum=14336, unique=True)
    assert 0 < size < peak <= 14336
    assert len(command['request'].participants) == 40


def test_actual_oversized_cut_owner_remains_refused():
    runner = SimpleNamespace(bounds=SimpleNamespace(max_resident_bytes=14336))
    with pytest.raises(DataflowError, match='original resident room'):
        WorkerGraphRunner._queued_command_bytes(runner, cut(80))


def test_retained_projection_never_bypasses_the_original_walk_peak():
    import sys
    from demiflow.execution.contracts.control_memory import owned_control_memory
    value = ['x' * 2048] * 20
    retained = owned_control_memory(value, maximum=14336, unique=True, retained_only=True)
    assert retained == sys.getsizeof(value) + sys.getsizeof(value[0])
    peak = owned_control_memory(value, maximum=14336, unique=True)
    assert peak == retained + 256 + 128 * 2
    with pytest.raises(DataflowError, match='original resident room'):
        owned_control_memory(value, maximum=retained, unique=True, retained_only=True)
    with pytest.raises(ValueError, match='unique ownership'):
        owned_control_memory(value, maximum=14336, retained_only=True)


def test_original_pending_cut_keeps_one_owner_after_command_stack_exits():
    from collections import deque
    import threading
    from demiflow.execution.contracts.record_codec import admit_workspace
    from test_runtime_v3_c import bounds
    command = cut(40)
    runner = object.__new__(WorkerGraphRunner)
    runner.bounds = bounds(max_resident_bytes=14336)
    runner._condition = threading.Condition()
    runner._queue, runner._cut_controls = deque((command,)), deque()
    runner._active_command, runner._cut = command, command['request']
    runner._frame_metadata_bytes = None
    combined = runner._retained_frame_control_bytes()
    # This is the original 14KiB window, with an actually separate material
    # workspace. The already exited control walk does not keep that room.
    admit_workspace(4096, runner.bounds, retained=combined)
    runner._queue.clear()
    runner._active_command = None
    runner._frame_metadata_bytes = None
    pending = runner._retained_frame_control_bytes()
    assert 0 < combined - pending < 1024
    assert pending > 4096  # The real pending DTO did not vanish with the stack.
    runner._cut = None
    runner._frame_metadata_bytes = None
    assert runner._retained_frame_control_bytes() == 0
