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
    assert 10000 < size <= 14336
    assert len(command['request'].participants) == 40


def test_actual_oversized_cut_owner_remains_refused():
    runner = SimpleNamespace(bounds=SimpleNamespace(max_resident_bytes=14336))
    with pytest.raises(DataflowError, match='original resident room'):
        WorkerGraphRunner._queued_command_bytes(runner, cut(80))
