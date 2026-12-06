"""Cold restore refuses raw-copy pressure before opening original material."""
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.operator_restore import install


def test_carrier_read_admits_join_and_iterator_copies_before_store_io():
    read = []
    store = SimpleNamespace(read=lambda *args, **kwargs: read.append(args))
    executor = SimpleNamespace(_operator_restore=None,
        _physical=SimpleNamespace(operator_checkpoint={}),
        _frame_workspace=FrameWorkspace(16384, lambda _: None),
        _services=SimpleNamespace(store=store,
            bounds=SimpleNamespace(max_state_bytes=16384, max_control_bytes=16384)))
    reference = ArtifactRef('a'*64, 8192, 'store', 'a'*64, 'application/json')
    with pytest.raises(DataflowError) as failure:
        install(executor, reference, work=None)
    assert failure.value.code == 'BUDGET_EXCEEDED'
    assert read == []
    assert executor._operator_restore is None
    assert executor._frame_workspace.query() == 16384


def test_cold_codec_cannot_spend_unrelated_room_beyond_its_sealed_window():
    from demiflow.execution.contracts.operator_checkpoint_spec import SCHEMA
    read = []
    store = SimpleNamespace(read=lambda *args, **kwargs: read.append(args))
    spec = dict(schema=SCHEMA, units={'unit': dict(stage_id='stage',
        limits=dict(restore_metadata_bytes=4096, restore_workspace_bytes=4096, restore_carrier_workspace_bytes=4096))})
    executor = SimpleNamespace(_operator_restore=None,
        _physical=SimpleNamespace(operator_checkpoint=spec),
        _frame_workspace=FrameWorkspace(65536, lambda _: None),
        _services=SimpleNamespace(store=store,
            bounds=SimpleNamespace(max_state_bytes=16384, max_control_bytes=16384)))
    reference = ArtifactRef('a'*64, 8192, 'store', 'a'*64, 'application/json')
    with pytest.raises(DataflowError, match='sealed original codec window'):
        install(executor, reference, work=SimpleNamespace(stage_id='stage'))
    assert not read and executor._frame_workspace.query() == 65536
