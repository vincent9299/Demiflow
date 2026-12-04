"""Real 09/14/16 admission of repeated slices and save failure/retry."""
import gc
import pytest
import pyarrow as pa
from demiflow.execution.contracts.buffer_layout import native_ipc_storage_bound
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.segments import RecordBlocks
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_module_14_contract_followthrough import original_store


def test_same_parent_original_window_and_actual_save_retry(tmp_path):
    with original_store(tmp_path) as (_, store, bounds):
        frame = FrameWorkspace(bounds.max_resident_bytes, lambda _: None)
        owner = RecordBlocks(store, bounds, 'p', check_stop=lambda: None)
        owner.bind_native_accounting(lambda p, s: frame.account_native(p, s, bounds=bounds), bounds=bounds)
        batch = pa.record_batch({'x': list(range(16384))}).slice(0, 1)
        proof = native_ipc_storage_bound(batch, bounds=bounds)
        owner.append_arrow_batch(batch, durable=False)
        frame.limit = proof['sizing_workspace_bytes'] + 32768
        with frame.business_scope():
            owner.append_arrow_batch(batch, durable=False)
        assert owner.rows == 2
        original = owner.native_holdings(bounds=bounds)
        with frame.save_scope(), pytest.raises(DataflowError):
            owner.flush()
        assert owner.rows == 2
        assert owner.native_holdings(bounds=bounds).holdings == original.holdings
        frame.limit = proof['save_workspace_bytes'] + 65536
        with frame.save_scope():
            owner.flush()
        assert owner.rows == 2
        # The earlier query is an actual owner of the old parent. Saving
        # cannot retire that pin until the query itself leaves.
        assert owner.native_holdings(bounds=bounds).holdings
        del original
        gc.collect()
        assert not owner.native_holdings(bounds=bounds).holdings
        owner.close()
        del owner
        gc.collect()
        assert frame.native_bytes == 0
