"""Closed original owners return memory without depending on cyclic GC timing."""
from functools import partial
import gc
import weakref
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.storage.block_capture import capture_record_blocks
from demiflow.execution.storage.segments import RecordBlocks
from test_module_14_contract_followthrough import original_store


def test_closed_forest_and_capture_release_without_collector(tmp_path):
    with original_store(tmp_path) as (_,store,bounds):
        frame = FrameWorkspace(bounds.max_resident_bytes, lambda _:None)
        previous = gc.isenabled()
        gc.disable()
        try:
            for _ in range(24):
                blocks = RecordBlocks(store,bounds,'p',check_stop=lambda:None)
                blocks.bind_native_accounting(partial(frame.account_native,bounds=bounds),bounds=bounds)
                blocks._block(None)  # Real forest's bound frame/metadata callbacks.
                frozen = capture_record_blocks(blocks,bounds=bounds)
                refs = weakref.ref(blocks), weakref.ref(frozen)
                frozen.close();blocks.close()
                del frozen,blocks
                assert all(ref() is None for ref in refs)
                assert frame.native_bytes == 0
        finally:
            if previous: gc.enable()


def test_retained_child_cannot_use_an_exited_parent_account(tmp_path):
    import pytest
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with original_store(tmp_path) as (_,store,bounds):
        blocks = RecordBlocks(store,bounds,'p',check_stop=lambda:None)
        key = blocks._block(None)
        forest = blocks.blocks[key][1]
        ref = weakref.ref(blocks)
        blocks.close()
        del blocks
        assert ref() is None
        with pytest.raises(DataflowError,match='Original block accounting owner'):
            forest._frame_call(lambda:None)
        with pytest.raises(DataflowError,match='Original block accounting owner'):
            with forest._metadata_context({}): pass
