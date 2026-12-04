"""The worker retains 08's actual child inventory until physical retirement."""
import asyncio
import os
import sys
import time
import pytest

from test_module_08_guarded_process import original
from test_module_08_process_owner import owner, work
from test_module_09_physical_cleanup import executor
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_worker_closes_actual_child_before_its_store_and_original_pump(owner, monkeypatch):
    worker, _ = executor()
    worker._timeout_ms = 4000
    worker._instance_store = worker._services.store = owner.store
    worker._frame_workspace = owner.workspace
    worker._process_owner = owner.physical
    port = owner.physical.bind_work(work(1), assignment_epoch=1).operator('c' * 64)
    process = asyncio.run(port.spawn_ipc([sys.executable, '-B', '-c', 'import time; time.sleep(30)'],
        cwd=str(owner.root), env=dict(os.environ), shutdown_timeout_s=2, limit=64, deadline=time.monotonic()+3))
    charged = owner.workspace.query()
    assert charged < owner.workspace.limit and owner.store.open_file_slots > 0
    close, attempts = owner.physical.close, []
    async def unknown_once(*, shutdown_timeout_s):
        assert worker._work_start_thread.is_alive() and not worker._service_stop
        attempts.append(True)
        if len(attempts) == 1:
            raise DataflowError('UNKNOWN_EFFECT', 'Original child retirement is not yet confirmed')
        await close(shutdown_timeout_s=shutdown_timeout_s)
    monkeypatch.setattr(owner.physical, 'close', unknown_once)
    try:
        with pytest.raises(BaseExceptionGroup, match='worker cleanup failed'):
            worker.close()
        assert worker._process_owner is owner.physical and not worker._closed
        assert owner.workspace.query() == charged and owner.store.open_file_slots > 0
        worker.close()
        assert worker._closed and worker._process_owner is None
        assert owner.workspace.query() == owner.workspace.limit and owner.store.open_file_slots == 0
        assert len(owner.journal.retired) == 1 and process._closed
        assert not worker._work_start_thread.is_alive()
    finally:
        monkeypatch.setattr(owner.physical, 'close', close)
        if not worker._closed:
            worker.close()
