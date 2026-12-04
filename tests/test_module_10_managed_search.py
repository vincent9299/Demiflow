"""Actual 08 guardian + 10 search IPC; fake journal is explicitly test-only."""
import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from demiflow.collect import SearchConfig
from demiflow.collect.native_search.runtime import NativeSearchSession, Worker
from demiflow.execution.operator_bindings.dataflow_search_runtime import SearchEffects
from test_module_08_guarded_process import original
from test_native_search_runtime import engines, server


class Effects:
    protocol_limit = 2 * 1024**2
    def __init__(self, control, journal=None):
        self.control = control
        self.journal = journal
        self.create_task = asyncio.create_task
        from demiflow.services.blocking_io import BlockingIOPool
        from test_runtime_v3_x import make_bounds
        self.io = BlockingIOPool(1, name='test-search-budget')
        self.services = SimpleNamespace(bounds=make_bounds())
        self.occurrence, self.run_id, self.route = 'c'*64, 'run', None
        self.requests, self.finished = [], []
        self.writes, self.reads = [], []
    def process_control(self):
        return self.control
    def child_policy(self):
        return None
    def cache_identity(self):
        return None
    def secret_values(self):
        return ()
    def admit_protocol_write(self, worker, message):
        self.writes.append(message.get('event', message.get('op')))
    def release_protocol_write(self, worker):
        pass
    def admit_protocol_read(self, worker, raw):
        self.reads.append(len(raw))
    def release_protocol(self, worker):
        pass
    def retain_protocol_notices(self, owner, size):
        pass
    async def open_http(self, request):
        self.requests.append(request)
        return SimpleNamespace(route_grant=None, selected=None)
    async def finish_http(self, attempt, receipt):
        self.finished.append(receipt)
    def unknown_http(self, attempt):
        raise AssertionError('complete test HTTP must not become unknown')


def test_real_search_pipe_birth_redirect_rebind_and_tree_close(original, tmp_path, engines, server):
    async def run():
        original.journal.drained = True
        effects = Effects(original.control, original.journal)
        session = NativeSearchSession(cache_path=tmp_path / 'cache.sqlite',
            config=SearchConfig(engines=({**engines[0], 'module': 'tests.native_search_fixtures.adapter'},),
                workers=1, host_interval_s=0, language='en', max_bytes=65536),
            execution_control=effects)
        try:
            result = await session.search('redirect')
            assert result['status'] == 'ok', result
            assert len(server[1]) == len(effects.requests) == len(effects.finished) == 2
            worker = session.workers[0]
            process, birth, directory = worker.process, worker.process.birth, worker.directory.name
            assert process.pid == birth.command['pid'] != birth.guardian['pid']
            from demiflow.execution.contracts.worker_process import child_process_birth_digest
            assert worker.execution_session == child_process_birth_digest(birth)
            original.journal.drained = True
            next_effects = Effects(original.new_control(), original.journal)
            session.execution_control = next_effects
            result = await session.search('second original work')
            assert result['status'] == 'ok', result
            assert worker.process is process and worker.process.birth == birth
            assert len(original.journal.births) == 1
            assert len(next_effects.requests) == len(next_effects.finished) == 1
            assert effects.reads and effects.writes and next_effects.reads
        finally:
            await session.aclose()
        assert not Path(directory).exists()
        assert original.counts == dict(files=0, memory=0)
        assert original.journal.retired[0].kind == 'tree_exited'
    asyncio.run(run())


@pytest.mark.asyncio
async def test_unknown_managed_close_keeps_original_handle_and_directory(tmp_path):
    class Control:
        closed = False
        def __init__(self):
            self.calls = []
        async def close(self, handle, **kwargs):
            self.calls.append(handle)
            if not self.closed:
                raise RuntimeError('actual tree remains unknown')
    effects = Effects(Control())
    worker = Worker(SimpleNamespace())
    import tempfile
    worker.directory = tempfile.TemporaryDirectory(dir=tmp_path)
    directory = worker.directory.name
    worker.process = process = object()
    worker._process_owner, worker._execution_effects = effects.control, effects
    with pytest.raises(RuntimeError, match='unknown'):
        await worker.close()
    assert worker.process is process and Path(directory).exists()
    effects.control.closed = True
    await worker.close()
    assert worker.process is None and not Path(directory).exists()
    assert effects.control.calls == [process, process]


def test_protocol_decoder_and_parallel_writes_share_original_business_window():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_c import make
    from dataclasses import replace
    effects = object.__new__(SearchEffects)
    effects.services = SimpleNamespace(bounds=replace(make('Bounds'), max_resident_bytes=8192), assignment=None)
    effects._protocol_holds = {}
    import threading
    effects._protocol_lock = threading.RLock()
    a, b = object(), object()
    effects.admit_protocol_write(a, {'v': 'x' * 400})
    assert effects._protocol_holds
    with pytest.raises(DataflowError):
        effects.admit_protocol_read(b, b'{"many":[' + b'0,' * 2000 + b'0]}')
    effects.release_protocol_write(a)
    effects.retain_protocol_notices(a, 8000)
    with pytest.raises(DataflowError):
        effects.admit_protocol_write(b, {'v': 'x' * 400})
    effects.retain_protocol_notices(a, 0)
    effects.admit_protocol_read(b, b'{"event":"ready"}')
    effects.release_protocol(b)
    assert effects._protocol_holds == {}


@pytest.mark.asyncio
async def test_renderer_unknown_close_still_closes_original_http_sender(tmp_path):
    import tempfile
    class Control:
        def __init__(self, unknown=False): self.unknown, self.calls = unknown, []
        async def close(self, process, **kwargs):
            self.calls.append(process)
            if self.unknown: raise RuntimeError('renderer tree unknown')
    sender, renderer = Worker(SimpleNamespace()), Worker(SimpleNamespace(), browser=True)
    sender_control, renderer_control = Control(), Control(True)
    for worker, control in ((sender,sender_control),(renderer,renderer_control)):
        worker.process = object()
        worker.directory = tempfile.TemporaryDirectory(dir=tmp_path)
        worker._process_owner, worker._execution_effects = control, Effects(control)
    sender._browser_peer = renderer
    sender_handle, renderer_handle = sender.process, renderer.process
    with pytest.raises(RuntimeError,match='renderer tree unknown'):
        await sender.close()
    assert sender_control.calls == [sender_handle] and renderer_control.calls == [renderer_handle]
    assert sender._browser_peer is renderer and renderer.process is renderer_handle
    assert Path(renderer.directory.name).exists()
    renderer_control.unknown = False
    await sender.close()
    assert sender.process is renderer.process is None and sender._browser_peer is None
    assert sender_control.calls == [sender_handle,sender_handle]
