"""FileReader's remaining JSON structural holding and binary D11 obligations."""
import gc
import hashlib
import io
import sys
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import BufferRowRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.sources import binary_rows, file_formats
from test_d11_transports import bounds, endpoint


def test_unmatched_json_stack_growth_is_admitted_before_more_input():
    stream = io.BytesIO(b'[' * 10000 + b'0' + b']' * 10000)
    holds = []
    def admit(peak):
        if peak > 8192:
            raise DataflowError('BUDGET_EXCEEDED', 'original grant exhausted')
    values = file_formats.json_items(stream, 'missing', max_bytes=1 << 20, chunk=8,
        admit=admit, hold=holds.append, check_stop=lambda: None)
    with pytest.raises(DataflowError, match='grant exhausted'):
        list(values)
    assert stream.tell() < 100 and holds[-1] == 0


def test_unmatched_json_depth_has_existing_codec_ceiling():
    stream = io.BytesIO(b'[' * 10000)
    with pytest.raises(DataflowError, match='codec depth bound'):
        list(file_formats.json_items(stream, 'missing', max_bytes=1 << 20, chunk=8,
            admit=lambda size: None, hold=lambda size: None, check_stop=lambda: None))
    assert stream.tell() <= 136


@pytest.mark.parametrize('chunk', [7, 4096])
def test_json_selected_yield_keeps_outer_paths_and_complete_state_charged(chunk):
    prefix = '.'.join(['long_key'] * 12) + '.item'
    body = b'{"long_key":' * 12 + b'[1,2]' + b'}' * 12
    holds = []
    values = file_formats.json_items(io.BytesIO(body), prefix, max_bytes=1 << 20, chunk=chunk,
        admit=lambda size: None, hold=holds.append, check_stop=lambda: None)
    assert next(values) == 1
    state = values.gi_frame.f_locals
    actual = (sys.getsizeof(state['frames']) + sys.getsizeof(state['paths']) + sys.getsizeof(state['data'])
        + sys.getsizeof(state['token_bytes']) + sys.getsizeof(state['skeleton'])
        + sum(sys.getsizeof(frame) + sys.getsizeof(frame[2]) for frame in state['frames'])
        + sum(sys.getsizeof(path) for path in state['paths']))
    assert holds[-1] >= actual > 1000
    assert next(values) == 2
    values.close()
    assert holds[-1] == 0


def _binary_reader(path, bounds, allocate, stop=lambda: None, include_paths=True):
    services = NS(bounds=bounds, assignment=None, output_buffer=allocate, check_stop=stop)
    return NS(_services=services, _options={'include_paths': include_paths}, _file_index=0,
        _binary_fact=(path.stat().st_size, hashlib.sha256(path.read_bytes()).hexdigest()),
        _admit_decode=lambda peak: None)


def test_binary_output_uses_bounded_readinto_and_one_physical_owner(tmp_path, bounds, monkeypatch):
    path = tmp_path/'a.bin'; body = bytes(range(256))*19; path.write_bytes(body)
    transport = PeerBuffers(bounds=bounds, endpoint=endpoint('binary'))
    allocations, reads, aliases = [], [], []
    def allocate(size, **kwargs):
        allocations.append((size, kwargs))
        return transport.allocate_output(size, shared=True, **kwargs)
    reader = _binary_reader(path, bounds, allocate)
    original_open = open
    class ReadintoOnly:
        def __init__(self, stream): self.stream = stream
        def __enter__(self): return self
        def close(self): return self.stream.close()
        def fileno(self): return self.stream.fileno()
        def readinto(self, view):
            reads.append(len(view)); aliases.append(view)
            return self.stream.readinto(view)
        def read(self, size):
            assert size == 1, 'full private bytes allocation'
            return self.stream.read(size)
    monkeypatch.setattr(binary_rows, 'open', lambda *args, **kwargs: ReadintoOnly(original_open(*args, **kwargs)), raising=False)
    row = binary_rows.read_binary_row(reader, str(path), display_path='a.bin', chunk=97)
    assert type(row) is BufferRowRef and row['bytes'] == body and row['path'] == 'a.bin'
    assert len(allocations) == 1 and allocations[0][0] == len(body)
    assert allocations[0][1]['alignment'] == 64 and max(reads) <= 97
    assert row.block.buffers[0].readonly
    for alias in aliases:
        with pytest.raises(ValueError): len(alias)
    assert transport.retained_bytes >= len(body)
    del row; gc.collect(); transport.drain_releases()
    assert not transport._allocations and not transport.retained_bytes
    transport.close()


@pytest.mark.parametrize('body,has_port', [(b'', True), (b'abc', False)])
def test_binary_empty_and_unavailable_port_keep_original_bytes(tmp_path, bounds, body, has_port):
    path = tmp_path/'a.bin';path.write_bytes(body)
    def forbidden(*args, **kwargs): raise AssertionError('empty output allocated')
    reader = _binary_reader(path, bounds, forbidden if has_port else None)
    row = binary_rows.read_binary_row(reader, str(path), display_path='a.bin', chunk=1)
    assert type(row) is dict and type(row['bytes']) is bytes and row == {'bytes': body, 'path': 'a.bin'}


@pytest.mark.parametrize('failure', ['mutation', 'short', 'cancel', 'io', 'close'])
def test_binary_failure_does_not_seal_or_release_live_writable_alias(tmp_path, bounds, monkeypatch, failure):
    path = tmp_path/'a.bin';path.write_bytes(b'x'*2048)
    transport = PeerBuffers(bounds=bounds, endpoint=endpoint('binary-failure'))
    outputs, aliases = [], []
    def allocate(size, **kwargs):
        output = transport.allocate_output(size, shared=True, **kwargs); outputs.append(output)
        return output
    reader = _binary_reader(path, bounds, allocate)
    original_open = open
    class Broken:
        def __init__(self, stream): self.stream = stream; self.first = True
        def __enter__(self): return self
        def close(self):
            self.stream.close()
            if failure == 'close': raise OSError('original input close')
        def fileno(self): return self.stream.fileno()
        def read(self, size): return self.stream.read(size)
        def readinto(self, view):
            aliases.append(view)
            if self.first:
                self.first = False
                if failure == 'short': return 0
                if failure == 'cancel': raise DataflowError('CANCELLED', 'original stop')
                if failure == 'io': raise OSError('original read')
                if failure == 'mutation':
                    with original_open(path, 'r+b') as changed: changed.write(b'y')
            return self.stream.readinto(view)
    monkeypatch.setattr(binary_rows, 'open', lambda *args, **kwargs: Broken(original_open(*args, **kwargs)), raising=False)
    with pytest.raises((DataflowError, OSError)):
        binary_rows.read_binary_row(reader, str(path), display_path='a.bin', chunk=31)
    assert outputs and not outputs[0]._state.sealed
    for alias in aliases:
        with pytest.raises(ValueError): len(alias)
    assert not transport._allocations and not transport.retained_bytes
    transport.close()


def test_binary_fixed_size_and_grant_reject_before_allocation(tmp_path, bounds):
    path=tmp_path/'a.bin';path.write_bytes(b'x'*2048)
    def forbidden(*args, **kwargs): raise AssertionError('output allocated')
    reader=_binary_reader(path,bounds,forbidden)
    def deny(peak): raise DataflowError('BUDGET_EXCEEDED','original grant exhausted')
    reader._admit_decode=deny
    with pytest.raises(DataflowError,match='grant exhausted'):
        binary_rows.read_binary_row(reader,str(path),display_path='a.bin',chunk=31)
    path.write_bytes(b'x')
    with pytest.raises(DataflowError,match='size differs'):
        binary_rows.read_binary_row(reader,str(path),display_path='a.bin',chunk=31)


def test_public_binary_files_use_original_work_output_and_keep_bytes(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    path=tmp_path/'public.bin';body=bytes(range(256))*257;path.write_bytes(body)
    allocations=[]; originals=[]
    allocate=DataflowWorkerExecutor._allocate_work_output
    read=binary_rows.read_binary_row
    def capture(worker, work, epoch, size, **kwargs):
        result=allocate(worker,work,epoch,size,**kwargs)
        allocations.append((work.work_id,epoch,size));return result
    def observed(reader,*args,**kwargs):
        result=read(reader,*args,**kwargs)
        assert type(result) is BufferRowRef
        originals.append((reader._services.work.work_id,reader._services.assignment_epoch))
        return result
    monkeypatch.setattr(DataflowWorkerExecutor,'_allocate_work_output',capture)
    monkeypatch.setattr(binary_rows,'read_binary_row',observed)
    with RunContext.start(tmp_path/'run',limits={'timeout_s':30}) as run, local_execution(workers=1,worker_mode='thread'):
        rows=data.read_binary_files(str(path),include_paths=True).take_all(max_rows=1_000_000,max_bytes=1024**3)
        assert rows==[{'bytes':body,'path':str(path)}] and type(rows[0]['bytes']) is bytes
        assert run.journal.execution_commits('action-1')[-1]['status']=='acked'
    assert len(allocations)==len(originals)==1
    assert allocations[0][:2]==originals[0] and allocations[0][2]==len(body)


def test_binary_read_error_retains_input_close_responsibility_and_primary(tmp_path, bounds, monkeypatch):
    path = tmp_path/'bad.bin'; path.write_bytes(b'x'*2048)
    transport = PeerBuffers(bounds=bounds, endpoint=endpoint('binary-two-errors'))
    reader = _binary_reader(path, bounds,
        lambda size, **kw: transport.allocate_output(size, shared=True, **kw))
    original_open = open
    class Broken:
        def __init__(self, stream): self.stream = stream; self.attempts = 0
        def fileno(self): return self.stream.fileno()
        def readinto(self, view): raise OSError('primary read failure')
        def close(self):
            self.attempts += 1
            if self.attempts == 1: raise OSError('secondary close failure')
            self.stream.close()
    monkeypatch.setattr(binary_rows, 'open', lambda *a, **kw: Broken(original_open(*a, **kw)), raising=False)
    with pytest.raises(OSError, match='primary read failure') as caught:
        binary_rows.read_binary_row(reader, str(path), display_path='bad.bin', chunk=31)
    assert any('Binary input cleanup failed' in n for n in caught.value.__notes__)
    assert reader._stream is not None and not reader._stream.stream.closed
    from demiflow.execution.sources.source_readers import _close_source_handles
    _close_source_handles(reader, ('_stream',))
    assert reader._stream is None and not transport._allocations
    transport.close()
