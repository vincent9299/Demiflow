"""The public image source fills the original output allocation before sealing."""
from dataclasses import replace
import gc
from types import SimpleNamespace as NS

import numpy as np
from PIL import Image
import pytest

from demiflow.execution.sources.image_rows import read_image_row
from demiflow.execution.contracts.dataflow import BufferRowRef, describe_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from test_d11_transports import bounds, pair, record, endpoint
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('mode', ['RGB', 'RGBA', 'L', '1', 'I', 'F', 'I;16'])
def test_image_native_output_has_original_pixels_and_one_physical_owner(tmp_path, monkeypatch, bounds, mode):
    shape = (29, 19)
    image = Image.new(mode, shape, color=1)
    path = tmp_path / 'image.tif'
    image.save(path)
    with Image.open(path) as original:
        expected = np.array(original, copy=True)
    a, b = pair(bounds, same_process=False, shared=True)
    observed = []
    def allocate(size, **kw):
        observed.append(size)
        return a.allocate_output(size, shared=True, **kw)
    services = NS(bounds=bounds, assignment=None, output_buffer=allocate, check_stop=lambda: None)
    reader = NS(_services=services, _options={'include_paths': True})
    with monkeypatch.context() as patch:
        patch.setattr(np, 'array', lambda *a, **kw: (_ for _ in ()).throw(AssertionError('full NumPy output copy')))
        patch.setattr(Image.Image, 'tobytes', lambda *a, **kw: (_ for _ in ()).throw(AssertionError('full pixel bytes')))
        row = read_image_row(reader, str(path), display_path='image.tif')
    assert type(row) is BufferRowRef
    assert row['path'] == 'image.tif'
    array = row['image']
    assert array.dtype == expected.dtype and array.shape == expected.shape
    np.testing.assert_array_equal(array, expected)
    assert not array.flags.writeable and observed == [expected.nbytes]
    source = record(row)
    native = describe_buffer_block((source,), bounds=bounds)
    owner = row.block.owner
    locator = a.put(native, format='buffer_views', row_count=1, encoded_bytes=source.encoded_bytes,
        carriers=('shm', 'tcp'), deadline_ms=500)
    assert len(a._allocations) == 1
    assert a._buffers[locator['key']].adopted_output is next(iter(a._allocations.values()))
    borrowed = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
        deadline_ms=500, on_released=lambda: None)
    imported = BufferRowRef(borrowed.body, 0)['image']
    np.testing.assert_array_equal(imported, expected)
    borrowed.close(); del imported
    gc.collect(); b.drain_releases()
    del row, array, source, native, owner
    a.release(locator['key']); gc.collect(); a.drain_releases()
    assert not a._allocations and not a.retained_bytes
    a.close(); b.close()


def test_image_resize_mode_and_encoding_failure_retire_owned_output(tmp_path, bounds, monkeypatch):
    path = tmp_path/'image.png'
    Image.new('RGB', (40, 50), (11, 22, 33)).save(path)
    a = PeerBuffers(bounds=bounds, endpoint=endpoint('image-producer'))
    services = NS(bounds=bounds, assignment=None, check_stop=lambda: None,
        output_buffer=lambda size, **kw: a.allocate_output(size, shared=True, **kw))
    reader = NS(_services=services, _options={'size':(25, 20), 'mode':'L'})
    row = read_image_row(reader, str(path), display_path=str(path))
    with Image.open(path) as source:
        expected = np.array(source.resize((20, 25), resample=Image.Resampling.BILINEAR).convert('L'))
    np.testing.assert_array_equal(row['image'], expected)
    del row; gc.collect();a.drain_releases()
    assert not a._allocations
    class Encoder:
        def setimage(self, *args): pass
        def encode(self, size): raise OSError('original image decode error')
        def cleanup(self): pass
    monkeypatch.setattr(Image, '_getencoder', lambda *args: Encoder())
    with pytest.raises(OSError, match='original image decode error'):
        read_image_row(reader, str(path), display_path=str(path))
    assert not a._allocations and not a.retained_bytes
    a.close()


def test_image_budget_refuses_before_decoding_or_output_allocation(tmp_path, bounds, monkeypatch):
    path=tmp_path/'image.png'; Image.new('RGB',(40,50)).save(path)
    bounds=replace(bounds,max_row_bytes=1024,max_batch_bytes=1024)
    reader=NS(_options={},_services=NS(bounds=bounds,assignment=None,check_stop=lambda:None,
        output_buffer=lambda *a,**k: (_ for _ in ()).throw(AssertionError('allocated'))))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        read_image_row(reader,str(path),display_path=str(path))


def test_public_read_images_uses_work_port_and_original_record_lifecycle(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow import data
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.sources import image_rows
    path=tmp_path/'public.png';Image.new('RGB',(19,29),(7,11,13)).save(path)
    allocations=[]; originals=[]
    allocate=DataflowWorkerExecutor._allocate_work_output
    read=image_rows.read_image_row
    def capture(worker, work, epoch, size, **kwargs):
        result=allocate(worker,work,epoch,size,**kwargs)
        allocations.append((work.work_id,epoch,size))
        return result
    def observed(reader,*args,**kwargs):
        result=read(reader,*args,**kwargs)
        assert type(result) is BufferRowRef
        originals.append((reader._services.work.work_id,reader._services.assignment_epoch))
        return result
    monkeypatch.setattr(DataflowWorkerExecutor,'_allocate_work_output',capture)
    monkeypatch.setattr(image_rows,'read_image_row',observed)
    with RunContext.start(tmp_path/'run',limits={'timeout_s':30},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        rows=data.read_images(str(path)).take_all(max_rows=1_000_000,max_bytes=1024**3)
        assert len(rows)==1
        np.testing.assert_array_equal(rows[0]['image'], np.full((29,19,3),(7,11,13),dtype=np.uint8))
        assert run.journal.execution_commits('action-1')[-1]['status']=='acked'
    assert len(allocations)==len(originals)==1
    assert allocations[0][:2]==originals[0] and allocations[0][2]==19*29*3
