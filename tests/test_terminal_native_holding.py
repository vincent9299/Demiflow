"""Logical row limits and actual retained public values remain separate."""
from dataclasses import replace
from sys import getsizeof
import numpy as np
import pyarrow as pa
import pytest

from demiflow.execution.outputs import terminals
from demiflow.execution.outputs.row_memory import thaw_bound, arrow_row_bound
from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.contracts.dataflow import thaw_record_value, describe_buffer_block, BufferRowRef, Record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_t import make_record, make_execution, make_bounds, open_handle


def test_batch_resident_admission_precedes_copy_and_preserves_declared_batch(monkeypatch):
    # Tiny logical scalars still retain a Python dict/key/scalar per row.
    records=[make_record(i,row={'n':i}) for i in range(10)]
    bounds=make_bounds(max_batch_bytes=8192,max_resident_bytes=2800)
    handle=open_handle(make_execution(records=records,bounds=bounds))
    copied=[];original=terminals._record_row
    def copy(record,handle,**kw):
        result=original(record,handle,**kw);copied.append(record.sequence);return result
    monkeypatch.setattr(terminals,'_record_row',copy)
    with pytest.raises(DataflowError,match='batch.*budget'):
        list(terminals.iterate_batches(handle,batch_size=10,batch_format='list',drop_last=False))
    assert len(copied)<10
    assert handle._read_admission is None


def test_inline_public_conversion_does_not_compute_tagged_or_json_body(monkeypatch):
    row={'blob':b'x'*1000,'values':[1,2,3],'image':np.arange(100,dtype=np.int32)}
    record=make_record(0,row=row)
    handle=open_handle(make_execution(records=[record],bounds=make_bounds()))
    monkeypatch.setattr(codec,'_json_shape',lambda *a,**kw: (_ for _ in ()).throw(AssertionError('encoded for public copy')))
    result=terminals._record_row(record,handle)
    assert result['blob']==row['blob'] and result['values']==[1,2,3]
    np.testing.assert_array_equal(result['image'],row['image'])
    assert result['image'].flags.writeable


def test_public_container_bounds_cover_real_thawed_values():
    bounds=make_bounds()
    for row in ({'n':1},{'items':list(range(200))},{'items':{str(i):i for i in range(1000)}},
                {'image':np.zeros((100,3))}):
        record=make_record(0,row=row)
        amount=thaw_bound(record.inline,bounds)
        actual=codec._typed_shape(thaw_record_value(record.inline),bounds.max_row_bytes,need='native')[1]
        assert amount>=actual
    batch=pa.record_batch([pa.array([{'s':'中文','values':[1,2,None]}]),pa.array([[('a',1),('b',2)]],type=pa.map_(pa.string(),pa.int64()))],names=['nested','map'])
    row=batch.to_pylist()[0]
    assert arrow_row_bound(batch,0)>=codec._typed_shape(row,bounds.max_row_bytes,need='native')[1]


def test_prefetch_suffix_keeps_shared_backing_until_last_record():
    bounds=make_bounds()
    original=tuple(make_record(i,row={'n':np.arange(4)+i}) for i in range(3))
    block=describe_buffer_block(original,bounds=bounds)
    records=tuple(replace(record,inline=BufferRowRef(block,i)) for i,record in enumerate(original))
    sizes=codec.retained_record_suffix_sizes(records,bounds)
    for start in range(len(records)):
        suffix=records[start:]
        assert sum(sizes[start:]) == codec.retained_records_bytes(suffix,bounds)-getsizeof(suffix)
