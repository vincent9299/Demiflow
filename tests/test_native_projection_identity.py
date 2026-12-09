from dataclasses import replace
from types import SimpleNamespace
import numpy as np
import pytest
from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.contracts.dataflow import BlockPartition, clone_record, describe_buffer_block, restore_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels import dataflow
from test_runtime_v3_k import rec, services


def native():
    svc=services();original=rec({'array':np.arange(8),'id':3})
    block=describe_buffer_block((original,),bounds=svc.bounds)
    row,=restore_buffer_block(block.layout,block.buffers,owner=object(),bounds=svc.bounds)
    return svc,row


@pytest.mark.parametrize(('kind','configuration'),[
    ('SelectColumnsOp',{'columns':['array','id','array']}),
    ('DropColumnsOp',{'columns':['absent']}),
    ('RenameColumnsOp',{'names':{'array':'array'}})])
def test_identity_projection_preserves_original_bytes_owner_and_no_new_record(monkeypatch,kind,configuration):
    svc,row=native();before=codec.encode_document(row,svc.bounds)
    def forbidden(*args,**kw):raise AssertionError('unchanged body measured or replaced')
    monkeypatch.setattr(dataflow,'_output_record',forbidden)
    monkeypatch.setattr(codec,'_typed_shape',forbidden)
    output,=dataflow.invoke_unary(SimpleNamespace(kind=kind,configuration=configuration),row,instance=None,services=svc)
    assert output is row
    assert codec.encode_document(output,svc.bounds)==before


@pytest.mark.parametrize('change',['columns','order','name','partition'])
def test_changed_projection_keeps_original_transform_and_partition_reset(monkeypatch,change):
    svc,row=native();kind='SelectColumnsOp';configuration={'columns':['array','id']}
    if change=='columns':configuration={'columns':['id']}
    elif change=='order':configuration={'columns':['id','array']}
    elif change=='name':kind='RenameColumnsOp';configuration={'names':{'id':'key'}}
    else:row=clone_record(row,block_partition=BlockPartition('f'*64,0,1))
    calls=[];original=dataflow._output_record
    def observed(*a,**kw):calls.append(True);return original(*a,**kw)
    monkeypatch.setattr(dataflow,'_output_record',observed)
    output,=dataflow.invoke_unary(SimpleNamespace(kind=kind,configuration=configuration),row,instance=None,services=svc)
    assert calls==[True] and output is not row and output.block_partition is None
    expected={'columns':['id'],'order':['id','array'],'name':['array','key'],'partition':['array','id']}[change]
    assert list(output.inline)==expected and output.inline.block is row.inline.block
    assert output.record_id==row.record_id and output.sequence==row.sequence


def test_unchanged_projection_rechecks_actual_row_bound():
    svc,row=native();codec.record_body_facts(row,svc.bounds,need='encoded')
    svc.bounds=replace(svc.bounds,max_row_bytes=row.encoded_bytes-1)
    with pytest.raises(DataflowError) as exc:
        tuple(dataflow.invoke_unary(SimpleNamespace(kind='SelectColumnsOp',configuration={'columns':['array','id']}),row,instance=None,services=svc))
    assert exc.value.code=='BUDGET_EXCEEDED'


def test_changed_declared_schema_does_not_take_identity_shortcut(monkeypatch):
    from test_runtime_v3_c import make
    svc, row = native()
    changed = make('ArtifactRef')
    schemas = SimpleNamespace(project=lambda *a, **kw: changed)
    calls = []
    original = dataflow._output_record
    def observed(*args, **kwargs):
        calls.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(dataflow, '_output_record', observed)
    output, = dataflow.invoke_unary(SimpleNamespace(kind='SelectColumnsOp',
        configuration={'columns': ['array', 'id']}), row,
        instance=None, services=svc, schemas=schemas)
    assert calls == [True] and output is not row
    assert output.schema_ref == changed and output.inline is row.inline
