from _publication_consumer_fixtures import consume_lance
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import lance
import pyarrow as pa
import pytest
from demiflow import data
from _arrow_payload_fixtures import install_arrow_probe
from _worker_event_fixtures import events


@pytest.mark.parametrize('empty',[False,True])
def test_arrow_copy_honors_projection_filter_version_and_empty_schema(tmp_path,monkeypatch,empty):
    proof = install_arrow_probe(tmp_path, monkeypatch)
    source=str(tmp_path/'source.lance');target=str(tmp_path/'target.lance')
    schema=pa.schema([('id',pa.int64()),('values',pa.list_(pa.struct([('x',pa.string())])))])
    lance.write_dataset(pa.Table.from_pylist([{'id':1,'values':None},{'id':2,'values':[]},{'id':3,'values':[{'x':None}]}],schema=schema),source)
    lance.write_dataset(pa.Table.from_pylist([{'id':4,'values':[{'x':'later'}]}],schema=schema),source,mode='append')
    with _local_execution(workers=2,partitions=2):
        receipt=consume_lance(data.read_lance(source,version=1,filter='false' if empty else 'id >= 2',batch_size=1), LanceWriteSpec(target, mode='create', schema=schema))
    assert receipt.committed_version==1
    assert lance.dataset(target).to_table().to_pylist()==([] if empty else [{'id':2,'values':[]},{'id':3,'values':[{'x':None}]}])
    projection_schema=pa.schema([('id',pa.int64()),('n',pa.int64())])
    consume_lance(data.read_lance(source,version=1,projection={'id':'id','n':'array_length(values)'},limit=2), LanceWriteSpec(str(tmp_path/'projection.lance'), mode='create', schema=projection_schema))
    assert lance.dataset(str(tmp_path/'projection.lance')).to_table().to_pylist()==[{'id':1,'n':None},{'id':2,'n':0}]
    evidence = events(proof)
    assert any(e['event'] == 'publish' and e['carried'] for e in evidence)
    assert all(e['event'] not in {'python_fallback','python_decode'} for e in evidence)
