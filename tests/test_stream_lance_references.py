from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import lance
import pyarrow as pa
import pytest
from demiflow import data
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from _worker_event_fixtures import emit, events


def test_microbatch_references_allow_downstream_before_final_commit(tmp_path):
    schema=pa.schema([('id',pa.string())]);seen=str(tmp_path/'refs.jsonl')
    def verify(row):
        ref=row['source'];table=lance.dataset(**ref)
        assert row['id'] in table.to_table(columns=['id'])['id'].to_pylist()
        assert 'source' not in table.schema.names
        emit(seen,'reference',id=row['id'],version=ref['version']);return row
    first = LanceWriteSpec(str(tmp_path/'first.lance'), schema=schema, mode='create')
    second_schema = pa.schema([*schema, ('source', pa.struct([('uri', pa.string()), ('version', pa.int64())]))])
    second = LanceWriteSpec(str(tmp_path/'second.lance'), schema=second_schema, mode='create')
    with RunContext.start(tmp_path/'run'), _local_execution(workers=4, worker_mode='thread', batch_rows=1):
        stats=(data.from_items([{'id':'a'},{'id':'b'}])
            .write(first, mode='create', commit_scope='batch', output_ref='source')
            .map(verify)
            .write(second, mode='create', commit_scope='batch')
            .run())
    # The first real microbatch creates v1; no empty initialization publication.
    assert [(e['id'],e['version']) for e in events(seen)]==[('a',1),('b',2)]
    assert lance.dataset(str(tmp_path/'first.lance'),version=1).to_table()['id'].to_pylist()==['a']
    assert lance.dataset(str(tmp_path/'first.lance'),version=2).to_table()['id'].to_pylist()==['a','b']
    assert lance.dataset(str(tmp_path/'first.lance')).version==2
    references={receipt['data']['reference']['uri']:dict(receipt['data']['reference'])
                for receipt in stats.write_receipts.values()}
    assert lance.dataset(**references[str(tmp_path/'second.lance')]).count_rows()==2


def test_reference_field_collision_fails_before_row_commit(tmp_path):
    schema=pa.schema([('id',pa.string())]);uri=tmp_path/'out.lance'
    target=LanceWriteSpec(str(uri),schema=schema,mode='create')
    with pytest.raises(DataflowError,match='overwrite'), RunContext.start(tmp_path/'run'), _local_execution():
        data.from_items([{'id':'a','source':None}]).write(
            target,mode='create',commit_scope='batch',output_ref='source').run()
    # Collision is rejected before even an empty table is published.
    assert not uri.exists()
    with pytest.raises(ValueError,match='outside'):
        data.from_items([]).write(target,mode='create',output_ref='id')


def test_stream_flat_map_is_lazy_filtered_and_closes_on_failure(tmp_path):
    import asyncio
    observed=str(tmp_path/"flat-map.jsonl")
    consumed = 0
    async def identity(row):return row
    def expand(row):
        try:
            for i in range(100000):
                emit(observed,'advanced',value=i);yield {'i':i}
        finally:emit(observed,'closed')
    async def consume(row):
        nonlocal consumed
        consumed += 1
        emit(observed,'seen',value=row['i'])
        await asyncio.sleep(.01)
        if consumed==3:raise ValueError('stop expansion')
        return row
    with pytest.raises(ValueError,match='stop expansion'):
        (data.from_items([{}]).map(identity,concurrency=1,queue_depth=1)
            .flat_map(expand).filter(lambda r:r['i']%2==0)
            .map(consume,concurrency=1,queue_depth=1).run())
    actual=events(observed)
    assert [e['value'] for e in actual if e['event']=='seen']==[0,2,4]
    assert 0 < sum(e['event']=='advanced' for e in actual) < 100
    assert sum(e['event']=='closed' for e in actual)==1
