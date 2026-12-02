import gzip
import json
import pytest
from demiflow.data.api import DataAPI
from demiflow.data.sources import DatasourceSource


def test_located_gzip_invalid_rows_and_json_container(tmp_path):
    p=tmp_path/'rows.jsonl.gz'
    with gzip.open(p,'wb') as f:f.write(b'{"id":1}\ninvalid\n\xff\n{"id":4}\n')
    data=DataAPI();ds=data.read_records(p)
    assert isinstance(ds._source,DatasourceSource)
    rows=ds.take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert [r['row'] for r in rows]==[1,2,3,4]
    assert rows[0]['value']=={'id':1} and rows[1]['error'] and rows[2]['error']
    assert rows[3]['value']=={'id':4}
    assert len(data.read_records(p,max_records=2).take_all(max_rows=1_000_000, max_bytes=1024**3))==2
    array=tmp_path/'data.json';array.write_text('{"concepts":[{"name":"a"},{"name":"b"}]}')
    assert [r['value'] for r in data.read_records(array,format='json',item_prefix='concepts.item').take_all(max_rows=1_000_000, max_bytes=1024**3)]==[{'name':'a'},{'name':'b'}]
    array.write_text('{"concepts":[{"name":"a"},')
    with pytest.raises(__import__('ijson').JSONError):data.read_records(array,format='json',item_prefix='concepts.item').take_all(max_rows=1_000_000, max_bytes=1024**3)


def test_native_union_is_lazy_repeatable_and_keeps_context(tmp_path):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    data=DataAPI();seen=tmp_path/'source-calls'
    def rows():
        with seen.open('a') as stream:stream.write('read\n')
        yield {'id':1}
    # Default union permits interleaving; preserve exact members and source
    # side effects without silently adding an ordered finite-capture contract.
    left=data.from_iter(rows);ds=left.union(data.from_items([{'id':2}]))
    assert not seen.exists() and ds._executor is left._executor
    assert sorted(ds.take_all(max_rows=1_000_000, max_bytes=1024**3),key=lambda row:row['id'])==[{'id':1},{'id':2}]
    assert sorted(ds.take_all(max_rows=1_000_000, max_bytes=1024**3),key=lambda row:row['id'])==[{'id':1},{'id':2}] and len(seen.read_text().splitlines())==2
    # D14 removed the old checkpoint API; absence cannot execute the source.
    assert not hasattr(ds, 'checkpoint')
    assert not (tmp_path/'union.jsonl').exists() and len(seen.read_text().splitlines())==2
    with pytest.raises(RuntimeError, match='after-materialized-action'):
        with RunContext.start(tmp_path/'run') as run:
            ref=run.ref
            assert sorted(ds.materialize().take_all(max_rows=1_000_000, max_bytes=1024**3),key=lambda row:row['id'])==[{'id':1},{'id':2}]
            raise RuntimeError('after-materialized-action')
    with RunContext.resume(ref):
        assert sorted(ds.materialize().take_all(max_rows=1_000_000, max_bytes=1024**3),key=lambda row:row['id'])==[{'id':1},{'id':2}]
    assert len(seen.read_text().splitlines())==3


def test_scan_report_records_limit_errors_and_missing(tmp_path):
    p=tmp_path/'rows.jsonl';p.write_text('{"a":1}\nbad\n{"a":3}\n')
    report=tmp_path/'report.json'
    rows=DataAPI().read_records(p,max_records=2,report_path=report).take_all(max_rows=1_000_000, max_bytes=1024**3)
    scope=json.loads(report.read_text())
    assert len(rows)==2 and scope['rows']==2 and scope['invalid_rows']==1
    assert scope['status']=='budget_limited' and not scope['complete']
    missing=tmp_path/'missing.json'
    assert DataAPI().read_records(tmp_path/'absent',missing='empty',report_path=missing).take_all(max_rows=1_000_000, max_bytes=1024**3)==[]
    assert json.loads(missing.read_text())['status']=='missing'


def test_reader_detects_changed_file_and_preserves_failed_scope(tmp_path):
    from demiflow.data.records import iter_file_records
    p=tmp_path/'rows.jsonl';p.write_text('{"a":1}\n{"a":2}\n')
    report=tmp_path/'report.json';reader=iter_file_records(p,report_path=report)
    next(reader)
    p.write_text('{"a":1}\n{"a":20}\n')
    with pytest.raises(ValueError,match='changed'):list(reader)
    assert json.loads(report.read_text())['status']=='read_error'


def test_interrupted_scan_can_resume_without_losing_report(tmp_path):
    from demiflow.data.records import iter_file_records
    p=tmp_path/'rows.jsonl';p.write_text('{"a":1}\n{"a":2}\n')
    report=tmp_path/'report.json';reader=iter_file_records(p,report_path=report)
    next(reader);reader.close()
    assert json.loads(report.read_text())['status']=='interrupted'
    assert len(list(iter_file_records(p,report_path=report)))==2
    assert json.loads(report.read_text())['complete']
    prior=list(tmp_path.glob('report.json.attempt-*.json'))
    assert len(prior)==1 and json.loads(prior[0].read_text())['status']=='interrupted'
