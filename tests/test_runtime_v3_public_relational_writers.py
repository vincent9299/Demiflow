"""Actual public relational and file-output seams, with original native commits."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json
import pyarrow as pa
import pyarrow.parquet as pq
import lance
import pytest
from demiflow import data
from demiflow.data.datasink import FileWriteTarget
from _publication_consumer_fixtures import write_facts
from demiflow.execution.pipeline.run_context import RunContext


def _fold(acc,row,*,scale):
    return {'k':row['k'],'v':acc['v']+row['v']*scale,'tag':acc['tag']}


@pytest.mark.parametrize('kind',['json','csv','parquet'])
def test_real_file_writer_commits_and_readable_rows(kind,tmp_path):
    rows=[{'id':2,'v':'b'},{'id':1,'v':'a'},{'id':1,'v':'a'}]
    target=tmp_path/('out.'+kind)
    with RunContext.start(tmp_path/'run') as run, _local_execution():
        result = data.from_items(rows).write(FileWriteTarget(kind, str(target)), mode='overwrite').run()
        receipt, = result.write_receipts.values()
        assert receipt['status'] == 'committed' and receipt['data']['rows'] == len(rows)
        assert write_facts(run.journal)[-1]['status'] == 'acked'
        commits=run.journal.execution_commits('action-1')
        assert commits and all(c['status']=='acked' for c in commits)
        out=getattr(data,'read_'+kind)(str(target)).take_all(max_rows=1_000_000, max_bytes=1024**3)
        expected=[{'id':str(r['id']),'v':r['v']} for r in rows] if kind=='csv' else rows
        assert sorted(out,key=lambda x:str(x['id']))==sorted(expected,key=lambda x:str(x['id']))




