"""Public API behavior census; real Dataset, provider and original run journal.

Every entry is classified. A missing positive, missing error-boundary example,
or environmental prerequisite is an explicit gap, never a counted pass.
"""
from __future__ import annotations
from demiflow.collect import FetchPolicy, LocalSource
from _local_fetch_fixture import fetched_body, PROJECTION_SOURCE
from demiflow.operator_llm.packing import PackPromptInputs
from demiflow.collect.documents import DecodeDocument
from demiflow.collect.image_resize import EncodeImage
from demiflow.collect.wiki_syntax import ParseWikitext
from demiflow.collect.reading import ReadDocuments

from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass
import asyncio
import hashlib
from functools import partial
import json
import math
from pathlib import Path
import re
import sqlite3
import traceback

from runtime_v3_api_catalog import api_catalog

WORKTREE = Path(__file__).resolve().parents[1]
ROWS = [{'id': 2, 'k': 'b', 'v': 5}, {'id': 1, 'k': 'a', 'v': 3}, {'id': 1, 'k': 'a', 'v': 3}]


def _same(expected, actual, *, ordered=True):
    from runtime_v3_support import _assert_deep_equal, _assert_multiset_equal
    (_assert_deep_equal if ordered else _assert_multiset_equal)(expected, actual, path='api-output')
    return {'rows': len(actual)} if isinstance(actual, list) else {'value': actual}


def _ds():
    from demiflow import data
    return data.from_items(ROWS)


def _inc(row):
    return {**row, 'v': row['v'] + 1}


def _filter(row):
    return row['k'] == 'a'


def _flat(row):
    return [row, row]


async def _ainc(row):
    return _inc(row)


async def _abatch(rows):
    return [_inc(row) for row in rows]


def _column(batch):
    return batch['v'] * 2


def _arrow_batch(batch):
    import pyarrow.compute as pc
    return batch.set_column(batch.schema.get_field_index('v'), 'v', pc.add(batch['v'], 1))


def _reduce(acc, row, *, factor=1):
    return {'k': row['k'], 'v': (acc or {}).get('v', 0) + factor * row['v']}


def _iterate():
    yield from ROWS


def _sql_connect(path):
    return sqlite3.connect(path)


# This is an actual user Datasource, not an executor/DTO substitute.
from demiflow.data.datasource import Datasource, ReadTask, BlockMetadata
class OwnedSource(Datasource):
    def snapshot_identity(self):
        return {'schema': 'api-owned-fixture.v1', 'rows': ROWS}
    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        return [ReadTask(_owned_blocks, BlockMetadata(num_rows=3))]


def _owned_blocks():
    import pyarrow as pa
    yield pa.Table.from_pylist(ROWS)


@dataclass(frozen=True)
class Case:
    name: str
    apis: tuple[str, ...]
    group: str
    run: object
    error: tuple = ()
    match: str | None = None
    requires_execution: bool = True
    kind: str = 'positive'
    variants: tuple[str, ...] = ()
    self_managed: bool = False


def _fixtures(root):
    import pyarrow as pa
    import pyarrow.parquet as pq
    import lance
    from PIL import Image
    root.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(ROWS)
    (root/'rows.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in ROWS))
    (root/'rows.csv').write_text('id,k,v\n2,b,5\n1,a,3\n1,a,3\n')
    (root/'lines.txt').write_text('first\n\nlast\n')
    (root/'binary.bin').write_bytes(b'\x00binary\xff')
    (root/'records.jsonl').write_text('{"id":1}\ninvalid\n{"id":2}\n')
    pq.write_table(table, root/'rows.parquet')
    lance.write_dataset(table, str(root/'rows.lance'), mode='create')
    vectors = pa.table({'id': [1, 2], 'vector': pa.array([[1., 0.], [0., 1.]], type=pa.list_(pa.float32(), 2))})
    lance.write_dataset(vectors, str(root/'vectors.lance'), mode='create')
    Image.new('RGB', (2, 1), (10, 20, 30)).save(root/'image.png')
    with closing(sqlite3.connect(root/'input.sqlite')) as db, db:
        db.execute('CREATE TABLE rows(id INTEGER,k TEXT,v INTEGER)')
        db.executemany('INSERT INTO rows VALUES (:id,:k,:v)', ROWS)
    return root


def _cases(source):
    from demiflow import data
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    import pyarrow as pa
    import numpy as np
    import pandas as pd
    cases = []
    def pos(name, apis, group, run, *variants, execution=True):
        cases.append(Case(name, tuple(apis.split(',')), group, run, requires_execution=execution, variants=variants))
    def neg(name, api, group, run, error=(ValueError, TypeError), match=None, execution=False):
        cases.append(Case(name, (api,), group, run, error, match, execution, 'negative'))
    def take(ds):
        return _same(ROWS, ds.take_all(max_rows=1_000_000, max_bytes=1024**3))
    pos('literal-items', 'from_items,Dataset.take_all', 'sources', lambda r: take(data.from_items(ROWS)), 'list dicts; order and duplicate multiplicity')
    pos('literal-python-types', 'from_items,Dataset.map,Dataset.take_all', 'sources', _literal_types, 'tuple/list/bytes/-0.0 preserved through actual worker')
    pos('iterator-factory', 'from_iter,Dataset.iter_rows', 'sources', lambda r: _same(ROWS, list(data.from_iter(_iterate).iter_rows())), 'zero-arg reusable factory')
    pos('range', 'range,Dataset.count', 'sources', lambda r: _same([{'count': 4}], data.range(4).count().take(1)), 'lazy row count')
    pos('arrow', 'from_arrow', 'sources', lambda r: take(data.from_arrow(pa.Table.from_pylist(ROWS))), 'Arrow table')
    pos('pandas', 'from_pandas', 'sources', lambda r: take(data.from_pandas(pd.DataFrame(ROWS))), 'DataFrame')
    pos('numpy', 'from_numpy', 'sources', lambda r: _numpy_read(), 'int64 ndarray')
    for name, arg in [('from_items', iter(ROWS)), ('from_iter', ROWS), ('from_arrow', None), ('from_numpy', 1), ('from_pandas', 1)]:
        neg('bad-'+name, name, 'sources', lambda r,n=name,a=arg: getattr(data,n)(a), (TypeError,DataflowError), 'requires')
    neg('negative-range', 'range', 'sources', lambda r: data.range(-1), match='non-negative')
    for name, suffix in [('read_json','jsonl'), ('read_csv','csv'), ('read_parquet','parquet')]:
        pos(name, name, 'readers', lambda r,n=name,s=suffix: _same([{k:str(v) for k,v in row.items()} for row in ROWS] if n=='read_csv' else ROWS,getattr(data,n)(str(source/('rows.'+s))).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'local file')
        neg('empty-'+name, name, 'readers', lambda r,n=name:getattr(data,n)([]), match='at least one path')
    pos('read-lance-version', 'read_lance', 'readers', lambda r: take(data.read_lance(str(source/'rows.lance'),version=1,batch_size=1)), 'pinned version; bounded batches')
    neg('lance-bad-version','read_lance','readers',lambda r:data.read_lance(str(source/'rows.lance'),version=0), match='version')
    pos('sql-sqlite','read_sql','readers', lambda r: take(data.read_sql('SELECT id,k,v FROM rows ORDER BY rowid', partial(_sql_connect,str(source/'input.sqlite')))), 'read-only SELECT over owned SQLite input')
    neg('sql-invalid-query','read_sql','readers',lambda r:data.read_sql('SELECT invalid_column FROM rows',partial(_sql_connect,str(source/'input.sqlite'))).take_all(max_rows=1_000_000, max_bytes=1024**3),(Exception,), 'invalid_column', execution=True)
    pos('datasource','read_datasource','readers',lambda r:take(data.read_datasource(OwnedSource())), 'real user Datasource/ReadTask')
    neg('datasource-unsupported-option','read_datasource','readers',lambda r:data.read_datasource(OwnedSource(),magic=1),match='unsupported')
    pos('text-empty-lines','read_text','readers',lambda r:_same([{'text':'first'},{'text':''},{'text':'last'}],data.read_text(str(source/'lines.txt'),drop_empty_lines=False).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'drop_empty_lines=False')
    pos('binary','read_binary_files','readers',lambda r:_same([{'bytes':b'\x00binary\xff'}],data.read_binary_files(str(source/'binary.bin')).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'binary bytes')
    pos('image','read_images','readers',lambda r:_image_read(source), 'RGB 2x1; ndarray pixel values')
    pos('records-provenance','read_records','readers',lambda r:_record_read(source), 'bad JSON retained with line provenance')
    for name in ('read_text','read_binary_files','read_images'):
        neg('empty-'+name,name,'readers',lambda r,n=name:getattr(data,n)([]),match='at least one path')
    neg('empty-read-records','read_records','readers',lambda r:data.read_records([]),match='requires paths')
    pos('map-bindings','Dataset.map','transforms',lambda r:_same([{'id':x['id'],'k':x['k'],'v':x['v'],'out':x['v']*2} for x in ROWS],_ds().map(lambda value,factor:value*factor,inputs={'value':'v'},output='out',fn_kwargs={'factor':2}).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'inputs/output/fn_kwargs')
    pos('flat-map','Dataset.flat_map','transforms',lambda r:_same([x for row in ROWS for x in (row,row)],_ds().flat_map(_flat).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'duplicate expansion')
    pos('map-async','Dataset.map','transforms',lambda r:_same([_inc(x) for x in ROWS],_ds().map(_ainc,concurrency=1).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'async callable')
    pos('batch-map','Dataset.map_batches','transforms',lambda r:_same([_inc(x) for x in ROWS],_ds().map_batches(_abatch,batch_size=2,concurrency=1, batch_format='rows').take_all(max_rows=1_000_000, max_bytes=1024**3)), 'bounded async batches and final partial batch')
    pos('map-batches-arrow','Dataset.map_batches','transforms',lambda r:_same([_inc(x) for x in ROWS],_ds().map_batches(_arrow_batch,batch_size=2,batch_format='pyarrow').take_all(max_rows=1_000_000, max_bytes=1024**3)), 'Arrow format; final partial batch')
    pos('projection-filter','Dataset.filter,Dataset.select_columns,Dataset.drop_columns,Dataset.rename_columns,Dataset.limit','transforms',lambda r:_same([{'value':3}],_ds().filter(_filter).select_columns(['id','v']).drop_columns('id').rename_columns({'v':'value'}).limit(1).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'predicate, projection, rename mapping, early limit')
    pos('add-column','Dataset.map_batches','transforms',lambda r:_same([{**x,'twice':x['v']*2} for x in ROWS],_ds().map_batches(lambda batch: batch.assign(twice=_column(batch)),batch_format='pandas',batch_size=2).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'pandas batch column')
    pos('random-sample-full','Dataset.random_sample','transforms',lambda r:take(_ds().random_sample(1.,seed=5)), 'fraction 1 preserves all duplicates')
    for name in ('map','flat_map','filter'):
        neg('not-callable-'+name,'Dataset.'+name,'transforms',lambda r,n=name:getattr(_ds(),n)(None),match='callable')
    neg('async-bad-concurrency','Dataset.map','transforms',lambda r:_ds().map(_ainc,concurrency=0),error=(DataflowError,),match='INVALID_CONTRACT: Execution control: integer outside its finite range')
    neg('batch-map-zero','Dataset.map_batches','transforms',lambda r:_ds().map_batches(_abatch,batch_size=0, batch_format='rows'),match='batch_size')
    neg('map-batches-format','Dataset.map_batches','transforms',lambda r:_ds().map_batches(_arrow_batch,batch_format='invalid'),match='batch_format')
    for name, arg in [('select_columns',[]),('drop_columns',['id','id']),('rename_columns',{'id':'v','k':'v'}),('limit',-1)]:
        neg('invalid-'+name,'Dataset.'+name,'transforms',lambda r,n=name,a=arg:getattr(_ds(),n)(a))
    neg('add-empty-column','Dataset.add_column','transforms',lambda r:_ds().add_column('',_column),error=AttributeError,match='add_column')
    neg('sample-invalid-fraction','Dataset.random_sample','transforms',lambda r:_ds().random_sample(2),match='fraction')
    pos('sort-multiple','Dataset.sort','relations',lambda r:_same(sorted(ROWS,key=lambda x:(x['k'],-x['v'])),_ds().sort(['k','v'],descending=[False,True]).take_all(max_rows=1_000_000, max_bytes=1024**3)), 'multiple keys and per-key descending')
    pos('union','Dataset.union','relations',lambda r:_same(ROWS+ROWS,_ds().union(_ds()).take_all(max_rows=1_000_000, max_bytes=1024**3),ordered=False), 'bag union preserves duplicates')
    pos('join-duplicate','Dataset.join','relations',lambda r:_join_case(), 'duplicate keys multiply; suffix; no order guarantee')
    pos('reduce-ordered','Dataset.reduce_by_key','relations',lambda r:_same([{'k':'a','v':12},{'k':'b','v':10}],_ds().reduce_by_key('k',_reduce,fn_kwargs={'factor':2}).sort('k').take_all(max_rows=1_000_000, max_bytes=1024**3)), 'fn_kwargs and initial None; non-associative row fold')
    pos('group-complete','Dataset.group_batches','relations',lambda r:_groups(), 'group_index/group_last; bounded max_rows')
    pos('exclude-pinned','Dataset.exclude_keys','relations',lambda r:_same([ROWS[0]],data.read_lance(str(source/'rows.lance'),version=1).exclude_keys(data.from_items([{'k':'a'}]),on='k').take_all(max_rows=1_000_000, max_bytes=1024**3)), 'untransformed fixed Lance source; anti keys')
    pos('repartition','Dataset.repartition','relations',lambda r:_same(ROWS,_ds().repartition(num_blocks=2,shuffle=True,keys=['k']).take_all(max_rows=1_000_000, max_bytes=1024**3),ordered=False), 'key shuffle; bag semantics')
    pos('shuffle','Dataset.random_shuffle','relations',lambda r:_same(ROWS,_ds().random_shuffle(seed=11,num_blocks=2).take_all(max_rows=1_000_000, max_bytes=1024**3),ordered=False), 'seed and output partitions')
    pos('block-randomize','Dataset.randomize_block_order','relations',lambda r:_same(ROWS,_ds().randomize_block_order(seed=11).take_all(max_rows=1_000_000, max_bytes=1024**3),ordered=False), 'block order does not lose rows')
    neg('sort-direction-arity','Dataset.sort','relations',lambda r:_ds().sort(['id','v'],descending=[True]),match='one bool per key')
    neg('union-not-dataset','Dataset.union','relations',lambda r:_ds().union(1))
    neg('join-invalid-how','Dataset.join','relations',lambda r:_ds().join(_ds(),on='id',how='invalid'))
    neg('reduce-not-callable','Dataset.reduce_by_key','relations',lambda r:_ds().reduce_by_key('k',None))
    neg('group-zero-rows','Dataset.group_batches','relations',lambda r:_ds().group_batches('k',max_rows=0))
    neg('exclude-wrong-source','Dataset.exclude_keys','relations',lambda r:_ds().exclude_keys(_ds(),on='k'),match='untransformed read_lance')
    neg('repartition-two-controls','Dataset.repartition','relations',lambda r:_ds().repartition(num_blocks=2,target_num_rows_per_block=1),match='exactly one')
    neg('shuffle-invalid-seed','Dataset.random_shuffle','relations',lambda r:_ds().random_shuffle(seed=True),match='seed')
    neg('block-order-invalid-seed','Dataset.randomize_block_order','relations',lambda r:_ds().randomize_block_order(seed=True),match='seed')
    pos('take-bound','Dataset.take','terminals',lambda r:_same(ROWS[:2],_ds().take(2)), 'bounded take')
    pos('take-formatted-arrow','Dataset.take','terminals',lambda r:_same(ROWS[:2],_ds().take(2,format='pyarrow').to_pylist()), 'Arrow batch result')
    pos('iter-batches','Dataset.iter_batches','terminals',lambda r:_iter_batches(), 'batch_size 2; drop_last true/false')
    pos('count-duplicates','Dataset.count','terminals',lambda r:_same([{'count':3}],_ds().count().take(1)), 'count retains duplicate multiplicity')
    pos('bounded-collection','Dataset.take_all','terminals',lambda r:_same(ROWS,_ds().take_all(max_rows=3,max_bytes=65536)), 'explicit row and resident byte budgets')
    pos('schema-known-and-unknown','Dataset.schema','terminals',lambda r:_schema(), 'known schema fields/types; unknown stays None; zero execution', execution=False)
    pos('materialized-lifecycle','Dataset.materialize,MaterializedDataset.release','terminals',lambda r:_materialized(), 'current-run durable materialization; pin release and use-after-release rejection')
    pos('diagnostics','RunContext.report','terminals',lambda r:_diagnostics(), 'real completed action diagnostic observation')
    from demiflow.data.aggregate import Sum, Count
    pos('aggregate','Dataset.aggregate','terminals',lambda r:_same([{'sum(v)':11,'count()':3}],_ds().aggregate(Sum('v'),Count()).take(1)), 'multiple named aggregates')
    for name,want in [('sum',11),('min',3),('max',5),('mean',11/3),('std',math.sqrt(4/3))]:
        pos('aggregate-'+name,'Dataset.'+name,'terminals',lambda r,n=name,w=want:_numeric(w,getattr(_ds(),n)('v').take(1)[0][n+'(v)']), 'lazy column aggregate returns one row')
        neg('bad-column-'+name,'Dataset.'+name,'terminals',lambda r,n=name:getattr(_ds(),n)('missing').take(1),(Exception,),'missing', execution=True)
    neg('negative-take','Dataset.take','terminals',lambda r:_ds().take(-1),match='non-negative')
    neg('take-all-overflow','Dataset.take_all','terminals',lambda r:_ds().take_all(max_rows=2, max_bytes=1024**3),match='limit',execution=True)
    neg('take-bad-format','Dataset.take','terminals',lambda r:_ds().take(format='invalid'),match='format')
    neg('iter-bad-batch','Dataset.iter_batches','terminals',lambda r:list(_ds().iter_batches(batch_size=0)),match='batch_size')
    neg('schema-cannot-request-scan','Dataset.schema','terminals',lambda r:_ds().schema(fetch_if_missing=True),match='fetch_if_missing')
    neg('take-all-byte-overflow','Dataset.take_all','terminals',lambda r:_ds().take_all(max_rows=3, max_bytes=128),(Exception,), 'bounded terminal window',execution=True)
    neg('aggregate-empty','Dataset.aggregate','terminals',lambda r:_ds().aggregate(),match='at least one')
    for entry in api_catalog():
        if entry['disposition'] == 'retired_preserved_rejection':
            symbol = entry['symbol']
            neg('retired-'+symbol, symbol, 'retired',
                lambda r, name=symbol: _retired_attribute(name), (AttributeError,),
                match=symbol.split('.')[-1])
    for name in ('json','csv','parquet','lance'):
        pos('write-'+name,'Dataset.write,Dataset.run','writers',
            lambda r,n=name:_write_read(n,r), 'lazy target; original ACK receipt and versioned readback')
    neg('write-invalid-target','Dataset.write','writers',
        lambda r:_ds().write(object(), mode='write'), (DataflowError,RecoveryContractError), 'target|Datasink|identity')
    neg('run-negative-log','Dataset.run','terminals',lambda r:_ds().run(log_every=-1),match='log_every')
    pos('run-without-collection','Dataset.run','terminals',lambda r:_run(), 'original completion and confirmed rows; no collected result')
    cases.extend(_extra_cases(source))
    cases.extend(_integration_cases(source))
    cases.extend(_management_cases())
    return cases


def _literal_types(root):
    from demiflow import data
    rows=[{'value': {'tuple':(b'x',-0.0),'list':[b'y',0.0]}}]
    return _same(rows,data.from_items(rows).map(lambda x:x).take_all(max_rows=1_000_000, max_bytes=1024**3))


def _numpy_read():
    from demiflow import data
    import numpy as np
    output=data.from_numpy(np.array([2,1,1],dtype=np.int64)).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(output)==3 and all(isinstance(row['data'],np.int64) for row in output)
    assert [int(row['data']) for row in output]==[2,1,1]
    return {'dtype':'int64','rows':3}


def _image_read(source):
    from demiflow import data
    import numpy as np
    row=data.read_images(str(source/'image.png'),size=(1,1),mode='L').take_all(max_rows=1_000_000, max_bytes=1024**3)[0]
    assert isinstance(row['image'],np.ndarray) and row['image'].dtype==np.uint8
    assert row['image'].shape==(1,1) and row['image'].tolist()==[[18]]
    assert 'path' not in row
    return {'shape':list(row['image'].shape),'dtype':str(row['image'].dtype)}


def _record_read(source):
    from demiflow import data
    rows=data.read_records(str(source/'records.jsonl')).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(rows)==3 and rows[0]['value']=={'id':1} and rows[2]['value']=={'id':2}
    assert rows[1]['error'] and rows[1]['value'] is None
    return {'records':3,'bad_record_preserved':rows[1]}


def _join_case():
    from demiflow import data
    right=data.from_items([{'id':1,'tag':'x'},{'id':1,'tag':'y'}])
    expected=[{**row,'tag':tag} for row in ROWS if row['id']==1 for tag in ('x','y')]
    return _same(expected,_ds().join(right,on='id').take_all(max_rows=1_000_000, max_bytes=1024**3),ordered=False)


def _groups():
    rows=_ds().group_batches('k',max_rows=1).take_all(max_rows=1_000_000, max_bytes=1024**3)
    _same(ROWS,[item for group in rows for item in group['items']],ordered=False)
    assert len(rows)==3
    for key in ('a','b'):
        group=sorted((x for x in rows if x['k']==key),key=lambda x:x['group_index'])
        assert [x['group_index'] for x in group]==list(range(len(group)))
        assert [x['group_last'] for x in group]==[False]*(len(group)-1)+[True]
    return {'groups':rows}


def _iter_batches():
    batches=list(_ds().iter_batches(batch_size=2,batch_format='pyarrow'))
    assert [b.num_rows for b in batches]==[2,1]
    _same(ROWS,[row for batch in batches for row in batch.to_pylist()])
    dropped=list(_ds().iter_batches(batch_size=2,batch_format='pyarrow',drop_last=True))
    return _same(ROWS[:2],[row for batch in dropped for row in batch.to_pylist()])


def _schema():
    from demiflow import data
    import pyarrow as pa
    known = data.from_arrow(pa.Table.from_pylist(ROWS)).schema()
    assert known.equals(pa.schema([('id', pa.int64()), ('k', pa.string()), ('v', pa.int64())]))
    assert _ds().map(_inc).schema() is None
    return {'schema': str(known), 'unknown': None}


def _materialized():
    materialized=_ds().map(_inc).materialize()
    _same([_inc(x) for x in ROWS],materialized.take_all(max_rows=1_000_000, max_bytes=1024**3))
    materialized.release(); materialized.release()
    try: materialized.take_all(max_rows=1_000_000, max_bytes=1024**3)
    except Exception as exc:
        assert 'released' in str(exc)
        return {'rows':len(ROWS),'after_release':{'type':type(exc).__name__,'message':str(exc)}}
    raise AssertionError('Released materialized handle remained readable')


def _diagnostics():
    from demiflow.execution.pipeline.run_context import current_run
    ds = _ds().map(_inc)
    _same([_inc(x) for x in ROWS], ds.take_all(max_rows=1_000_000, max_bytes=1024**3))
    report = current_run().report(detail='summary')
    assert report['native_facts']['actions']
    return {'actions': report['native_facts']['actions']}


def _run():
    from demiflow.execution.contracts.dataflow import RunResult
    result = _ds().run()
    assert isinstance(result, RunResult)
    assert result.completion == 'source_exhausted' and result.committed_output_rows == len(ROWS)
    assert not result.write_receipts
    return {'completion': result.completion, 'committed_output_rows': result.committed_output_rows}


def _numeric(expected,actual):
    assert math.isclose(expected,actual,rel_tol=1e-12), (expected,actual)
    return {'value':actual}


def _retired_attribute(symbol):
    from demiflow import data, lance
    from demiflow.data.api import DataAPI
    from demiflow.data.dataset import Dataset, MaterializedDataset
    from demiflow.data.training import FitRef, ModelSelection
    owners = dict(Dataset=Dataset, MaterializedDataset=MaterializedDataset,
                  DataAPI=DataAPI, FitRef=FitRef, ModelSelection=ModelSelection, lance=lance)
    owner, _, name = symbol.rpartition('.')
    return getattr(owners[owner] if owner else data, name)


def _write_read(kind,root):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import current_run
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.lance.model import LanceWriteSpec
    target = root / ('output.'+kind)
    declared = (LanceWriteSpec(str(target), mode='create') if kind=='lance'
                else data.FileWriteTarget(kind, str(target)))
    result = _ds().write(declared, mode='create').run()
    receipt, = result.write_receipts.values()
    fact = current_run().journal.execution_commit(receipt['commit_id'])
    assert fact['status']=='acked' and thaw_json(receipt)==fact['receipts'][receipt['sink_id']]
    if kind=='lance':
        assert receipt['data']['status']=='committed' and receipt['data']['written_rows']==3
        assert receipt['data']['committed_version']==1
    rows = getattr(data,'read_'+kind)(str(target), **({'version':1} if kind=='lance' else {}))
    return _same([{k:str(v) for k,v in row.items()} for row in ROWS] if kind=='csv' else ROWS,
                 rows.take_all(max_rows=1_000_000, max_bytes=1024**3), ordered=False)


NA_NEGATIVE={
    'Dataset.count':'No parameters; positive covers duplicate and count semantics.',
    'Dataset.iter_rows':'No parameters; iterator is fully consumed and values/types/order checked.',
    'Dataset.materialize':'No parameters; positive checks release and use-after-release.',
    'MaterializedDataset.release':'No parameters; idempotent close and use-after-release tested.',
    'RunContext.report':'Separate readonly report gates validate detail/attempt bounds; this matrix observes real completed actions.',
}


def _run_case(fx,case,index,source):
    from demiflow.execution.pipeline.run_context import RunContext
    from runtime_v3_support import _ExecuteActionRecorder, _RayDataBlocker
    root=fx.root/'api-runs'/('%03d-'%index+case.name)
    root.mkdir(parents=True)
    recorder=_ExecuteActionRecorder()
    outcome={'name':case.name,'apis':case.apis,'kind':case.kind,'variants':case.variants,'run_directory':str(root/'run')}
    observed=None
    limits={'timeout_s':120,'max_input_rows':1000,'max_output_rows':4000,'checkpoint_rows':64}
    if case.name in {'document-publication','document-fixed-publication'}:
        # Same 256 MiB run budget; the actual finite content is explicitly
        # declared rather than charging the unrelated global 16 MiB row bound.
        limits.update(max_row_bytes=8192,max_batch_bytes=65536)
    if case.name == 'object-image':
        # The image actor reserves 256 MiB plus bounded input/output workspace.
        limits['memory_bytes']=1024**3
    try:
        with recorder, _RayDataBlocker() as blocker, (nullcontext(None) if case.self_managed else RunContext.start(root/'run',limits=limits)) as run:
            observed=run
            value=case.run(root)
            if case.error: raise AssertionError('Invalid API input was silently accepted')
            outcome['result']=value
        outcome['status']='passed'
    except Exception as exc:
        accepted=bool(case.error and isinstance(exc,case.error) and (case.match is None or re.search(case.match,str(exc),re.I)))
        outcome.update(status='passed' if accepted else 'failed',error={'type':type(exc).__name__,'message':str(exc)[:6000]})
        if not accepted: outcome['traceback']=traceback.format_exc(limit=12)
    outcome['execute_action_calls']=recorder.calls
    outcome['ray_data_import_attempts']=list(blocker.attempts)
    if case.requires_execution and case.kind == 'positive' and not recorder.calls:
        outcome['status']='failed'; outcome['missing_execution']=True
    if blocker.attempts: outcome['status']='failed'
    if observed is not None:
        # The RunContext has closed its scoped connection pool. Inspect through
        # a new unpooled read-only view rather than resurrecting that pool.
        from demiflow.execution.journal.run_journal import RunJournal
        with RunJournal(observed.directory)._connection() as db:
            outcome['native_actions']=[{'action_id':a,'complete':result is not None} for a,result in db.execute('SELECT action_id,result FROM runtime_actions ORDER BY action_id')]
            outcome['native_commits']=[{'commit_id':cid,'status':s} for cid,s in db.execute('SELECT commit_id,status FROM runtime_commits ORDER BY sequence')]
        if outcome['status']=='passed' and case.kind=='positive' and case.requires_execution:
            if not outcome['native_commits'] or any(c['status']!='acked' for c in outcome['native_commits']):
                outcome['status']='failed'; outcome['unconfirmed_native_commit']=True
    if case.self_managed and case.requires_execution and outcome['status']=='passed':
        from demiflow.execution.journal.run_journal import RunJournal
        scopes=outcome['result'].get('native_scopes', [])
        outcome['native_commits']=[]
        for scope in scopes:
            with RunJournal(scope)._connection() as db:
                outcome['native_commits'].extend({'scope':scope,'commit_id':cid,'status':status} for cid,status in db.execute('SELECT commit_id,status FROM runtime_commits'))
        if not outcome['native_commits'] or any(c['status']!='acked' for c in outcome['native_commits']):
            outcome['status']='failed';outcome['unconfirmed_native_commit']=True
    return outcome


def api_matrix(fx,fault=None,*,case_observer=None):
    """Run all planned groups or an explicit group; return coverage without a false green."""
    from runtime_v3_recovery_scenarios import _provider
    plan=api_catalog()
    source=_fixtures(fx.root/'api-sources')
    cases=_cases(source)
    known={a['symbol'] for a in plan}
    assert all(set(c.apis)<=known for c in cases)
    groups={c.group for c in cases}
    if fault is not None and fault not in groups: raise ValueError('Unknown API group: '+fault)
    selected=[c for c in cases if fault is None or c.group==fault]
    outcomes=[]
    with _provider(fx.provider):
        for index,case in enumerate(selected):
            outcome = _run_case(fx,case,index,source)
            outcomes.append(outcome)
            if case_observer is not None:
                case_observer(outcome)
    mapping={}
    for api in plan:
        symbol=api['symbol']; reached=[c for c in outcomes if symbol in c['apis']]
        positive=[c for c in reached if c['kind']=='positive']; negative=[c for c in reached if c['kind']=='negative']
        failed=[c['name'] for c in reached if c['status']=='failed']
        disposition = api['disposition']
        retired=disposition=='retired_preserved_rejection'
        missing=[]
        if not positive and not retired: missing.append('No positive execution in this selected matrix; not claimed.')
        if not negative and symbol not in NA_NEGATIVE: missing.append('No invalid-input execution in this selected matrix; not claimed.')
        status='failed' if failed else 'not_run' if missing else 'tested'
        mapping[symbol]={'status':status,'signature':api['signature'],'disposition':disposition,'replacement':api['replacement'],
                         'positive':[c['name'] for c in positive],'negative':[c['name'] for c in negative],
                         'negative_not_applicable':NA_NEGATIVE.get(symbol),'not_run':missing,'failed':failed}
    report={'api_count':len(plan),'api':mapping,'cases':outcomes,
            'executed':sorted({a for c in outcomes for a in c['apis']}),
            'tested':{a:v for a,v in mapping.items() if v['status']=='tested'},
            'not_run':{a:v for a,v in mapping.items() if v['status']=='not_run'},
            'failed':{a:v for a,v in mapping.items() if v['status']=='failed'},
            'retired_rejected':[a for a,v in mapping.items() if v['status']=='tested' and v['disposition']=='retired_preserved_rejection'],
            'child_execute_action_calls':[x for c in outcomes for x in c['execute_action_calls']],
            'child_ray_data_import_attempts':[x for c in outcomes for x in c['ray_data_import_attempts']],
            'self_managed_run_context':True,'provider':fx.provider,'group':fault}
    report['complete']=not report['not_run'] and not report['failed']
    fx.evidence_dir.mkdir(parents=True,exist_ok=True)
    (fx.evidence_dir/'api-matrix.json').write_text(json.dumps(report,ensure_ascii=False,indent=2,default=str))
    return report



def _extra_cases(source):
    from demiflow import data
    from demiflow.operator_llm.parser import parse_prompt_pack
    from test_runtime_v3_native_execution import PACK
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    import pyarrow as pa
    result=[]
    def pos(name,apis,fn,group='native'):
        result.append(Case(name,tuple(apis.split(',')),group,fn))
    def neg(name,api,fn,match,group='native'):
        result.append(Case(name,(api,),group,fn,(ValueError,TypeError,KeyError,DataflowError),match,False,'negative'))
    for sync in (True,False):
        pos('cache-'+str(sync),'Dataset.map',lambda r,v=sync:_cache(r,v))
    neg('cache-invalid-capacity','Dataset.map',lambda r:_ds().map(_inc, cache={'cache_dir': r/'cache', 'version': 'v1', 'max_entries': 0}),'max_entries')
    pos('kv-lookup','Dataset.map_lookup',_kv_lookup)
    neg('lookup-invalid-concurrency','Dataset.map_lookup',lambda r:_ds().map_lookup({'uri':'/absent','version':1},on='id',concurrency=0),'INVALID_CONTRACT: Execution control: integer outside its finite range')
    pos('durable-admission','Dataset.admit_rows',lambda r:_admission(r,False))
    pos('durable-deduplication','Dataset.deduplicate',lambda r:_admission(r,True))
    neg('admission-empty-key','Dataset.admit_rows',lambda r:_ds().admit_rows(path=r/'db',key=''),'fields must be nonempty')
    neg('dedup-empty-keys','Dataset.deduplicate',lambda r:_ds().deduplicate([],path=r/'db',key='id'),'deduplicate')
    pos('pinned-lookup','Dataset.map_lookup',lambda r:_lance_lookup(source))
    neg('lookup-zero-matches','Dataset.map_lookup',lambda r:_ds().map_lookup({'uri':str(source/'rows.lance'),'version':1},on='id',max_matches=0),'Invalid lookup bounds')
    pos('ordered-union','Dataset.union',lambda r:_same([{'id':0}]+ROWS,(data.from_items([{'id':0}])).union(_ds(), ordered=True).take_all(max_rows=1_000_000, max_bytes=1024**3)))
    neg('union-invalid-order','Dataset.union',lambda r:_ds().union(_ds(),ordered=1),'bool')
    pos('native-batch-write','Dataset.write,Dataset.run',_save_stream)
    neg('write-invalid-scope','Dataset.write',lambda r:_ds().write(data.FileWriteTarget('json',str(r/'out.jsonl')),mode='create',commit_scope='invalid'),'commit_scope|scope')

    from demiflow.lance import LanceVectorSource
    pos('vector-native-source','Dataset.map_search_vectors',lambda r:_vectors(source,False))
    pos('vector-per-row','Dataset.map_search_vectors',lambda r:_vectors(source,True))
    neg('vector-zero-k','Dataset.map_search_vectors',lambda r:data.from_items([{'q':[1.,0.]}]).map_search_vectors(LanceVectorSource(str(source/'vectors.lance'),'vector'),query='q',output='hits',top_k=0),'top_k')
    neg('vector-row-zero-k','Dataset.map_search_vectors',lambda r:_ds().map_search_vectors(LanceVectorSource(str(source/'vectors.lance'),'vector',['id']),query='v',output='hits',top_k=0),'top_k')
    for kind,api in [('prompt','Dataset.map_prompt'),('async','Dataset.map_prompt'),('embedding','Dataset.map_embeddings'),('agent','Dataset.map_agent')]:
        pos('model-'+kind,api,lambda r,k=kind:_model_case(r,k),group='models')
    neg('prompt-missing-definition','Dataset.map_prompt',lambda r:_ds().map_prompt('missing',config=parse_prompt_pack(PACK),inputs={'payload':'id'},output='answer'),'missing|prompt',group='models')
    neg('async-zero-concurrency','Dataset.map_prompt',lambda r:_ds().map_prompt('enrich',config=parse_prompt_pack(PACK),inputs={'payload':'id'},output='answer',concurrency=0),'max_connections has an invalid connection/size limit',group='models')
    neg('embedding-zero-batch','Dataset.map_embeddings',lambda r:_embedding_bad(),'batch_size',group='models')
    neg('agent-missing-config','Dataset.map_agent',lambda r:_ds().map_agent('enrich',config=None,inputs={'payload':'id'},output='answer'),'config|AgentConfig',group='models')
    pos('wiki-native','Dataset.map',_wiki)
    neg('wiki-character-bound','Dataset.map',lambda r:data.from_items([{'text': '[[A]]'}]).map(ParseWikitext(column='text', output='syntax', max_chars=1), execution='thread').take_all(max_rows=1_000_000, max_bytes=1024**3),'max_chars|character')
    for family,apis in [('document','Dataset.map_fetch,Dataset.map'),('image','Dataset.map_fetch,Dataset.map')]:
        pos('object-'+family,apis,lambda r,f=family:_object(r,f))
    neg('object-invalid-limit','Dataset.map_fetch',lambda r:_ds().map_fetch(request='ref', output='__local_fetch', policy=FetchPolicy(local=LocalSource(str(r))), layout='bytes', concurrency=1, max_bytes=0).map(fetched_body, fn_kwargs={'output': 'raw'}),'max_bytes')
    neg('decode-invalid-limit','Dataset.map',lambda r:_ds().map(DecodeDocument(column='raw', output='doc', max_blocks=0), execution='thread'),'max_blocks')
    neg('encode-invalid-profile','Dataset.map',lambda r:_ds().map(EncodeImage(column='raw', output='img', profile='unknown'), execution='thread'),'profile')
    return result


def _cache(root,sync):
    from demiflow import data
    calls=root/'calls'
    def value(text):
        with calls.open('a') as out: out.write(text+'\n')
        return text.upper()
    async def avalue(text): return value(text)
    for number in (1,2):
        rows=data.from_items([{'text':'one','current':number}]).map(value if sync else avalue, inputs=['text'], output='answer', cache={'cache_dir': root/'cache', 'version': 'v1'}).take_all(max_rows=1_000_000, max_bytes=1024**3)
        _same([{'text':'one','current':number,'answer':'ONE'}],rows)
    assert calls.read_text().splitlines()==['one']
    return {'provider_calls':len(calls.read_text().splitlines())}


def _kv_lookup(root):
    from demiflow import data
    from demiflow.kv import SQLiteKV
    store=SQLiteKV(root/'lookup.sqlite','owned',missing='empty')
    store.put_many([('a',{'ref':'value'})])
    rows=data.from_items([{'key':'a'},{'key':'missing'}]).map_lookup(store,on='key',output='found').take_all(max_rows=1_000_000, max_bytes=1024**3)
    return _same([{'key':'a','found':[{'ref':'value'}]},{'key':'missing','found':[]}],rows)


def _admission(root,dedup):
    from demiflow import data
    rows=[{'id':'a','key':'same'},{'id':'b','key':'same'},{'id':'c','key':'other'}]
    ds=data.from_items(rows)
    ds=(ds.deduplicate('key',path=root/'admission.sqlite',key='id') if dedup else
        ds.admit_rows(path=root/'admission.sqlite',key='id',unique_on=['key']))
    out=ds.take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert [r['id'] for r in out]==(['a','c'] if dedup else ['a','b','c'])
    if not dedup: assert [r['admission']['status'] for r in out]==['admitted','duplicate','admitted']
    return {'rows':out}


def _lance_lookup(source):
    from demiflow import data
    out=data.from_items([{'id':2},{'id':9}]).map_lookup({'uri':str(source/'rows.lance'),'version':1},on='id',max_matches=1).take_all(max_rows=1_000_000, max_bytes=1024**3)
    return _same([{'id':2,'matches':[ROWS[0]]},{'id':9,'matches':[]}],out)


def _save_stream(root):
    from demiflow import data
    from demiflow.lance.model import LanceWriteSpec
    import pyarrow as pa
    import lance
    expected=[{'id':'a','value':1},{'id':'b','value':2}]
    target = LanceWriteSpec(str(root/'stream.lance'), schema=pa.Table.from_pylist(expected).schema, mode='create')
    result = data.from_items(expected).write(target, mode='create', commit_scope='batch').run()
    receipt, = result.write_receipts.values()
    value = receipt['data']
    if value['no_effect'] is not None:
        reference = value['reference']
    else:
        native = value['native']['data']
        reference = {'uri': native['uri'], 'version': native['committed_version']}
    output = lance.dataset(**reference).to_table().to_pylist()
    _same(expected, output)
    return {'reference': reference, 'rows': len(output), 'commit_id': receipt['commit_id']}


def _vectors(source,per_row):
    from demiflow import data
    from demiflow.lance import LanceVectorSource
    connector=LanceVectorSource(str(source/'vectors.lance'),'vector',['id'],version=1)
    if per_row:
        out=data.from_items([{'q':[1.,0.]},{'q':[0.,1.]}]).map_search_vectors(connector,query='q',output='hits',top_k=1,metric='l2').take_all(max_rows=1_000_000, max_bytes=1024**3)
        # Native searches complete concurrently. Preserve the full row/query
        # association and multiplicity without inventing an input-order promise.
        _same([{'q':[1.,0.], 'hits':[{'id':1, '_distance':0.}]},
               {'q':[0.,1.], 'hits':[{'id':2, '_distance':0.}]}], out, ordered=False)
    else:
        out=data.from_items([{'q':[1.,0.]}]).map_search_vectors(
            connector,query='q',output='hits',top_k=1,metric='l2').flat_map(lambda row:row['hits']).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert len(out)==1 and out[0]['id']==1 and out[0]['_distance']==0
    return {'rows':out}


def _model_case(root,kind):
    import os
    from demiflow import data
    from runtime_v3_recovery_scenarios import _http_fixture, _model_pipeline
    from demiflow.operator_llm.parser import parse_prompt_pack
    from test_runtime_v3_native_execution import PACK
    with _http_fixture(root) as (requests,url):
        old={key:os.environ.get(key) for key in ('DF_V3_NATIVE_TEST_URL','DF_V3_NATIVE_TEST_KEY')}
        os.environ['DF_V3_NATIVE_TEST_URL']=url+('/agent/v1' if kind=='agent' else '/v1')
        os.environ['DF_V3_NATIVE_TEST_KEY']='owned-local'
        try:
            if kind in ('prompt','async'):
                ds=data.from_items([{'item':'one'}]).map_prompt('enrich',config=parse_prompt_pack(PACK),inputs={'payload':'item'},outputs={'result':'answer'},max_requests=1)
            else: ds=_model_pipeline('prompt' if kind=='async' else kind)
            out=ds.take_all(max_rows=1_000_000, max_bytes=1024**3)
            _same([{'item':'one','embedding':[1.,0.,0.]}] if kind=='embedding' else [{'item':'one','answer':'ok'}],out)
            assert len(requests)==1
            return {'rows':out,'http_requests':len(requests)}
        finally:
            for key,value in old.items():
                if value is None: os.environ.pop(key,None)
                else: os.environ[key]=value


def _embedding_bad():
    from demiflow.embeddings import EmbeddingModel
    return _ds().map_embeddings(model=EmbeddingModel('owned','v1',3,'http://127.0.0.1:1/v1'),inputs={'text':'k'},batch_size=0)



def _wiki(root):
    from demiflow import data
    out=data.from_items([{'text': '[[A|label]] {{lang|en|word}}'}]).map(ParseWikitext(column='text', output='syntax'), execution='thread').take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert out[0]['text']=='[[A|label]] {{lang|en|word}}'
    assert any(n.get('name')=='A' for n in out[0]['syntax']['nodes'])
    return {'nodes':len(out[0]['syntax']['nodes'])}


def _object(root,family):
    from demiflow import data
    from test_collect_flow_contract import picture,document
    raw=picture() if family=='image' else json.dumps(document()).encode()
    path=root/'object';path.write_bytes(raw)
    ref={'uri':path.as_uri(),'sha256':hashlib.sha256(raw).hexdigest()}
    ds=data.from_items([{'ref':ref}]).map_fetch(request='ref', output='__local_fetch', policy=FetchPolicy(local=LocalSource(str(root))), layout='bytes', concurrency=1).map(fetched_body, fn_kwargs={'output': 'raw'})
    if family=='image':
        ds=ds.map(EncodeImage(column='raw', output='image', profile='oriented_white_bicubic_v1', max_side=17, memory_bytes=268435456), execution='thread')
    else: ds=ds.map(DecodeDocument(column='raw', output='document'), execution='thread')
    out=ds.take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert out[0]['raw']==raw
    if family=='image': assert out[0]['image']['data_url'].startswith('data:image/jpeg;base64,')
    else:
        expected=document()
        _same({k:expected[k] for k in ('source','blocks')},out[0]['document'])
    return {'raw_bytes':len(raw),'processed':family}


def _integration_cases(source):
    from demiflow import data
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.operator_llm.parser import parse_prompt_pack
    from test_prompt_packing_contract import definition,arguments
    cases=[]
    def pos(name,apis,group,run,managed=False):
        cases.append(Case(name,tuple(apis.split(',')),group,run,self_managed=managed))
    def neg(name,api,group,run,match):
        cases.append(Case(name,(api,),group,run,(ValueError,TypeError,DataflowError,RecoveryContractError),match,False,'negative'))
    pos('document-publication','Dataset.write,Dataset.map','documents',_register_document)
    neg('document-default-wide-window','Dataset.write','documents',_register_document,'RESOURCE_INFEASIBLE')
    pos('document-fixed-publication','Dataset.write,Dataset.map','documents',_register_document_batch)
    neg('document-fixed-default-wide-window','Dataset.write','documents',_register_document_batch,'RESOURCE_INFEASIBLE')
    pos('document-read','Dataset.map','documents',_read_documents)
    neg('read-invalid-context','Dataset.map','documents',lambda r:_ds().map(ReadDocuments(request='r',output='out',context=None)),'PromptContext')
    pos('document-embeddings','Dataset.map_embeddings','documents',_document_embeddings)
    neg('document-embedding-invalid-batch','Dataset.map_embeddings','documents',lambda r:_ds().map_embeddings(inputs={'document': 'document_input'}, model=None,batch_size=0),'batch_size|model')
    pos('prompt-packing','Dataset.map','documents',_packing)
    def bad_pack(root):
        args=arguments(max_items=0);prompt=args.pop('prompt');config=root/'prompt.yaml';config.write_text(definition());args['config']=str(config)
        return _ds().map(PackPromptInputs(parse_prompt_pack(config.read_text()), prompt=prompt, **args), execution='thread')
    neg('pack-invalid-size','Dataset.map','documents',bad_pack,'max_items')
    pos('native-search-http','Dataset.map_search_web','acquisition',_search)
    neg('search-empty-binding','Dataset.map_search_web','acquisition',lambda r:_ds().map_search_web(requests='',output='found',session=None),'nonempty|session')
    return cases


def _register_document(root):
    from demiflow import data
    from demiflow.collect.document_library import DocumentLibrary
    request={'format':'text','text':'中文正文。\n\nSecond paragraph.',
        'source':{'url':'https://fixture.invalid/a','final_url':'https://fixture.invalid/a','title':'Owned','retrieved_at':''}}
    library=DocumentLibrary(index_path=root/'index.sqlite',object_directory=root/'objects')
    from _document_write_fixtures import document_rows
    out=document_rows(data.from_items([{'request':request}]),library,output='registration').take_all(max_rows=1_000_000,max_bytes=1024**3)
    ref=out[0]['registration']['document_ref']
    assert out[0]['registration']['status']=='ok'
    assert library.lookup('https://fixture.invalid/a',max_bytes=1024,max_document_bytes=4096)['document_ref']==ref
    from demiflow.collect.documents import read_document
    document=read_document(ref)
    assert any('中文正文。' in block['text'] for block in document['blocks'])
    return {'registration':out[0]['registration'],'body_verified':True}


def _reading_inputs(row,reading): return {'payload':reading}


def _read_documents(root):
    from demiflow import data
    from demiflow.collect.reading import PromptContext,read_documents
    from demiflow.operator_llm.tokens import CharacterBudget
    from demiflow.operator_llm.parser import parse_prompt_pack
    from test_agentmap_async import resource,api_call,PACK
    request=api_call(resource.__wrapped__(root))['arguments']['request']
    context=PromptContext(parse_prompt_pack(PACK).prompt_definitions['enrich'],CharacterBudget(60000),_reading_inputs)
    expected=asyncio.run(read_documents(request,context=context))
    out=data.from_items([{'request':request}]).map(ReadDocuments(request='request',output='reading',context=context),concurrency=1).take_all(max_rows=1_000_000, max_bytes=1024**3)
    _same(expected,out[0]['reading'])
    assert out[0]['reading']['status']=='ok' and out[0]['reading']['material_chars']>0
    return {'material_chars':out[0]['reading']['material_chars'],'prompt_chars':out[0]['reading']['prompt_chars']}


def _document_embeddings(root):
    from copy import deepcopy
    from demiflow import data
    from demiflow.embeddings import EmbeddingModel
    from test_document_embeddings import fixture_input
    from runtime_v3_recovery_scenarios import _http_fixture
    value,text=fixture_input(root)
    bad=deepcopy(value);bad['spans'][0]['end']=99999
    with _http_fixture(root) as (requests,url):
        model=EmbeddingModel('owned','fixed',3,url+'/v1')
        out=data.from_items([{'id':'ok','document_input':value},{'id':'bad','document_input':bad}]).map_embeddings(inputs={'document': 'document_input'},
            model=model,batch_size=2,concurrency=1,error_output='error',call_output='call').take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert len(requests)==1 and requests[0]['body']['input']==[text]
        good=next(r for r in out if r['id']=='ok');invalid=next(r for r in out if r['id']=='bad')
        assert good['embedding']==[1.,0.,0.] and good['call']['input_text_sha256']==value['text_sha256']
        assert invalid['embedding'] is None and invalid['error']
    return {'http_requests':len(requests),'valid_rows':1,'invalid_rows':1}


def _packing(root):
    from demiflow import data
    from demiflow.operator_llm.parser import parse_prompt_pack
    from test_prompt_packing_contract import definition,arguments,row
    args=arguments();prompt=args.pop('prompt');config=root/'prompt.yaml';config.write_text(definition());args['config']=str(config)
    original=row()
    out=data.from_items([original]).map(PackPromptInputs(parse_prompt_pack(config.read_text()), prompt=prompt, **args), execution='thread').take_all(max_rows=1_000_000, max_bytes=1024**3)
    expected=[{'start':0,'stop':2,'error':None},{'start':2,'stop':4,'error':None},{'start':4,'stop':5,'error':None}]
    _same({**original,'ranges':expected},out[0])
    return {'ranges':out[0]['ranges']}


def _search(root):
    import pytest
    from test_native_search_runtime import server,engines
    from test_runtime_v3_search_execution import _session,_dataset
    with contextmanager(server.__wrapped__)() as srv,pytest.MonkeyPatch.context() as patch:
        declared=engines.__wrapped__(srv,patch)
        ds=_dataset(_session(root,declared))
        out=ds.take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert len(out)==1 and out[0]['found'][0]['status']=='ok' and out[0]['found'][0]['candidates']
        assert len(srv[1])==1
        assert srv[1][0]
        return {'http_requests':len(srv[1]),'candidates':len(out[0]['found'][0]['candidates'])}


def _register_document_batch(root):
    from demiflow import data
    from demiflow.collect.document_library import DocumentLibrary
    from test_runtime_v3_document_batch import rows
    library=DocumentLibrary(index_path=root/'index.sqlite',object_directory=root/'objects')
    from _document_write_fixtures import document_rows
    output=document_rows(data.from_items(rows()),library,output='registration',batch_rows=2).take_all(max_rows=1_000_000,max_bytes=1024**3)
    assert len(output)==2 and all(r['registration']['status']=='ok' for r in output)
    for i,row in enumerate(output):
        assert library.lookup('https://fixture.invalid/'+str(i),max_bytes=1024,max_document_bytes=4096)['document_ref']==row['registration']['document_ref']
    return {'registered':len(output),'batch_size':2}


def _management_cases():
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from test_training_dataset_action import recipe
    return [
        Case('run-context-start-resume-report', ('RunContext.start', 'RunContext.resume', 'RunContext.report'),
             'management', _run_context_lifecycle, self_managed=True),
        Case('run-context-cancel', ('RunContext.cancel',), 'management', _run_context_cancel,
             requires_execution=False, self_managed=True),
        Case('resume-invalid-identity', ('RunContext.resume',), 'management', lambda r: RunContext.resume('not-a-ref'),
             (TypeError,), 'RunRef', False, 'negative'),
        Case('cancel-invalid-identity', ('RunContext.cancel',), 'management', _bad_cancel,
             (RecoveryContractError,), 'identity', False, 'negative'),
        Case('start-invalid-execution', ('RunContext.start',), 'management', lambda r: RunContext.start(r/'bad',execution=object()),
             (TypeError,), 'ExecutionConfig', False, 'negative'),
        Case('training-and-two-selections', ('Dataset.fit', 'FitRef.select'), 'models', _managed_fit,
             self_managed=True),
        Case('fit-invalid-recipe', ('Dataset.fit',), 'models', lambda r: _ds().fit(recipe=None),
             (TypeError, ValueError), 'TrainingRecipe', False, 'negative'),
        Case('select-unsaved-step', ('FitRef.select',), 'models',
             lambda r: data.from_items([{'x':1}]).fit(recipe=recipe()).select(steps=[2]),
             (ValueError,), 'save_steps', False, 'negative'),
    ]


def _run_context_lifecycle(root):
    import pytest
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    class Interrupted(Exception):
        pass
    original = DataflowCheckpointCoordinator.commit
    def interrupt(coordinator, *args, **kwargs):
        result = original(coordinator, *args, **kwargs)
        if not result.cut.final:
            raise Interrupted('after original nonfinal ACK')
        return result
    limits = {'checkpoint_rows': 2, 'checkpoint_interval_ms': 60000}
    with pytest.raises(Interrupted):
        with RunContext.start(root/'run', limits=limits) as run:
            reference = run.ref
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'commit', interrupt)
                data.range(8).run()
    before = (run.directory/'run.sqlite').read_bytes()
    report = run.report(detail='summary')
    assert report['native_facts']['actions']
    assert (run.directory/'run.sqlite').read_bytes() == before
    with RunContext.resume(reference) as resumed:
        before_commits = resumed.journal.execution_commits('action-1')
        assert before_commits and all(item['status']=='acked' for item in before_commits)
        recovered = data.range(8).run()
        assert resumed.ref == reference and resumed.attempt == 2
        assert resumed.journal.execution_commits('action-1')[:len(before_commits)] == before_commits
    assert recovered.completion == 'source_exhausted' and recovered.committed_output_rows == 8
    return {'native_scopes':[str(root/'run')], 'confirmed_output_rows':8, 'same_run':True}


def _run_context_cancel(root):
    import pytest
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(RecoveryContractError, match='cancellation'):
        with RunContext.start(root/'run') as run:
            assert RunContext.cancel(run.ref)
            run.check_stop()
    assert run.journal.execution_status()['status'] == 'cancelled'
    return {'status':'cancelled', 'business_started':False}


def _bad_cancel(root):
    from dataclasses import replace
    from demiflow.execution.pipeline.run_context import current_run, RunContext
    return RunContext.cancel(replace(current_run().ref, run_id='wrong-original-run'))


def _managed_fit(root):
    # The owned training program runs in a real allocated child process; its
    # original test also verifies model reuse and actual process cleanup proof.
    from test_training_dataset_action import test_managed_trainer_runs_in_an_allocated_process
    test_managed_trainer_runs_in_an_allocated_process(root)
    return {'native_scopes':[str(root/'run')], 'selected_steps':[1,3], 'process_verified':True}
