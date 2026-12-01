from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest
from demiflow import data
from _worker_event_fixtures import emit, events


def test_process_cache_reuses_exact_inputs_and_keeps_failed_input_retryable(tmp_path):
    marker=tmp_path/'allowed'
    output=tmp_path/'calls'
    output.mkdir()
    def compute(row):
        with (output/str(row['id'])).open('a') as stream: stream.write('call\n')
        if row['id']==2 and not marker.exists(): raise ValueError('not ready')
        return {**row,'answer':row['value']*2}
    def execute(rows,version='v1'):
        with _local_execution(workers=1,partitions=2):
            return data.from_items(rows).map(compute, cache={'cache_dir': tmp_path/'cache', 'version': version}).take(10)
    first=[{'id':1,'value':10}]
    assert execute(first)==[{'id':1,'value':10,'answer':20}]
    with pytest.raises(ValueError,match='not ready'): execute([*first,{'id':2,'value':20}])
    marker.touch()
    assert len(execute([*first,{'id':2,'value':20}]))==2
    assert (output/'1').read_text().count('call')==1
    execute([{'id':1,'value':11}])
    execute(first,'v2')
    assert (output/'1').read_text().count('call')==3
    assert list((tmp_path/'cache').rglob('*.error.json'))


def test_removed_cache_method_has_no_sync_async_execution_alias(tmp_path):
    assert not hasattr(data.from_items([]), 'map_cached')


@pytest.mark.parametrize('synchronous', [False, True])
def test_cache_predicate_keeps_unsubmitted_rows_retryable(tmp_path, synchronous):
    observed = str(tmp_path / 'cache-calls.jsonl')
    enabled = tmp_path / 'enabled'
    def compute(row):
        emit(observed, 'call', value=row['id'])
        return {**row, 'status': 'done' if row['id'] == 1 or enabled.exists() else 'budget_exhausted'}
    async def async_compute(row): return compute(row)
    def plan():
        result = data.from_items([{'id':1}, {'id':2}]).map(compute if synchronous else async_compute, cache={'cache_dir': tmp_path/'cache', 'version': 'v1', 'cache_when': lambda row: row['status'] == 'done'})
        return (result if synchronous else result.materialize()).take(10)
    assert {r['status'] for r in plan()} == {'done', 'budget_exhausted'}
    enabled.touch()
    assert {r['status'] for r in plan()} == {'done'}
    plan()
    calls = [e['value'] for e in events(observed)]
    assert calls.count(1) == 1 and calls.count(2) == 2


def test_cache_predicate_rejects_async_result(tmp_path):
    async def predicate(row): return True
    with pytest.raises(TypeError, match='boolean synchronously'):
        data.from_items([{'id':1}]).map(lambda row: row, cache={'cache_dir': tmp_path, 'version': 'v1', 'cache_when': predicate}).take(1)
