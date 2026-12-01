"""Original prefix/recovery guarantees through ordinary WriteOp scopes."""
import asyncio

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.lance.model import LanceWriteSpec
from _worker_event_fixtures import emit, events
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_stream_checkpoint_contract import native_scopes, interrupt_after_success, output_reference


SCHEMA = pa.schema([('id', pa.string()), ('value', pa.string())])


def write(source, uri, *, mode='create', expected_version=None, **options):
    return source.write(LanceWriteSpec(str(uri), schema=SCHEMA, mode=mode,
        expected_version=expected_version), mode=mode, commit_scope='batch', **options)


def test_append_preserves_fixed_history_and_requires_explicit_original_cas(tmp_path):
    uri = tmp_path / 'out.lance'
    first = output_reference(write(data.from_items([{'id': 'a', 'value': 'one'}]), uri).run())
    repeated = output_reference(write(data.from_items([{'id': 'a', 'value': 'one'}]), uri,
        mode='append', expected_version=first['version']).run())
    second = output_reference(write(data.from_items([{'id': 'b', 'value': 'two'}]), uri,
        mode='append', expected_version=repeated['version']).run())
    # S-F02 removes implicit keyed deduplication: valid duplicate rows survive.
    assert lance.dataset(**first).count_rows() == 1
    assert lance.dataset(**repeated).count_rows() == 2
    assert lance.dataset(**second).count_rows() == 3
    from demiflow.errors import LanceWriteConflict
    with pytest.raises(LanceWriteConflict, match='CAS|baseline'):
        write(data.from_items([{'id': 'a', 'value': 'changed'}]), uri,
            mode='append', expected_version=first['version']).run()
    assert lance.dataset(str(uri)).version == second['version']


def test_prepend_injects_pending_at_boundary_even_when_upstream_empty(tmp_path):
    seen = str(tmp_path / 'pending-seen.jsonl')
    upstream = str(tmp_path / 'upstream-seen.jsonl')
    source = (data.from_items([]).map_async(lambda r: emit(upstream, 'row', row=r) or r)
        .prepend(data.from_items([{'id': 'pending', 'value': 'saved'}]), max_rows=1)
        .map(lambda r: emit(seen, 'seen', value=r['id']) or r))
    write(source, tmp_path / 'out.lance').run()
    assert events(upstream) == [] and [e['value'] for e in events(seen)] == ['pending']


@pytest.mark.parametrize('restart_after_prefix', [False, True])
def test_prepend_streams_without_waiting_for_upstream(tmp_path, monkeypatch, restart_after_prefix):
    released = tmp_path / 'prefix-consumed'
    seen = str(tmp_path / 'prepend-order.jsonl')
    async def wait(row):
        async def prefix_consumed():
            while not released.exists():
                await asyncio.sleep(.001)
        await asyncio.wait_for(prefix_consumed(), 3)
        return row
    def consume(row):
        emit(seen, 'seen', value=row['id'])
        released.touch()
        return row
    source = (data.from_items([{'id': 'new', 'value': 'x'}]).map_async(wait)
        .prepend(data.from_items([{'id': 'old', 'value': 'y'}]), max_rows=1).map(consume))
    def execute():
        write(source, tmp_path / 'out.lance').run()
    if restart_after_prefix:
        from demiflow.execution.checkpoint import commit
        from demiflow.execution.journal.run_journal import RunJournal
        def stop_after_prefix(name, commit_id):
            if name == 'after_acked':
                fact = RunJournal(tmp_path / 'run').execution_commit(commit_id)
                if fact['sequence'] == 2 and fact['intent']['sinks'] == ['run']:
                    # Prefix source and prepend have each saved their original
                    # whole frontier; the downstream callback is still parked.
                    assert not released.exists()
                    raise RuntimeError('prefix frontier acknowledged')
        monkeypatch.setattr(commit, 'fault_point', stop_after_prefix)
        with pytest.raises(RuntimeError, match='prefix frontier acknowledged'):
            with RunContext.start(tmp_path / 'run') as run:
                reference = run.ref
                execute()
        monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
        with RunContext.resume(reference):
            execute()
    else:
        execute()
    assert [e['value'] for e in events(seen)] == ['old', 'new']


@pytest.mark.parametrize('rows,bounds,error', [
    ([{'id': 'a'}], {'max_rows': 0}, 'max_rows'),
    ([{'id': 'a', 'payload': 'x'*1000}], {'max_rows': 1, 'max_row_bytes': 512}, 'max_row_bytes'),
])
def test_prepend_bounds(rows, bounds, error):
    with pytest.raises(DataflowError, match=error) as failure:
        data.from_items([]).prepend(data.from_items(rows), **bounds).run()
    assert failure.value.code == 'BUDGET_EXCEEDED'


def test_selected_write_preserves_unsaved_rows_without_private_target_row_quota(tmp_path):
    seen = str(tmp_path / 'save-when.jsonl')
    uri = tmp_path / 'out.lance'
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(batch_rows=1)):
        (write(data.from_items([{'id': 'a', 'value': 'one'}, {'id': 'skip'}]), uri,
            when=lambda r: r['id'] != 'skip')
            .map(lambda r: emit(seen, 'seen', value=r['id']) or r).run())
    assert [e['value'] for e in events(seen)] == ['a', 'skip']
    assert lance.dataset(str(uri)).to_table().to_pylist() == [{'id': 'a', 'value': 'one'}]
    # D06/D15 retires the old writer's cumulative target max_rows control.
    # Generic run output budgets are tested separately and are not equivalent.
    with pytest.raises(TypeError, match='max_rows'):
        write(data.from_items([{'id': 'b', 'value': 'two'}]), uri,
            mode='append', expected_version=1, max_rows=1)
    assert lance.dataset(str(uri)).version == 1


def test_global_checkpoint_recovers_commit_before_manifest_publication(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import commit
    uri = tmp_path / 'out.lance'
    calls = []
    def execute():
        return write(data.from_items([{'id': 'a', 'value': 'one'}]), uri).run()
    def interrupt(name, commit_id):
        if name == 'after_sink_commit_before_receipt':
            fact = run.journal.execution_commit(commit_id)
            if fact['action_id'] in {key for key, _ in native_scopes(run.journal)}:
                calls.append(commit_id)
                raise OSError('crash after table commit before original receipt')
    with monkeypatch.context() as patch:
        patch.setattr(commit, 'fault_point', interrupt)
        with pytest.raises((OSError, DataflowError), match='crash after table commit'):
            with RunContext.start(tmp_path / 'run', entry_identity={'input': 1},
                                  execution=ExecutionConfig(batch_rows=1)) as run:
                reference = run.ref
                execute()
    assert len(calls) == 1
    assert run.journal.execution_commit(calls[0])['status'] == 'prepared'
    version = lance.dataset(str(uri)).version
    with pytest.raises(RecoveryContractError, match='identity'):
        with RunContext.resume(reference, entry_identity={'input': 2}):
            execute()
    with RunContext.resume(reference) as recovered:
        result = execute()
    saved = output_reference(result)
    assert saved == {'uri': str(uri), 'version': version}
    assert lance.dataset(**saved).to_table().to_pylist() == [{'id': 'a', 'value': 'one'}]
    assert recovered.journal.execution_commit(calls[0])['status'] == 'acked'
    assert not (tmp_path / 'checkpoint.json').exists()


def test_global_checkpoint_never_publishes_downstream_without_upstream(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.outputs.write_operator import GraphWriteService
    vectors, observed = [], {}
    original = GraphWriteService.request
    def observe(self, command, record, **kwargs):
        reply = original(self, command, record, **kwargs)
        value = thaw_json(reply.value)['receipt']['data']
        native = value['native']
        reference = value['reference'] if native is None else {
            'uri': native['data']['uri'], 'version': native['data']['committed_version']}
        if reference is not None:
            name = 'up' if reference['uri'] == str(tmp_path / 'up.lance') else 'down'
            observed[name] = reference
            if name == 'down':
                assert 'up' in observed
                assert lance.dataset(**observed['down']).count_rows() <= lance.dataset(**observed['up']).count_rows()
                vectors.append(dict(observed))
        return reply
    monkeypatch.setattr(GraphWriteService, 'request', observe)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(batch_rows=1)) as run:
        source = write(data.from_items([{'id': 'a', 'value': 'one'}]), tmp_path / 'up.lance')
        result = write(source, tmp_path / 'down.lance').run()
    assert vectors and len(result.write_receipts) == 2
    for reference in vectors[-1].values():
        assert lance.dataset(**reference).to_table().to_pylist() == [{'id': 'a', 'value': 'one'}]
    facts = [f for key, _ in native_scopes(run.journal) for f in run.journal.execution_commits(key)]
    assert facts and all(f['status'] == 'acked' for f in facts)


def test_checkpoint_rejects_changed_graph_and_keeps_confirmed_history_after_head_changes(tmp_path):
    uri = tmp_path / 'out.lance'
    def execute():
        return write(data.from_items([{'id': 'a', 'value': 'one'}]), uri).run()
    reference = interrupt_after_success(tmp_path / 'run', execute, entry_identity='graph')
    original_version = lance.dataset(str(uri)).version
    with pytest.raises(RecoveryContractError, match='identity|changed|declaration'):
        with RunContext.resume(reference):
            data.from_items([]).map_async(lambda r: r).run()
    foreign = [{'id': 'foreign', 'value': 'unrelated'}]
    lance.write_dataset(pa.Table.from_pylist(foreign, schema=SCHEMA), str(uri), mode='overwrite')
    foreign_version = lance.dataset(str(uri)).version
    with RunContext.resume(reference):
        saved = output_reference(execute())
    assert saved == {'uri': str(uri), 'version': original_version}
    assert lance.dataset(str(uri)).version == foreign_version
    assert lance.dataset(str(uri)).to_table().to_pylist() == foreign
    assert lance.dataset(**saved).to_table().to_pylist() == [{'id': 'a', 'value': 'one'}]
