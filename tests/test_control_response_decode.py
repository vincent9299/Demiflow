"""Real native history reads reserve SQL text and JSON trees before allocation."""
import json

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.control_decode import ControlDecode
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal


def account(capacity=1 << 20):
    value = ControlBudget(capacity_bytes=capacity, completion_bytes=capacity // 4, optional_bytes=65536)
    hold = value.acquire(('response', 'one'), 4096)
    return value, hold, ControlDecode(hold)


def saved(tmp_path, response):
    journal = SQLitePromptJournal(tmp_path / 'history.sqlite', max_requests=1)
    request = {'item': 'a'}
    journal.reserve(request)
    journal.response(request, response)
    return journal, request


def test_sql_length_admission_precedes_materializing_wide_text(tmp_path):
    journal, request = saved(tmp_path, {'body': 'x' * 200000})
    budget, hold, port = account()
    shard = journal._for_request(request)
    queries = []
    shard._connect().set_trace_callback(queries.append)
    try:
        with pytest.raises(DataflowError, match='resident lane'):
            journal.lookup_bounded(request, max_bytes=1 << 20, memory_admission=port)
        assert any('length(CAST(response_json' in q for q in queries)
        assert not any('SELECT CASE WHEN' in q for q in queries)
        assert hold.size == 4096  # No payload allocation or quota mutation.
        assert journal.lookup(request) == {'body': 'x' * 200000}
    finally:
        journal.close()
        hold.release()
    assert budget.usage()['control'] == 0


def test_actual_json_structure_is_admitted_before_parse(tmp_path, monkeypatch):
    journal, request = saved(tmp_path, {'body': [0] * 10000})
    budget, hold, port = account()
    original = json.loads
    decoded_large = []

    def observe(raw, *args, **kwargs):
        if len(raw) > 10000:
            decoded_large.append(len(raw))
        return original(raw, *args, **kwargs)

    monkeypatch.setattr(json, 'loads', observe)
    try:
        with pytest.raises(DataflowError, match='resident lane'):
            journal.lookup_bounded(request, max_bytes=1 << 20, memory_admission=port)
        assert not decoded_large
        assert hold.size > 4096  # Raw was allocated, so its hold is retained.
    finally:
        journal.close()
        hold.release()
    assert budget.usage()['control'] == 0


def test_sql_growth_between_probe_and_read_cannot_escape_original_size(tmp_path):
    journal, request = saved(tmp_path, {'body': 'small'})
    budget, hold, port = account()
    shard = journal._for_request(request)

    class GrowingHistory:
        def reserve_raw(self, size):
            port.reserve_raw(size)
            # A separate writer changes the original same row after the size
            # probe. The actual SELECT retains its size CASE and returns NULL.
            import sqlite3
            with sqlite3.connect(shard.path) as db:
                db.execute('UPDATE calls SET response_json=?', (json.dumps({'body': 'x' * 100000}),))

        def decode(self, raw):
            pytest.fail('A growing row must be refused before JSON parsing')

    try:
        with pytest.raises(ValueError, match='before JSON decoding'):
            journal.lookup_bounded(request, max_bytes=1 << 20, memory_admission=GrowingHistory())
    finally:
        journal.close()
        hold.release()


def test_real_native_unknown_reply_holds_read_copies_until_original_ack(tmp_path):
    from test_runtime_v3_native_rpc_replay import interrupted_run, service, event, altered, charged
    from test_runtime_v3_journal_wakeup import wait_dispatched
    from demiflow.execution.contracts.dataflow_codec import encode_artifact_reference
    with interrupted_run(tmp_path / 'run') as run, service(run) as (authority, store, _):
        original = event(run, store)
        assert authority.dispatch(original).status == 'ok'
        response = {'status_code': 200, 'body': {'text': 'saved original'}}
        raw = json.dumps(response).encode()
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
        save = altered(original, operation_id=identity(['response']), operation='response',
                       value_ref=encode_artifact_reference(ref), reservation=None)
        assert authority.dispatch(save).status == 'ok'
        budget = ControlBudget(capacity_bytes=32 << 20, completion_bytes=13 << 20, optional_bytes=65536)
        authority.bind_control_budget(budget)
        lookup = altered(original, operation_id=identity(['lookup']), operation='lookup', reservation=None)
        assert authority.submit(lookup)
        wait_dispatched(authority)
        completed, = authority.poll_replies(max_replies=4)
        assert completed.reply.status == 'ok'
        assert completed.reply.payload['value']['body']['text'] == 'saved original'
        assert not authority._control_shapes_known  # No false graph proof.
        assert budget.usage()['control'] > 0 and charged(run) == (1, 1)
        authority.acknowledge_reply(completed)
        assert budget.usage()['control'] == 0


def test_growth_is_same_hold_and_cannot_take_optional_or_completion_room():
    budget, hold, port = account()
    optional = budget.acquire(('diagnostic', 'old-action'), 65536, lane='optional')
    initial = budget.usage()
    assert hold.grow(100)
    assert budget.usage()['control'] == initial['control'] + 100
    with pytest.raises(DataflowError, match='resident lane'):
        port.reserve_raw(1 << 20)
    assert budget.usage()['optional'] == 65536
    hold.release()
    with pytest.raises(DataflowError, match='Retired'):
        hold.grow(1)
    optional.release()


@pytest.mark.parametrize('table', ['runtime_identity', 'runtime_sources'])
def test_original_fact_read_cannot_materialize_text_before_its_shared_hold(table):
    import sqlite3
    from demiflow.execution.journal.run_journal import RunJournal
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE ' + table + '(action_id TEXT, document TEXT)')
    original = {'body': 'x' * 200000}
    db.execute('INSERT INTO ' + table + ' VALUES (?,?)', ('one', json.dumps(original)))
    budget, hold, port = account()
    calls = []
    db.set_trace_callback(calls.append)
    try:
        with pytest.raises(DataflowError, match='resident lane'):
            RunJournal._control_document(db, table, action_id='one', memory_admission=port)
        assert not any('SELECT CASE WHEN' in query for query in calls)
        assert RunJournal._control_document(db, table, action_id='one') == original
        assert hold.size == 4096
    finally:
        db.close()
        hold.release()


@pytest.mark.parametrize('table', ['runtime_identity', 'runtime_sources'])
def test_original_fact_growth_between_probe_and_select_is_refused(table):
    import sqlite3
    from demiflow.execution.journal.run_journal import RunJournal
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE ' + table + '(action_id TEXT, document TEXT)')
    db.execute('INSERT INTO ' + table + ' VALUES (?,?)', ('one', '{}'))
    budget, hold, port = account()
    class Changed:
        def reserve_raw(self, size):
            port.reserve_raw(size)
            db.execute('UPDATE ' + table + ' SET document=?', (json.dumps({'body':'x'*10000}),))
        def decode(self, raw):
            pytest.fail('Changed SQL payload must not be decoded')
    try:
        with pytest.raises(DataflowError, match='grew beyond'):
            RunJournal._control_document(db, table, action_id='one', memory_admission=Changed())
    finally:
        db.close()
        hold.release()


@pytest.mark.parametrize('storage', ['offline_dir', 'offline_store'])
def test_original_offline_client_uses_same_raw_and_decode_admission(tmp_path, storage):
    from demiflow.operator_llm.model import OperatorLLMRequest, PromptModel
    from demiflow.operator_llm.offline import PromptResponsePending, request_record
    from demiflow.operator_llm.client import create_async_operator_llm_client
    model = PromptModel('fixture', 'openai_compatible')
    options = ({storage: str(tmp_path/'external')} if storage == 'offline_dir' else
               {storage: {'path': str(tmp_path/'external.sqlite')}})
    client = create_async_operator_llm_client(model, options)
    record = request_record(OperatorLLMRequest('test', 'v1', model.name, ()))
    budget, hold, port = account()
    try:
        with pytest.raises(PromptResponsePending) as pending:
            client.lookup_record(record, max_bytes=1 << 20, memory_admission=port)
        trace = pending.value.call
        if storage == 'offline_dir':
            from demiflow.operator_llm.offline import submit_response
            submit_response(trace['request_path'], trace['response_path'], 'x'*200000, model=model.name)
        else:
            from demiflow.operator_llm.sqlite_offline import submit_response
            submit_response(None, trace['request_ref'], 'x'*200000, model=model.name)
        with pytest.raises(DataflowError, match='resident lane'):
            client.lookup_record(record, max_bytes=1 << 20, memory_admission=port)
        assert client.lookup_record(record, max_bytes=1 << 20).content == 'x'*200000
    finally:
        import asyncio
        asyncio.run(client.aclose())
        hold.release()
    assert not any(budget.usage().values())
