"""Actual model sends use original quota without requiring optional record I/O."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import os
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from test_runtime_v3_native_execution import PACK, native_server
from test_prompt_http_retry import retry_server


def _no_records(run, count):
    assert not (run.directory / 'state' / 'optional-materials.sqlite').exists()
    with run.journal._connection() as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == count
        reservations = db.execute("SELECT request_binding FROM runtime_reservations WHERE name='requests'").fetchall()
        assert len(reservations) == count and all(row[0] and len(row[0]) == 64 for row in reservations)
    assert run.journal.source_binding('action-1-native-model-journal') is None


def _reject_record_store(monkeypatch):
    from pathlib import Path
    from demiflow.execution.journal.request_history import RequestHistoryShard
    original = RequestHistoryShard.__init__
    def forbid_run_records(self, path, *args, **kwargs):
        if Path(path).name == 'run.sqlite':
            raise AssertionError('Default request must not open the optional record store')
        return original(self, path, *args, **kwargs)
    monkeypatch.setattr(RequestHistoryShard, '__init__', forbid_run_records)


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_default_prompt_sends_and_returns_without_record_store(tmp_path, native_server, monkeypatch, mode):
    _reject_record_store(monkeypatch)
    with RunContext.start(tmp_path/'run', limits={'max_requests': 2}) as run, _local_execution(worker_mode=mode):
        rows = data.from_items([{'item': 'a'}, {'item': 'b'}]).map_prompt('enrich',
            config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer', max_requests=2,
            options={'trust_env': False, 'max_response_bytes': 65536, 'max_event_bytes': 65536},
            concurrency=1, call_output='call').take_all(max_rows=10, max_bytes=1024**2)
        assert [row['answer'] for row in rows] == ['ok', 'ok']
        assert all('request_ref' not in row['call'] and 'response_ref' not in row['call'] for row in rows)
        assert len(native_server) == 2
        _no_records(run, 2)


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_default_embedding_member_fact_does_not_require_record_store(tmp_path, native_server, monkeypatch, mode):
    _reject_record_store(monkeypatch)
    from demiflow.embeddings import EmbeddingModel
    model = EmbeddingModel('fixture', 'v1', 3, os.environ['DF_V3_NATIVE_TEST_URL'])
    with RunContext.start(tmp_path/'run', limits={'max_requests': 2}) as run, _local_execution(worker_mode=mode):
        rows = data.from_items([{'text':'a'}, {'text':'b'}]).map_embeddings(model=model,
            inputs={'text':'text'}, batch_size=2, concurrency=1, max_requests=1,
            options={'max_response_bytes':65536}).take_all(max_rows=10, max_bytes=1024**2)
        assert [row['embedding'] for row in rows] == [[1.,0.,0.],[1.,0.,0.]]
        assert len(native_server) == 1
        _no_records(run, 1)


def test_native_complete_http_error_retry_has_new_original_charges_without_records(tmp_path, retry_server, monkeypatch):
    from test_map_prompt_async import PACK as RETRY_PACK
    _reject_record_store(monkeypatch)
    with RunContext.start(tmp_path/'run', limits={'max_requests': 3}) as run, _local_execution():
        rows = data.from_items([{'item':'a'}]).map_prompt('enrich', config=parse_prompt_pack(RETRY_PACK),
            inputs={'payload':'item'}, output='answer', max_requests=3, concurrency=1,
            options={'trust_env':False, 'stream':True, 'gateway':'litellm',
                'max_response_bytes':65536, 'max_event_bytes':65536,
                'http_error_retry':{'statuses':[401], 'max_retries':2, 'backoff_s':[0,0]}}
            ).take_all(max_rows=10, max_bytes=1024**2)
        assert rows[0]['answer'] == 'ok'
        assert len(retry_server['requests']) == 3
        assert retry_server['requests'][0] == retry_server['requests'][1] == retry_server['requests'][2]
        _no_records(run, 3)


def test_live_retry_proof_is_request_local_single_use_and_not_public_metadata():
    from demiflow.operator_llm.http_retry import bind_completed_http_error, retry_call
    from demiflow.operator_llm.errors import PromptResponseContractError
    request = object()
    policy = {'statuses':[401], 'max_retries':1, 'backoff_s':[0]}
    error = PromptResponseContractError('HTTP 401');error.http_status = 401
    error.call = {'reused':False, 'http_status':401}
    assert retry_call(request, error, policy) is None
    bind_completed_http_error(error, request, 401, 1)
    assert retry_call(object(), error, policy) is None
    assert retry_call(request, error, policy).expected_attempt == 1
    assert retry_call(request, error, policy) is None
    timeout = TimeoutError('partial body');timeout.http_status = 401
    bind_completed_http_error(timeout, request, 401, 1)
    assert retry_call(request, timeout, policy) is None


@pytest.mark.parametrize('scope', ['run', 'node'])
def test_native_budget_refusal_keeps_original_charge_without_record_store(tmp_path, native_server, monkeypatch, scope):
    _reject_record_store(monkeypatch)
    with RunContext.start(tmp_path/'run', limits={'max_requests':1 if scope == 'run' else 3}) as run, _local_execution():
        rows = data.from_items([{'item':'a'}, {'item':'b'}]).map_prompt('enrich', config=parse_prompt_pack(PACK),
            inputs={'payload':'item'}, output='answer', max_requests=1 if scope == 'node' else 3,
            concurrency=1, error_output='error', options={'trust_env':False, 'max_response_bytes':65536,
                'max_event_bytes':65536}).take_all(max_rows=10,max_bytes=1024**2)
        assert sum(row.get('answer') == 'ok' for row in rows) == 1
        assert sum(bool(row.get('error')) for row in rows) == 1
        assert len(native_server) == 1
        _no_records(run, 1)


def test_unknown_http_response_is_not_live_retry_or_zero_charge(tmp_path, native_server, monkeypatch):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    _reject_record_store(monkeypatch)
    with pytest.raises(DataflowError, match='RemoteProtocolError|response'), RunContext.start(tmp_path/'run') as run, _local_execution():
        data.from_items([{'item':'__drop_response__'}]).map_prompt('enrich', config=parse_prompt_pack(PACK),
            inputs={'payload':'item'}, output='answer', max_requests=3, concurrency=1,
            options={'trust_env':False, 'max_response_bytes':65536,'max_event_bytes':65536,
                'http_error_retry':{'statuses':[500], 'max_retries':2, 'backoff_s':[0,0]}}
            ).take_all(max_rows=10,max_bytes=1024**2)
    assert len(native_server) == 1
    _no_records(run, 1)


def test_agent_budget_facts_are_sealed_without_constructing_factory(tmp_path, native_server, monkeypatch):
    from demiflow.agent import AgentConfig
    from demiflow.environment import OperatorEnvironment
    from demiflow.execution.operator_bindings.dataflow_model_factory import PromptFactory
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    _reject_record_store(monkeypatch)
    native_server.response = {'api_calls':[], 'response':{'result':'agent-ok'}}
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(operators=()), {}, 2)
    ds = data.from_items([{'item':'one'}]).map_agent('enrich', config=config,
        inputs={'payload':'item'}, output='answer')
    with monkeypatch.context() as m:
        def forbidden(*args, **kwargs):raise AssertionError('passive declaration constructed its factory')
        m.setattr(PromptFactory, '__new__', forbidden)
        spec = compile_kernel_spec(ds._plan.operations[-1], program_ref=None,bounds=PREFLIGHT_BOUNDS)
    assert spec.configuration['request_budgets'][0]['max_requests'] == 2
    with RunContext.start(tmp_path/'run') as run, _local_execution():
        assert ds.take_all(max_rows=10,max_bytes=1024**2) == [{'item':'one','answer':'agent-ok'}]
        _no_records(run,1)


@pytest.mark.parametrize('total,route_limit,run_limit,expected', [(2,3,10,2),(3,1,10,2),(3,3,1,1)])
def test_routed_native_original_three_budget_layers_without_records(tmp_path, routed_server, monkeypatch,
                                                                   total, route_limit, run_limit, expected):
    from test_runtime_v3_routed_prompt import _pipeline
    _reject_record_store(monkeypatch)
    with RunContext.start(tmp_path/'run',limits={'max_requests':run_limit}) as run, _local_execution():
        result = _pipeline([{'item':i,'route':name} for i,name in enumerate(['a','a','b'])],total=total,
            routes={'a':{'concurrency':1,'max_requests':route_limit},'b':{'concurrency':1,'max_requests':3}},
            concurrency=1).take_all(max_rows=10,max_bytes=1024**2)
        assert len(result) == 3
        assert len(routed_server.calls) == sum('answer' in row for row in result) == expected
        _no_records(run,expected)
        with run.journal._connection() as db:
            assert db.execute("SELECT sum(consumed) FROM runtime_budgets WHERE name LIKE 'requests%'").fetchone()[0] == 3*expected

from test_runtime_v3_routed_prompt import routed_server


def test_fixed_prechange_request_keys_and_canonical_body_are_unchanged():
    import json
    from pathlib import Path
    from demiflow.operator_llm.journal import RequestRecord, canonical, request_key
    old = json.loads((Path(__file__).parent/'fixtures/request_key_1981.json').read_text())
    assert old['commit'] == '1981f2948ae62822e3016e221928d16715195a5b'
    for case in old['cases']:
        value = json.loads(case['canonical_utf8'])
        assert canonical(value) == case['canonical_utf8']
        assert RequestRecord(value).request_key == case['key']
        assert request_key(value) == case['plain_key']
        if set(value) == {'protocol', 'model_contract', 'body'}:
            fast = RequestRecord._from_canonical_body(**value, encoded_body=canonical(value['body']).encode())
            assert fast.request_key == case['key']


@pytest.mark.parametrize('storage', ['offline_dir', 'offline_store'])
@pytest.mark.parametrize('disabled_records', [False, True])
def test_explicit_offline_pending_and_confirmed_input_never_create_native_log(tmp_path, monkeypatch, storage, disabled_records):
    from demiflow.data.api import DataAPI
    _reject_record_store(monkeypatch)
    options = ({storage:str(tmp_path/'external')} if storage == 'offline_dir' else
               {storage:{'path':str(tmp_path/'external.sqlite')}})
    if disabled_records:
        options['response_records'] = None
    def execute(index):
        with RunContext.start(tmp_path/f'run-{index}') as run, _local_execution():
            rows = DataAPI().from_items([{'item':'question'}]).map_prompt('enrich',
                config=parse_prompt_pack(PACK), inputs={'payload':'item'}, output='answer',
                call_output='call', error_output='error', max_requests=0, options=options
                ).take_all(max_rows=10,max_bytes=1024**2)
            assert run.journal.budget_consumed('requests') == 0
            with run.journal._connection() as db:
                assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
            return rows[0]
    pending = execute(0)
    assert pending['error']['type'] == 'PromptResponsePending'
    trace = pending['error']['call']
    if storage == 'offline_dir':
        from demiflow.operator_llm.offline import submit_response
        submit_response(trace['request_path'],trace['response_path'],{'result':'offline'},model='local-fixture')
    else:
        from demiflow.operator_llm.sqlite_offline import submit_response
        submit_response(None,trace['request_ref'],{'result':'offline'},model='local-fixture')
    first,replay = execute(1),execute(2)
    assert first['answer'] == replay['answer'] == 'offline'
    assert first['call']['request_sha256'] == replay['call']['request_sha256']
    assert first['call']['provider_called'] is replay['call']['provider_called'] is False


def test_codex_session_actual_child_closes_without_optional_record_store(tmp_path, app_server, resource, monkeypatch):
    from test_codex_agent import stream, events, assert_stopped
    _reject_record_store(monkeypatch)
    with RunContext.start(tmp_path/'run') as run, _local_execution():
        rows = stream(app_server,resource,tmp_path,journal=False,limit=1).take_all(max_rows=10,max_bytes=1024**2)
        row, = rows
        assert 'error' not in row, row
        assert row['answer'] == 'done' and row['call']['budget_unit'] == 'codex_session'
        assert len(row['call']['environment']['observations']) == 1
        _no_records(run,1)
    assert len([e for e in events(app_server) if e.get('received',{}).get('method') == 'turn/start']) == 1
    assert_stopped(app_server)

from test_codex_agent import app_server
from test_agentmap_async import resource


def test_fixed_driver_entry_admits_workspace_before_constructing_declarations(monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from demiflow.execution.operator_bindings import request_budgets, work
    values = [dict(route='r'*100,group_max_requests=5,max_requests=3,
                   http_error_retry={'statuses':list(range(400,600)),'max_retries':5,'backoff_s':[0]*5},image=False)]
    nodes = (SimpleNamespace(occurrence_id='o'*256,kernel=SimpleNamespace(configuration={'request_budgets':values})),)
    active, adopted = False, []
    original = request_budgets.RequestBudgetDeclaration
    def construct(*args, **kwargs):
        assert active
        return original(*args, **kwargs)
    monkeypatch.setattr(request_budgets,'RequestBudgetDeclaration',construct)
    @contextmanager
    def workspace(size):
        nonlocal active
        active = True
        try:
            yield None
        finally:
            active = False
    def bind(declarations):
        from demiflow.execution.contracts.control_memory import owned_control_memory
        assert active
        peak = 3*owned_control_memory(('scope',0,declarations),maximum=2**63-1)
        assert peak <= request_budgets.request_workspace_bound(nodes)
        adopted.append(declarations)
    work.bind_driver_services(nodes,action_id='action-1',limits={'max_requests':10},
        bind_request_budgets=bind,request_workspace=workspace)
    assert len(adopted) == 1 and not active
