"""Public Dataset -> real worker -> native driver journal -> loopback HTTP."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack

PACK = '''
schema_version: demiflow_prompt_pack_v2
prompts:
  enrich:
    version: v1
    model:
      name: local-fixture
      transport: openai_compatible
      base_url_env: DF_V3_NATIVE_TEST_URL
      api_key_env: DF_V3_NATIVE_TEST_KEY
    schema_retries: 0
    response_schema:
      type: object
      additionalProperties: false
      required: [result]
      properties:
        result: {type: string}
    template: '{{ payload | json }}'
'''


@pytest.fixture
def native_server(monkeypatch):
    class Requests(list):
        barrier = None
        response = None
    requests = Requests()
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            requests.append(request)
            if requests.barrier is not None:
                requests.barrier.wait(timeout=5)
            if '__drop_response__' in json.dumps(request):
                # Provider accepted the request, but no complete response can be
                # confirmed. An attempt must never turn this into a cache miss.
                self.close_connection = True
                return
            response = {'choices': [{'message': {'content': '{"result":"ok"}'}}],
                        'usage': {'prompt_tokens': 3, 'completion_tokens': 1}}
            if self.path.endswith('/embeddings'):
                response = {'data': [{'index': i, 'embedding': [1., 0., 0.]}
                                     for i in range(len(request['input']))], 'usage': {'prompt_tokens': 1}}
            if requests.response is not None:
                response['choices'][0]['message']['content'] = json.dumps(requests.response)
            encoded = json.dumps(response).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv('DF_V3_NATIVE_TEST_URL', f'http://127.0.0.1:{server.server_port}/v1')
    monkeypatch.setenv('DF_V3_NATIVE_TEST_KEY', 'local-test')
    try:
        yield requests
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize('asynchronous', [False, True])
def test_prompt_worker_native_journal_and_replay(tmp_path, native_server, asynchronous):
    def pipeline():
        dataset = data.from_items([{'item': 'a'}, {'item': 'b'}])
        method = dataset.map_prompt if asynchronous else dataset.map_prompt
        options = {'concurrency': 1, 'request_policy': {'initial_concurrency': 1, 'max_concurrency': 1}} if asynchronous else {}
        return method('enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'},
                      output='answer', max_requests=2, **options)
    class Interrupted(Exception):
        pass
    expected = [{'item': 'a', 'answer': 'ok'}, {'item': 'b', 'answer': 'ok'}]
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run') as run, _local_execution():
            ref = run.ref
            assert pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3) == expected
            assert len(native_server) == 2
            assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
            with run.journal._connection() as db:
                assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone()[0] == 2
                assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 2
            raise Interrupted()
    with RunContext.resume(ref), _local_execution():
        assert pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3) == expected
    assert len(native_server) == 2


def test_embedding_worker_native_journal(tmp_path, native_server):
    from demiflow.embeddings import EmbeddingModel
    model = EmbeddingModel('fixture', 'v1', 3, os.environ['DF_V3_NATIVE_TEST_URL'])
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        result = data.from_items([{'text': 'a'}, {'text': 'b'}]).map_embeddings(
            model=model, inputs={'text': 'text'}, batch_size=2, concurrency=1,
            max_requests=1).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert [row['embedding'] for row in result] == [[1., 0., 0.], [1., 0., 0.]]
        assert len(native_server) == 1
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone()[0] == 1
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 1


def test_prompt_run_budget_is_atomic_before_second_http(tmp_path, native_server):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.operator_llm.errors import PromptBudgetExceededError
    with pytest.raises(RecoveryContractError, match='unconfirmed'), \
            RunContext.start(tmp_path / 'run', limits={'max_requests': 1}) as run, _local_execution():
        with pytest.raises(PromptBudgetExceededError, match='Operator LLM request budget exhausted'):
            data.from_items([{'item': 'a'}, {'item': 'b'}]).map_prompt(
                'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'},
                output='answer', max_requests=2).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert len(native_server) == 1
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM calls').fetchone()[0] == 1
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 1
        assert not run.journal.execution_commits('action-1')


def test_prompt_partial_checkpoint_resume_does_not_resend(tmp_path, native_server, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    class Interrupted(Exception):
        pass
    def pipeline():
        return data.from_items([{'item': str(i)} for i in range(8)]).map_prompt(
            'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'},
            output='answer', concurrency=1, max_requests=8,
            options={'max_response_bytes': 65536, 'max_event_bytes': 65536})
    resume = DataflowExecution._resume_workers
    advance = DataflowExecution._advance_after_publication
    def keep_paused(execution, *, publishing=False):
        # Exercise a known cut, with the next paid request still unadmitted.
        if not publishing:
            resume(execution)
    def interrupt(execution, image):
        if not image.cut.final:
            raise Interrupted()
        return advance(execution, image)
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2}) as run, _local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_resume_workers', keep_paused)
                patch.setattr(DataflowExecution, '_advance_after_publication', interrupt)
                pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert 0 < len(native_server) < 8
    with run.journal._connection() as db:
        assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NULL').fetchone() == (0,)
    with RunContext.resume(ref) as run, _local_execution():
        assert pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'item': str(i), 'answer': 'ok'} for i in range(8)]
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone()[0] == 8
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 8
    assert len(native_server) == 8


def test_unknown_model_request_blocks_resume_before_new_http(tmp_path, native_server):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.operator_llm.journal import UncertainPromptCall
    def pipeline():
        return data.from_items([{'item': 'a'}, {'item': '__drop_response__'}]).map_prompt(
            'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'},
            output='answer', concurrency=1, max_requests=2,
            options={'max_response_bytes': 65536, 'max_event_bytes': 65536})
    with pytest.raises(DataflowError):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 1}) as run, _local_execution():
            ref = run.ref
            pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(native_server) == 2


    with run.journal._connection() as db:
        row = db.execute('SELECT error_json FROM calls WHERE response_json IS NULL').fetchone()
        assert row is not None
        failure = json.loads(row[0])
        assert failure['type'] == 'RemoteProtocolError'
        assert failure['call'].get('request_sent') is not False
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 2
    with pytest.raises(UncertainPromptCall):
        with RunContext.resume(ref), _local_execution():
            pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(native_server) == 2


def test_shared_union_preserves_native_invocation_multiplicity(tmp_path, native_server):
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        shared = data.from_items([{'item': 'a'}])
        result = shared.union(shared).map_prompt('enrich', config=parse_prompt_pack(PACK),
            inputs={'payload': 'item'}, output='answer', max_requests=2).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert result == [{'item': 'a', 'answer': 'ok'}, {'item': 'a', 'answer': 'ok'}]
        assert len(native_server) == 2
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone()[0] == 2


def test_native_prompt_requests_overlap_with_one_budget_authority(tmp_path, native_server):
    native_server.barrier = threading.Barrier(3)
    with RunContext.start(tmp_path / 'concurrent', limits={'max_requests': 6}) as run, _local_execution():
        rows = data.from_items([{'item': str(i)} for i in range(6)]).map_prompt(
            'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'},
            output='answer', max_requests=6, concurrency=3).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert len(rows) == 6 and sorted(r['item'] for r in rows) == [str(i) for i in range(6)]
        assert run.journal.budget_consumed('requests') == 6
    assert len(native_server) == 6


def test_native_agent_final_turn_runs_in_same_journal(tmp_path, native_server):
    from demiflow.agent import AgentConfig
    from demiflow.environment import OperatorEnvironment
    from demiflow.operator_llm.flow_contract import prompt_facts
    native_server.response = {'api_calls': [], 'response': {'result': 'agent-ok'}}
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(operators=()), {}, 2)
    with RunContext.start(tmp_path / 'agent') as run, _local_execution():
        ds = data.from_items([{'item': 'one'}]).map_agent('enrich', config=config,
            inputs={'payload': 'item'}, output='answer')
        with pytest.raises(ValueError, match='copies differ'):
            prompt_facts(ds._stages[-1])
        rows = ds.take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert rows == [{'item': 'one', 'answer': 'agent-ok'}]
        assert run.journal.budget_consumed('requests') == 1
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert len(native_server) == 1
