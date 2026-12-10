"""Original Agent calls drain locally and retain their confirmed answers."""
import json
import re
import uuid

import pytest

from demiflow import data
from demiflow.agent import AgentConfig
from demiflow.environment import OperatorEnvironment
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_map_prompt_async import PACK, server
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize(('mode', 'concurrency'), [('thread', 1), ('process', 1), ('thread', 2), ('thread', 9)])
def test_agent_confirmed_answers_survive_cold_resume_without_repeating_calls(
        tmp_path, monkeypatch, server, operator_store_capability, mode, concurrency):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    from demiflow.execution.worker import operator_plan
    original_limits = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return original_limits(*args, **{**kwargs, 'output_rows': 1})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Agent requested a common checkpoint cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    calls, selected = [], []
    def respond(body, index):
        content = next(message['content'] for message in body['messages'] if message['role'] == 'user')
        item = json.loads(re.search(r'<item>(.*?)</item>', content).group(1))
        answer = uuid.uuid4().hex
        calls.append((item, answer))
        return {'api_calls': [], 'response': {'result': answer}}
    server['respond'] = respond
    pack = PACK.replace('{{ payload | json }}', '<item>{{ payload | json }}</item>')
    config = AgentConfig(parse_prompt_pack(pack), OperatorEnvironment(operators=()),
                         {'max_response_bytes': 4096, 'max_event_bytes': 4096}, 16)
    def pipeline():
        return data.from_items([{'item': i // 2} for i in range(12)]).map_agent('enrich', config=config,
            inputs={'payload': 'item'}, output='answer', concurrency=concurrency)
    def interrupt(owner, heads, capacity):
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'agent']
        kernel = next(node.kernel for node in owner._graph.nodes if node.occurrence_id == occurrence)
        fact = kernel.configuration['execution_contract']['pending_image']
        assert fact['input_rows'] == fact['output_rows'] == 1 and not fact['snapshot_pending']
        assert kernel.effect == 'unknown_replay_forbidden'
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            if (head['candidate']['unit']['occurrence_id'] == occurrence
                    and head['completion'] is not None and any(item['completed'] for item in head['inputs'])):
                assert all(not item['pending'] for item in head['inputs'])
                selected.append(head)
                raise RuntimeError('interrupt after confirmed Agent answer')
        raise AssertionError('Agent has no final confirmed result before publication')
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='confirmed Agent answer'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': (384 if concurrency > 8 else 256) << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 120,
                'max_requests': 16, 'checkpoint_unconfirmed_rows': 1,
                'checkpoint_unconfirmed_bytes': 4096}, execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(operator_execution, '_publish', interrupt)
                pipeline().take_all(max_rows=12, max_bytes=65536)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    confirmed = {index for item in selected[0]['inputs'] for start, end in item['completed']
                 for index in range(start, end)}
    assert len(confirmed) == len(calls) == 12
    answers = sorted(calls)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution) as resumed:
        rows = pipeline().take_all(max_rows=12, max_bytes=65536)
        assert sorted(row['item'] for row in rows) == [i // 2 for i in range(12)]
        assert len(server['requests']) == resumed.journal.budget_consumed('requests') == 12
        with resumed.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
    assert sorted(calls) == answers
    assert sorted((row['item'], row['answer']) for row in rows) == answers


def test_drained_agent_declaration_cannot_authorize_pending_call_capture():
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(operators=()), {}, 2)
    ds = data.from_items([{'item': 0}]).map_agent('enrich', config=config,
        inputs={'payload': 'item'}, output='answer')
    spec = compile_kernel_spec(ds._plan.operations[-1], program_ref=None, bounds=PREFLIGHT_BOUNDS)
    configuration = thaw_json(spec.configuration)
    configuration['execution_contract']['pending_image']['snapshot_pending'] = True
    with pytest.raises(DataflowError, match='pending invocation image'):
        replace(spec, configuration=configuration)


def test_agent_quota_intent_requires_the_new_sealed_declaration():
    from dataclasses import replace
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.operator_bindings.request_budgets import bind_request_budgets
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(operators=()), {}, 2)
    ds = data.from_items([{'item': 0}]).map_agent('enrich', config=config,
        inputs={'payload': 'item'}, output='answer')
    spec = compile_kernel_spec(ds._plan.operations[-1], program_ref=None, bounds=PREFLIGHT_BOUNDS)
    previous = thaw_json(spec.configuration)
    previous['execution_contract'].pop('pending_image')
    bound = []
    for kernel in (spec, replace(spec, configuration=previous)):
        bind_request_budgets((SimpleNamespace(occurrence_id='a' * 64, kernel=kernel),),
            action_id='action-1', limits={'max_requests': 2}, bind=bound.append)
    current, historical = (value['a' * 64][0] for value in bound)
    assert current.replay_forbidden and not historical.replay_forbidden
    assert replace(current, replay_forbidden=False).fingerprint() == historical.fingerprint()


def test_agent_take_retires_existing_calls_before_finishing(tmp_path, monkeypatch, server, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Agent stop requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    server['respond'] = lambda body, index: {'api_calls': [], 'response': {'result': 'ok'}}
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(operators=()),
        {'max_response_bytes': 4096, 'max_event_bytes': 4096}, 100)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 60,
            'max_requests': 100, 'checkpoint_unconfirmed_rows': 1,
            'checkpoint_unconfirmed_bytes': 4096},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        rows = data.range(100).map_agent('enrich', config=config, inputs={'payload': 'id'},
            output='answer', concurrency=2).take(1)
        assert len(rows) == 1 and rows[0]['answer'] == 'ok'
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert server['active'] == 0 and 0 < len(server['requests']) < 100


def test_agent_unknown_response_does_not_authorize_another_request(
        tmp_path, monkeypatch, operator_store_capability):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    requests = []
    class DropResponse(BaseHTTPRequestHandler):
        def do_POST(self):
            requests.append(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
            self.close_connection = True  # Real accepted request, no response.
        def log_message(self, *args):
            pass
    http = ThreadingHTTPServer(('127.0.0.1', 0), DropResponse)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv('TEST_PROMPT_URL', f'http://127.0.0.1:{http.server_port}/v1')
    monkeypatch.setenv('TEST_PROMPT_KEY', 'test')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(operators=()),
        {'max_response_bytes': 4096, 'max_event_bytes': 4096}, 4)
    def pipeline():
        return data.from_items([{'item': 0}]).map_agent('enrich', config=config,
            inputs={'payload': 'item'}, output='answer').take_all(max_rows=1, max_bytes=65536)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    try:
        with pytest.raises(DataflowError, match='disconnected'):
            with RunContext.start(tmp_path / 'run', limits={
                    'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
                    'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                    'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 60,
                    'max_requests': 4, 'checkpoint_unconfirmed_rows': 1,
                    'checkpoint_unconfirmed_bytes': 4096}, execution=execution) as run:
                reference = run.ref
                pipeline()
        finalizer = getattr(run, '_drain_finalizer', None)
        if finalizer is not None:
            finalizer.join(10)
            assert not finalizer.is_alive()
        assert len(requests) == 1 and run._lease is None
        with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY.*no complete independent result'):
            with RunContext.resume(reference, execution=execution):
                pipeline()
        assert len(requests) == 1
    finally:
        http.shutdown(); http.server_close(); thread.join()
