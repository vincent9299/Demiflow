"""Explicit table errors preserve failed rows and heterogeneous nested receipts."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.operator_llm import parse_prompt_pack, prompt_error_for_table, prompt_error_type


def table_row(row):
    return {**row, 'label': row.get('label'),
            'error': prompt_error_for_table(row.get('error'))}


@pytest.mark.parametrize('call', [None, {}, {'http_status': 400, 'request_sent': True},
    {'attempts': [{'usage': {'completion_tokens': 3}}, {'timeout_phase': 'read_idle'}],
     'offline_metadata': {'custom': ['保留', 2, None]}}])
def test_error_projection_keeps_all_original_receipt_facts(call):
    error = {'category': 'validation', 'type': 'PromptSchemaValidationError', 'detail': '原错误', 'call': call}
    before = json.dumps(error, ensure_ascii=False)
    value = prompt_error_for_table(error)
    restored = json.loads(value['call_json']) if value['call_json'] is not None else None
    assert restored == call and json.dumps(error, ensure_ascii=False) == before
    assert pa.array([None, value], type=prompt_error_type()).to_pylist() == [None, value]


def test_error_projection_refuses_unknown_fields_and_limits_before_encoding():
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(TypeError, match='Expected a prompt error'):
        prompt_error_for_table({'detail': 'kept', 'unknown': 'must not be dropped'})
    with pytest.raises(RecoveryContractError):
        prompt_error_for_table({'detail': 'x' * 2000}, max_bytes=64)
    assert prompt_error_for_table(None) is None
    assert prompt_error_for_table('invalid image')['detail'] == 'invalid image'


@pytest.mark.parametrize('mode,failed_ids', [('thread', (1,)), ('process', (0, 2)),
                                           ('thread', ()), ('thread', (0, 1, 2))])
def test_prompt_success_and_failure_rows_write_and_read_with_one_schema(tmp_path, monkeypatch, mode, failed_ids):
    monkeypatch.setenv("DEMIFLOW_TABLE_TEST_KEY", "local-stub-only")
    requests = []
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            item = int(body['messages'][-1]['content'])
            requests.append(item)
            answer = {'wrong': True} if item in failed_ids else {'label': 'ok'}
            value = json.dumps({'choices': [{'message': {'content': json.dumps(answer)}}],
                               'usage': {'prompt_tokens': 3, 'completion_tokens': 1}}).encode()
            self.send_response(200); self.send_header('Content-Length', str(len(value)))
            self.end_headers(); self.wfile.write(value)
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        pack = parse_prompt_pack(json.dumps({'schema_version': 'demiflow_prompt_pack_v2', 'prompts': {
            'label': {'version': 'v1', 'model': {'name': 'local-stub', 'transport': 'openai_compatible', 'api_key_env': 'DEMIFLOW_TABLE_TEST_KEY',
                'base_url': f'http://127.0.0.1:{server.server_port}/v1'}, 'schema_retries': 0,
                'response_schema': {'type': 'object', 'required': ['label'],
                                    'properties': {'label': {'type': 'string'}}, 'additionalProperties': False},
                'template': '{{ id }}'}}}))
        flow = data.from_items([{'id': i} for i in range(3)]).map_prompt(
            'label', config=pack, inputs={'id': 'id'}, output='label', error_output='error',
            concurrency=2, max_requests=3,
            options={'trust_env': False, 'max_response_bytes': 4096, 'max_request_bytes': 4096, 'max_event_bytes': 4096})
        if mode == 'process':
            flow = flow.join(data.from_items([{'id': i} for i in range(3)]), on='id', how='left')
        schema = pa.schema([('id', pa.int64()), ('label', pa.string()), ('error', prompt_error_type())])
        target = str(tmp_path/'rows.lance')
        flow.map(table_row).write_lance(target, mode='create', schema=schema).run(
            directory=tmp_path/'run', execution=ExecutionConfig(worker_mode=mode, workers=4, partitions=1))
        rows = sorted(data.read_lance(target).take_all(max_rows=3, max_bytes=1 << 20), key=lambda r:r['id'])
        assert sorted(requests) == [0, 1, 2]
        assert [r['id'] for r in rows] == [0, 1, 2]
        for row in rows:
            if row['id'] in failed_ids:
                assert row['label'] is None and row['error']['category']
                assert isinstance(json.loads(row['error']['call_json']), dict)
            else:
                assert row['label'] == 'ok' and row['error'] is None
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=5)
