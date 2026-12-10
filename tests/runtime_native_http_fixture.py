"""Loopback native request fixture, independent of retired execution adapters."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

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
