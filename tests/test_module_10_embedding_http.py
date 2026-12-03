"""Original loopback embedding fixture, independent of retired executor helpers."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
import pytest
from demiflow.embeddings import EmbeddingModel

@pytest.fixture
def server():
    state = dict(bodies=[], active=0, peak=0, delay=0, status=200, response=None)
    lock = threading.Lock()
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            with lock:
                state['bodies'].append(body)
                state['active'] += 1
                state['peak'] = max(state['peak'], state['active'])
            try:
                if state.get('on_request'):
                    state['on_request']()
                time.sleep(state['delay'])
                values = body.get('input', body.get('messages'))
                response = dict(model='fixture', data=[dict(index=i, embedding=[3., 4., float(i)])
                                for i in reversed(range(len(values)))], usage={'prompt_tokens': 7})
                if state['response']:
                    response = state['response'](response)
                self.send_response(state['status'])
                self.end_headers()
                self.wfile.write(json.dumps(response).encode())
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                with lock:
                    state['active'] -= 1
        def log_message(self, *args):
            pass
    http = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    worker = threading.Thread(target=http.serve_forever, daemon=True)
    worker.start()
    state['model'] = EmbeddingModel('fixture', 'fixed-revision', 3,
                                    f'http://127.0.0.1:{http.server_port}/v1')
    yield state
    http.shutdown()
    http.server_close()
    worker.join()

