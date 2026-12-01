"""Optional pending-image limits do not narrow otherwise legal business rows."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from demiflow import data
from demiflow.embeddings import EmbeddingModel
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext


def test_legal_wide_input_declines_pending_capture_then_finishes_under_same_limits(tmp_path, monkeypatch):
    requests, refusals, plans = [], [], []
    entered, release = threading.Event(), threading.Event()
    payload = 'x' * (1024 * 1024)
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers['Content-Length'])
            assert 0 < length < 2 * 1024 * 1024
            body = json.loads(self.rfile.read(length))
            requests.append(body)
            entered.set()
            assert release.wait(15), 'actual wide pending image was not refused'
            raw = json.dumps({'data': [{'index': 0, 'embedding': [1., 0., 0.]}]}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        def log_message(self, *_):
            pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    original = OperatorKernel.snapshot
    def snapshot(kernel, **kwargs):
        try:
            return original(kernel, **kwargs)
        except DataflowError as error:
            if (error.code == 'CAPACITY_PENDING' and kernel.pending_calls
                    and kwargs.get('capture_bytes') is not None and entered.is_set()):
                refusals.append((kwargs['capture_bytes'], kernel._services.bounds.max_row_bytes))
                release.set()
            raise
    monkeypatch.setattr(OperatorKernel, 'snapshot', snapshot)
    prepare = DataflowExecution.prepare
    def inspect(execution):
        result = prepare(execution)
        plans.append(execution._physical)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', inspect)
    try:
        with RunContext.start(tmp_path/'run', limits={'timeout_s': 25, 'max_requests': 1,
                'checkpoint_rows': 64, 'checkpoint_interval_ms': 100}) as run, local_execution(workers=4, worker_mode='thread'):
            rows = data.from_items([{'text': payload}]).map_embeddings(
                model=EmbeddingModel('fixture', 'v1', 3, f'http://127.0.0.1:{server.server_port}/v1'),
                inputs={'text': 'text'}, batch_size=8, concurrency=2, max_requests=1
            ).take_all(max_rows=128, max_bytes=4*1024*1024)
            assert rows == [{'text': payload, 'embedding': [1., 0., 0.]}]
            assert run.journal.budget_consumed('requests') == 1
            commits = run.journal.execution_commits('action-1')
            assert commits and all(item['status'] == 'acked' for item in commits)
        assert refusals and all(capture < len(payload) < row for capture, row in refusals)
        assert plans[0].checkpoint_storage_bytes is not None
        assert len(requests) == 1 and requests[0]['input'] == [payload]
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join(3)
        assert not thread.is_alive()
