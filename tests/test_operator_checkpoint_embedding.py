"""Original HTTP batch membership under independent local checkpoints."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import threading
import uuid

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_module_10_embedding_http import server
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_embedding_keeps_original_batches_and_partial_tail(
        tmp_path, monkeypatch, server, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent embedding requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
            'max_state_bytes': 2 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'max_requests': 8,
            'timeout_s': 60, 'checkpoint_unconfirmed_rows': 4,
            'checkpoint_unconfirmed_bytes': 16384},
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode=mode)) as run:
        rows = data.from_items([{'text': str(i)} for i in range(5)]).map_embeddings(
            model=server['model'], inputs={'text': 'text'}, batch_size=2,
            concurrency=2, max_requests=8,
            options={'trust_env': False, 'timeout_s': 30, 'max_request_bytes': 8192,
                     'max_response_bytes': 8192}).take_all(max_rows=10, max_bytes=1048576)
        assert sorted(row['text'] for row in rows) == ['0', '1', '2', '3', '4']
        assert all(sum(v*v for v in row['embedding']) == pytest.approx(1) for row in rows)
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
    assert sorted(len(body['input']) for body in server['bodies']) == [1, 2, 2]


@pytest.fixture
def batch_server():
    from demiflow.embeddings import EmbeddingModel
    release, calls, lock = threading.Event(), [], threading.Lock()
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            members = tuple(body['input'])
            seed = float(int(uuid.uuid4().hex[:8], 16))
            vectors = [[seed, 1., float(index) + 2.] for index in range(len(members))]
            with lock:
                calls.append((members, vectors))
            if '0' in members and not release.wait(50):
                self.send_error(500, 'independent completed batch never confirmed')
                return
            payload = json.dumps(dict(data=[dict(index=index, embedding=vector)
                for index, vector in reversed(list(enumerate(vectors)))])).encode()
            try:
                self.send_response(200)
                self.send_header('Content-Length', str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                pass
        def log_message(self, *args):
            pass
    http = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    worker = threading.Thread(target=http.serve_forever, daemon=True)
    worker.start()
    try:
        yield dict(model=EmbeddingModel('fixture', 'fixed-revision', 3,
            f'http://127.0.0.1:{http.server_port}/v1'), release=release, calls=calls)
    finally:
        release.set()
        http.shutdown()
        http.server_close()
        worker.join()


@pytest.mark.parametrize(('mode', 'workers'), [('thread', 3), ('process', 3), ('process', 1)])
def test_embedding_cold_restore_preserves_completed_vector_and_original_pending_batch(
        tmp_path, monkeypatch, batch_server, operator_store_capability, mode, workers):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    if workers == 1:
        from test_checkpoint_window_sdk import separated
        separated(monkeypatch, 'durable')
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent embedding recovery requested a cut or recompile')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    def pipeline():
        return data.from_items([{'text': str(i)} for i in range(5)]).map_embeddings(
            model=batch_server['model'], inputs={'text': 'text'}, batch_size=2,
            concurrency=2, max_requests=10,
            options={'trust_env': False, 'timeout_s': 55, 'max_request_bytes': 8192,
                     'max_response_bytes': 8192})
    original, saved = dataflow.DataflowExecution._pump_once, []
    def interrupt(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                "AND (json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_array_length(head,'$.inputs[0].completed')>0 "
                "AND json_array_length(head,'$.inputs[0].pending')>0 LIMIT 1").fetchone()
        if head:
            saved.append(json.loads(head[0]))
            batch_server['release'].set()
            raise RuntimeError('interrupt with independently confirmed embedding batch')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    try:
        with pytest.raises(RuntimeError, match='confirmed embedding batch') as interrupted:
            with RunContext.start(tmp_path / 'run', limits={
                    'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
                    'max_state_bytes': 2 << 20, 'max_control_bytes': 16 << 20,
                    'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'max_requests': 10,
                    'timeout_s': 60, 'checkpoint_unconfirmed_rows': 4,
                    'checkpoint_unconfirmed_bytes': 16384},
                    execution=ExecutionConfig(workers=workers, partitions=1, worker_mode=mode)) as run:
                reference = run.ref
                pipeline().take_all(max_rows=10, max_bytes=1048576)
    finally:
        batch_server['release'].set()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    assert len(saved) == 1
    pending = {i for start, end in saved[0]['inputs'][0]['pending'] for i in range(start, end)}
    assert pending in ({0, 1}, {0, 1, 4})  # The original tail may already be buffered.
    confirmed = {str(i) for start, end in saved[0]['inputs'][0]['completed'] for i in range(start, end)}
    assert confirmed == {'2', '3'}
    originals = {member: vector for members, vectors in batch_server['calls']
                 for member, vector in zip(members, vectors) if member in confirmed}
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference,
            execution=ExecutionConfig(workers=workers, partitions=1, worker_mode=mode)):
        rows = pipeline().take_all(max_rows=10, max_bytes=1048576)
    assert sorted(row['text'] for row in rows) == ['0', '1', '2', '3', '4']
    for member, vector in originals.items():
        assert sum(member in members for members, _ in batch_server['calls']) == 1
        scale = math.sqrt(sum(v*v for v in vector))
        actual = next(row['embedding'] for row in rows if row['text'] == member)
        assert actual == pytest.approx([v / scale for v in vector])
    assert all(members in (('0', '1'), ('2', '3'), ('4',)) for members, _ in batch_server['calls'])
