"""Original downloaded bytes and receipts survive independent cold recovery."""
import hashlib
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, HttpSource
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.objects import ObjectRef
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize(('mode', 'layout', 'independent'), [
    ('thread', 'bytes', True), ('process', 'reference', True), ('thread', 'reference', False),
])
def test_fetch_confirmed_material_replays_without_another_download(
        tmp_path, monkeypatch, operator_store_capability, mode, layout, independent):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    calls = {}
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = uuid.uuid4().bytes
            calls.setdefault(self.path, []).append(body)
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    def forbidden(*args, **kwargs):
        raise AssertionError('Fetch requested a common checkpoint cut or recompiled history')
    if independent:
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
        monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
        monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    else:
        from _checkpoint_protocol_fixtures import select_legacy_checkpoint
        select_legacy_checkpoint(monkeypatch)
    policy = FetchPolicy(max_object_bytes=1024, max_receipt_bytes=4096,
        http=HttpSource(allow_private=True))
    def pipeline():
        return data.from_items([{'id': i, 'request': f'http://127.0.0.1:{server.server_port}/{i}'}
            for i in range(3)]).map_fetch(policy=policy, layout=layout, max_bytes=1024,
                concurrency=2).take_all(max_rows=3, max_bytes=1 << 20)
    def interrupt(execution, heads, capacity):
        raise RuntimeError('interrupt after independently confirmed download')
    commit = DataflowCheckpointCoordinator.commit
    def interrupt_old(coordinator, *args, **kwargs):
        image = commit(coordinator, *args, **kwargs)
        if image.cut.final:
            raise RuntimeError('interrupt after old confirmed download')
        return image
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    try:
        with pytest.raises(RuntimeError, match='confirmed download'):
            with RunContext.start(tmp_path / 'run', limits={
                    'memory_bytes': 1536 << 20, 'max_scratch_bytes': 512 << 20,
                    'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                    'max_row_bytes': 65536, 'max_batch_bytes': 131072, 'max_requests': 4,
                    'timeout_s': 90, 'checkpoint_unconfirmed_rows': 1,
                    'checkpoint_unconfirmed_bytes': 65536}, execution=execution) as run:
                reference = run.ref
                with monkeypatch.context() as patch:
                    if independent:
                        patch.setattr(operator_execution, '_publish', interrupt)
                    else:
                        patch.setattr(DataflowCheckpointCoordinator, 'commit', interrupt_old)
                    pipeline()
        finalizer = getattr(run, '_drain_finalizer', None)
        if finalizer is not None:
            finalizer.join(10)
            assert not finalizer.is_alive()
        assert run._lease is None and all(len(values) == 1 for values in calls.values())
        assert len(calls) == 3
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
        with RunContext.resume(reference, execution=execution) as resumed:
            rows = pipeline()
            assert sorted(row['id'] for row in rows) == list(range(3))
            for row in rows:
                expected, = calls['/' + str(row['id'])]
                receipt = row['result']
                assert receipt['status'] == 'ok'
                actual = (receipt['body'] if layout == 'bytes' else
                    ObjectRef(**receipt['raw_ref']).read(max_bytes=1024))
                assert actual == expected
                assert receipt['size_bytes'] == len(expected)
                if layout == 'reference':
                    assert receipt['raw_ref']['sha256'] == hashlib.sha256(expected).hexdigest()
            assert resumed.journal.budget_consumed('requests') == 3
            assert resumed.journal.execution_commits('action-1')[-1]['status'] == 'acked'
        assert all(len(values) == 1 for values in calls.values())
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
