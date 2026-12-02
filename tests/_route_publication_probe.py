"""Finite test observation at the real producer, without another transport reader."""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path
from unittest.mock import patch


def install(directory):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.contracts.dataflow import thaw_record_value
    from demiflow.execution.contracts.transport import transfer_from_document
    original_publish, original_send = WorkerGraphRunner._publish, WorkerGraphRunner._send
    current = ContextVar('test_original_published_record', default=None)

    def publish(runner, record, **kwargs):
        token = current.set(record)
        try:
            return original_publish(runner, record, **kwargs)
        finally:
            current.reset(token)

    def send(runner, kind, payload=None, ref=None):
        if kind == 'data':
            record = current.get()
            assert record is not None, 'data observation must come from its actual producer invocation'
            block = transfer_from_document(payload['block'])
            assert block.row_count == 1 and block.encoded_bytes == record.encoded_bytes
            assert payload['first_route_sequence'] == payload['last_route_sequence']
            fact = dict(pid=os.getpid(), payload=payload, record_id=record.record_id,
                        sequence=record.sequence, encoded_bytes=record.encoded_bytes,
                        row=thaw_record_value(record.inline))
            if record.block_partition is not None:
                from dataclasses import asdict
                fact['block_partition'] = asdict(record.block_partition)
            raw = json.dumps(fact).encode()
            assert len(raw) < 4096, 'finite fixture observation exceeds its declared byte bound'
            # This records already-owned input to the real sender. It does not
            # fetch the peer, acquire a lease, acknowledge, or mutate the block.
            target = Path(directory) / (str(os.getpid())+'-'+payload['delivery_id']+'.json')
            with target.open('xb') as stream:
                stream.write(raw)
        return original_send(runner, kind, payload, ref)

    WorkerGraphRunner._publish, WorkerGraphRunner._send = publish, send
    return original_publish, original_send


@contextmanager
def observe_publications(root):
    root = Path(root)
    root.mkdir()
    startup = root / 'startup'
    startup.mkdir()
    (startup/'sitecustomize.py').write_text(
        'from _route_publication_probe import install\ninstall('+repr(str(root))+')\n')
    tests = Path(__file__).resolve().parent
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    original_publish, original_send = install(root)
    try:
        with patch.dict(os.environ, {'PYTHONPATH':os.pathsep.join((str(startup),str(tests.parent),
                str(tests),os.environ.get('PYTHONPATH','')))}):
            yield root
    finally:
        WorkerGraphRunner._publish, WorkerGraphRunner._send = original_publish, original_send
        assert len(tuple(root.glob('*.json'))) <= 4096


def actual_row_event(event):
    """Project observed row facts separately from the unchanged wire envelope."""
    return {**event['payload'], 'record_id':event['record_id'], 'sequence':event['sequence'],
            'route_sequence':event['payload']['first_route_sequence']}
