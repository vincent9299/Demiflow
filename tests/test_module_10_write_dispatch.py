"""Public whole and fixed-batch writes use the same original publication port."""
import sqlite3

from demiflow import data
from demiflow.collect import DocumentLibraryTarget, ReadDocumentReceipt
from demiflow.collect.document_library import DocumentLibrary
from demiflow.data.datasink import FileWriteTarget
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext


def observe(monkeypatch):
    from demiflow.execution.outputs import write_operator
    original, calls = write_operator.submit_write, []
    def submit(spec, source, *, services, ordinal, finish=False, selected=None, selection_state=None):
        calls.append((spec.configuration['commit_scope'], ordinal, finish))
        return original(spec, source, services=services, ordinal=ordinal,
                        finish=finish, selected=selected, selection_state=selection_state)
    monkeypatch.setattr(write_operator, 'submit_write', submit)
    def retired(*args, **kwargs):
        raise AssertionError('The retired batch dispatcher was called')
    monkeypatch.setattr(write_operator, 'submit_write_batch', retired, raising=False)
    return calls


def test_fixed_business_batches_and_tail_publish_before_receipt_projection(tmp_path, monkeypatch):
    calls = observe(monkeypatch)
    target = DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index.sqlite', tmp_path / 'objects'),
        'request', batch_rows=2, max_bytes=4096, max_document_bytes=4096,
        max_receipt_bytes=2048, index_cache_mb=1)
    rows = [dict(id=i, request=dict(format='text', text=str(i), source=dict(
        url='https://example.test/' + str(i), final_url='https://example.test/' + str(i),
        title=str(i), retrieved_at='2026-01-01T00:00:00Z'))) for i in range(3)]
    with RunContext.start(tmp_path / 'run', limits=dict(memory_bytes=256 * 1024**2,
            max_row_bytes=8192, max_batch_bytes=65536), execution=ExecutionConfig(worker_mode='thread', batch_rows=1)):
        actual = (data.from_items(rows).write(target, mode='append', output_ref='receipt_ref')
                  .map(ReadDocumentReceipt(column='receipt_ref', output='receipt', max_receipt_bytes=2048))
                  .take_all(max_rows=3, max_bytes=256 * 1024))
    assert [row['id'] for row in actual] == [0, 1, 2]
    assert all(row['receipt']['status'] == 'ok' for row in actual)
    assert [row['receipt_ref']['index'] for row in actual] == [0, 1, 0]
    assert calls == [('batch', 0, False), ('batch', 1, False), ('batch', 2, True)]
    with sqlite3.connect(target.library.index_path) as database:
        assert database.execute('SELECT count(*) FROM documents').fetchone()[0] == 3


def test_whole_write_passes_its_original_complete_seal_once(tmp_path, monkeypatch):
    import json
    calls = observe(monkeypatch)
    rows = [{'id': 0}, {'id': 1}]
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')):
        actual = data.from_items(rows).write(FileWriteTarget('json', str(tmp_path / 'output')),
            mode='create').take_all(max_rows=2, max_bytes=65536)
    assert actual == rows
    assert calls == [('whole', 0, False)]
    assert [json.loads(line) for line in (tmp_path / 'output').read_text().splitlines()] == rows
