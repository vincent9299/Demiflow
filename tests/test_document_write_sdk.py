"""Document targets use the public WriteOp and ordinary map contract."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from pathlib import Path
import sqlite3

import pytest

from demiflow import data
from demiflow.collect import DocumentLibraryTarget, ReadDocumentReceipt
from demiflow.collect.document_library import DocumentLibrary
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from test_document_write_target import text_request

LIMITS = dict(memory_bytes=256*1024**2, max_row_bytes=8192, max_batch_bytes=65536)


def declaration(tmp_path, *, batch_rows=2):
    return DocumentLibraryTarget(DocumentLibrary(tmp_path/'library/index.sqlite', tmp_path/'library/objects'),
        'request', batch_rows=batch_rows, max_bytes=4096, max_document_bytes=4096,
        max_receipt_bytes=2048, index_cache_mb=1)


def even(row):
    return row['id'] % 2 == 0


def pipeline(target, *, predicate=None, rows=5):
    inputs = [dict(id=index, request=text_request('document ' + str(index))) for index in range(rows)]
    return (data.from_items(inputs).write(target, mode='write', commit_scope='batch',
        when=predicate, output_ref='receipt_ref')
        .map(ReadDocumentReceipt(column='receipt_ref', output='receipt', max_receipt_bytes=2048)))


def test_actual_fixed_batches_tail_selection_and_original_rows(tmp_path, monkeypatch):
    from demiflow.execution.outputs.write_batches import GraphWriteBatches
    original, seen = GraphWriteBatches.request, []
    def observed(self, command, body, ref):
        batch = self._input(body, ref)
        if not batch['finish']:
            seen.append((batch['rows'], batch['selected']))
        return original(self, command, body, ref)
    monkeypatch.setattr(GraphWriteBatches, 'request', observed)
    target = declaration(tmp_path)
    with RunContext.start(tmp_path/'run', limits=LIMITS), _local_execution(workers=4, worker_mode='thread', batch_rows=1):
        result = pipeline(target, predicate=even).take_all(max_rows=5, max_bytes=65536)
    assert seen == [(2, [0]), (2, [0]), (1, [0])]  # Runtime batch_rows=1 did not regroup the business batch.
    assert [row['id'] for row in result] == list(range(5))
    for row in result:
        if row['id'] % 2 == 0:
            assert row['receipt']['status'] == 'ok'
            assert row['receipt_ref']['index'] == 0 and row['receipt_ref']['rows'] == 1
        else:
            assert row.get('receipt_ref') is None and row.get('receipt') is None
    with sqlite3.connect(target.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 3


def test_whole_and_self_asserted_material_capabilities_reject_before_opening_sources(tmp_path):
    from demiflow.data.datasink import Datasink
    from demiflow.execution.outputs.sinks import describe_target
    target = declaration(tmp_path)
    with pytest.raises(DataflowError, match='fixed batch'):
        describe_target(target, mode='write', commit_scope='whole')
    class Claimed(Datasink):
        fixed_input_batch_rows = 2
        output_ref = True
        reference_kind = 'material'
        def recovery_identity(self): return {'test': True}
        def write(self, blocks, context): raise AssertionError('must remain passive')
    with pytest.raises(DataflowError, match='not supported'):
        describe_target(Claimed(), mode='write', commit_scope='batch')
    assert not Path(target.library.index_path).exists()


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_public_write_cold_resume_preserves_original_receipts_and_zero_extra_publication(tmp_path, monkeypatch, worker_mode):
    from demiflow.collect import document_index
    original, calls = document_index.publish_prepared, []
    def observed(*args):
        calls.append(True)
        return original(*args)
    monkeypatch.setattr(document_index, 'publish_prepared', observed)
    target = declaration(tmp_path)
    with pytest.raises(RuntimeError, match='later graph action'):
        with RunContext.start(tmp_path/'run', limits=LIMITS) as run, _local_execution(workers=4, worker_mode=worker_mode, batch_rows=1):
            reference = run.ref
            before = pipeline(target).take_all(max_rows=5, max_bytes=256*1024)
            raise RuntimeError('later graph action')
    # Five selected receipt-bearing rows coexist with one decoded material
    # frame. This explicit result window is distinct from the 256 MiB run grant.
    assert len(calls) == 3
    assert [row['receipt_ref']['index'] for row in before] == [0, 1, 0, 1, 0]
    with RunContext.resume(reference), _local_execution(workers=4, worker_mode=worker_mode, batch_rows=1):
        after = pipeline(target).take_all(max_rows=5, max_bytes=256*1024)
    assert after == before and len(calls) == 3
    with sqlite3.connect(target.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 5


def never(row):
    return False


@pytest.mark.parametrize('rows,predicate', [(0, None), (5, never)])
def test_empty_and_unselected_pipeline_does_not_manufacture_business_success(tmp_path, rows, predicate):
    target = declaration(tmp_path)
    with RunContext.start(tmp_path/'run', limits=LIMITS) as run, _local_execution(workers=4, worker_mode='thread'):
        result = pipeline(target, predicate=predicate, rows=rows).take_all(max_rows=5, max_bytes=65536)
        with run.journal._connection() as db:
            scopes = [record[0] for record in db.execute('SELECT scope_id FROM runtime_commit_scopes')]
        for scope in scopes:
            fact = run.journal.latest_execution_commit(scope)
            assert fact['status'] == 'acked'
            assert all(receipt['data']['native'] is None for receipt in fact['receipts'].values())
    assert [row['id'] for row in result] == list(range(rows))
    assert all(row.get('receipt') is None and row.get('receipt_ref') is None for row in result)
    assert not Path(target.library.index_path).exists()


def test_actual_lost_document_receipt_keeps_unknown_and_original_paid_effect_count(tmp_path, monkeypatch):
    from demiflow.collect import document_index
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
    original, calls, tripped = document_index.publish_prepared, [], []
    def observed(*args):
        calls.append(True)
        return original(*args)
    def fault(name, commit_id):
        if name == 'after_sink_commit_before_receipt' and not tripped:
            tripped.append(commit_id)
            raise RuntimeError('lost document receipt')
    monkeypatch.setattr(document_index, 'publish_prepared', observed)
    monkeypatch.setattr(commit, 'fault_point', fault)
    target = declaration(tmp_path)
    with pytest.raises(Exception, match='lost document receipt'):
        with RunContext.start(tmp_path/'run', limits=LIMITS) as run, _local_execution(workers=4, worker_mode='thread'):
            reference = run.ref
            pipeline(target).run()
    assert len(calls) == 1
    monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
    with pytest.raises((DataflowError, UnresolvedCommit), match='UNKNOWN_EFFECT|first-dispatch'):
        with RunContext.resume(reference), _local_execution(workers=4, worker_mode='thread'):
            pipeline(target).run()
    assert len(calls) == 1
    with sqlite3.connect(target.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 2


def test_plain_copied_reference_has_no_original_material_authority(tmp_path):
    target = declaration(tmp_path, batch_rows=1)
    with RunContext.start(tmp_path/'original', limits=LIMITS), _local_execution(workers=4, worker_mode='thread'):
        row, = pipeline(target, rows=1).take_all(max_rows=1, max_bytes=65536)
    with pytest.raises(DataflowError, match='trusted material dependency'):
        with RunContext.start(tmp_path/'other', limits=LIMITS), _local_execution(workers=2, worker_mode='thread'):
            data.from_items([row]).map(ReadDocumentReceipt(column='receipt_ref', output='copy',
                max_receipt_bytes=2048)).run()


def test_original_document_redirect_and_invalid_receipts_keep_selected_order(tmp_path):
    target = declaration(tmp_path)
    requests = [text_request(source_id='same'), text_request(source_id='same'),
        dict(format='redirect', url='https://example.test/alias', target_url='https://example.test/doc'),
        dict(format='redirect', url='https://example.test/alias', target_url='https://example.test/other'),
        dict(format='text', text='', source={})]
    with RunContext.start(tmp_path/'run', limits=LIMITS), _local_execution(workers=4, worker_mode='thread'):
        result = (data.from_items([dict(id=i, request=request) for i, request in enumerate(requests)])
            .write(target, mode='write', commit_scope='batch', output_ref='receipt_ref')
            .map(ReadDocumentReceipt(column='receipt_ref', output='receipt', max_receipt_bytes=2048))
            .take_all(max_rows=5, max_bytes=256*1024))
    assert [row['id'] for row in result] == list(range(5))
    assert result[0]['receipt'] == result[1]['receipt']
    assert [row['receipt']['status'] for row in result] == ['ok', 'ok', 'redirect_registered',
                                                           'invalid_document', 'invalid_document']
    assert result[3]['receipt']['reason'] == 'conflicting_redirect_target'
    assert [row['receipt_ref']['index'] for row in result] == [0, 1, 0, 1, 0]


def test_reader_passive_identity_excludes_current_work_services():
    from demiflow.execution.seal.program_identity import describe
    reader = ReadDocumentReceipt(column='ref', output='receipt', max_receipt_bytes=2048)
    before = describe(reader)
    reader.bind_materials(store=object(), bounds=object(), run_id='test', check_stop=lambda: None)
    assert describe(reader) == before
    for options in (dict(column='other', output='receipt', max_receipt_bytes=2048),
                    dict(column='ref', output='other', max_receipt_bytes=2048),
                    dict(column='ref', output='receipt', max_receipt_bytes=4096)):
        assert describe(ReadDocumentReceipt(**options)) != before


def test_explicit_original_runref_reads_only_its_confirmed_material_without_mutation(tmp_path, monkeypatch):
    import hashlib
    from demiflow.execution.contracts.recovery_contract import RunRef
    from demiflow.execution.journal.run_reader import read_confirmed_write_material, RunReadError
    target = declaration(tmp_path, batch_rows=1)
    with RunContext.start(tmp_path/'original', limits=LIMITS) as run, _local_execution(workers=4, worker_mode='thread'):
        producer = run.ref
        row, = pipeline(target, rows=1).take_all(max_rows=1, max_bytes=65536)
    journal = Path(producer.directory)/'run.sqlite'
    before = hashlib.sha256(journal.read_bytes()).hexdigest()
    with RunContext.start(tmp_path/'consumer', limits=LIMITS), _local_execution(workers=2, worker_mode='process'):
        actual, = data.from_items([row]).map(ReadDocumentReceipt(column='receipt_ref', output='copy',
            max_receipt_bytes=2048, run_ref=producer)).take_all(max_rows=1, max_bytes=256*1024)
    assert actual['copy'] == row['receipt']
    assert hashlib.sha256(journal.read_bytes()).hexdigest() == before
    holds = []
    for changed in (RunRef(producer.directory, 'another-run'), RunRef(str(tmp_path/'consumer'), producer.run_id)):
        with pytest.raises(RunReadError, match='different producer|differs from'):
            read_confirmed_write_material(changed, row['receipt_ref'], max_bytes=1024**2,
                                          memory_admission=holds.append)
    def refuse(amount):
        raise DataflowError('BUDGET_EXCEEDED', 'original read grant refused')
    from demiflow.execution.journal import run_reader
    opened, statements = [], []
    original_open = run_reader.open_journal
    def observed_open(*args, **kwargs):
        opened.append(True)
        assert kwargs['cached_statements'] == 0
        db = original_open(*args, **kwargs)
        db.set_trace_callback(statements.append)
        return db
    monkeypatch.setattr(run_reader, 'open_journal', observed_open)
    with pytest.raises(DataflowError, match='original read grant refused'):
        read_confirmed_write_material(producer, row['receipt_ref'], max_bytes=1024**2,
                                      memory_admission=refuse)
    assert not opened  # Even the original page cache needs current grant.
    requests = []
    def refuse_raw(amount):
        requests.append(amount)
        if len(requests) == 2:
            raise DataflowError('BUDGET_EXCEEDED', 'raw read grant refused')
    with pytest.raises(DataflowError, match='raw read grant refused'):
        read_confirmed_write_material(producer, row['receipt_ref'], max_bytes=1024**2,
                                      memory_admission=refuse_raw)
    assert opened == [True] and requests[1] - requests[0] == 2 * (1024**2 + 1)
    assert not any(query.lstrip().upper().startswith('SELECT') for query in statements)



def test_present_material_without_original_ack_cannot_be_read_with_runref(tmp_path, monkeypatch):
    from demiflow.collect.document_publication import DocumentPublicationSink
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.contracts.write_material import selected_material_reference
    from demiflow.execution.journal.run_reader import read_confirmed_write_material, RunReadError
    original, actual = DocumentPublicationSink.commit, []
    def observed(self, prepared, context):
        receipt = original(self, prepared, context)
        actual.append(receipt)
        return receipt
    def lost(name, commit_id):
        if name == 'after_sink_commit_before_receipt':
            raise RuntimeError('no original ACK')
    monkeypatch.setattr(DocumentPublicationSink, 'commit', observed)
    monkeypatch.setattr(commit, 'fault_point', lost)
    target = declaration(tmp_path, batch_rows=1)
    with pytest.raises(Exception, match='no original ACK'):
        with RunContext.start(tmp_path/'producer', limits=LIMITS) as run, _local_execution(workers=4, worker_mode='thread'):
            producer = run.ref
            pipeline(target, rows=1).run()
    assert len(actual) == 1
    ref = selected_material_reference(actual[0]['data'], 0)
    with pytest.raises(RunReadError, match='no original scope ACK'):
        read_confirmed_write_material(producer, ref, max_bytes=1024**2, memory_admission=lambda amount: None)
