"""Domain publication keeps original business receipts before common F wiring."""
from pathlib import Path
import sqlite3

import pytest

from demiflow.collect.document_library import DocumentLibrary
from demiflow.collect.document_library_target import (
    DocumentLibraryTarget, document_target, publish_document_batch,
    receipt_shape_bound, validate_document_receipt,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError


def target(tmp_path, **kwargs):
    library = DocumentLibrary(tmp_path/'library/index.sqlite', tmp_path/'library/objects')
    return DocumentLibraryTarget(library, 'request', max_receipt_bytes=8192, **kwargs)


def text_request(text='Original text', **extra):
    return dict(format='text', text=text, source=dict(url='https://example.test/doc',
        final_url='https://example.test/doc', title='Original title', retrieved_at='2026-01-01T00:00:00Z'), **extra)


def prepared(declared, request):
    return declared.library.prepare(request, max_bytes=declared.max_bytes,
                                    max_document_bytes=declared.max_document_bytes)


def publish(declared, items):
    holds = []
    result = publish_document_batch(declared, items, check_stop=lambda: None, admit=holds.append)
    assert holds and max(holds) > declared.index_cache_mb * 1024**2
    return result


def test_target_roundtrip_is_passive_and_legacy_pool_argument_is_rejected(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError('passive declaration opened storage')
    monkeypatch.setattr(DocumentLibrary, '_db', forbidden)
    declared = target(tmp_path, batch_rows=3)
    assert document_target(declared.recovery_identity()) == declared
    assert not (tmp_path/'library').exists()
    with pytest.raises(TypeError, match='prepare_workers'):
        DocumentLibraryTarget(declared.library, 'request', prepare_workers=4)
    changed = declared.recovery_identity()
    changed['extra'] = True
    with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
        document_target(changed)


def test_original_receipts_retain_stored_registration_and_input_order(tmp_path):
    declared = target(tmp_path, batch_rows=3)
    first = prepared(declared, text_request(source_id='one', revision='17'))
    registered, = publish(declared, [first])
    second = prepared(declared, text_request(source_id='one', revision='17'))
    second['receipt']['acquisition']['registered_at'] = '2099-01-01T00:00:00+00:00'
    redirect = prepared(declared, dict(format='redirect', url='https://example.test/alias',
                                      target_url='https://example.test/doc'))
    results = publish(declared, [redirect, second])
    assert results[0]['status'] == 'redirect_registered'
    assert results[1] == registered
    assert results[1]['acquisition']['registered_at'] != '2099-01-01T00:00:00+00:00'
    assert results[1]['acquisition']['revision'] == '17'


def test_redirect_conflict_uses_transaction_result_and_failure_row_stays_in_order(tmp_path):
    declared = target(tmp_path, batch_rows=3)
    one = prepared(declared, dict(format='redirect', url='https://example.test/alias',
                                 target_url='https://example.test/one'))
    publish(declared, [one])
    other = prepared(declared, dict(format='redirect', url='https://example.test/alias',
                                   target_url='https://example.test/two'))
    failure = dict(kind='failure', receipt=dict(status='invalid_document', reason='original reason', attempts=[]))
    receipts = publish(declared, [failure, other])
    assert receipts == [failure['receipt'], dict(url='https://example.test/alias',
        status='invalid_document', reason='conflicting_redirect_target', attempts=[])]
    with sqlite3.connect(declared.library.index_path) as db:
        assert db.execute('SELECT target_url FROM redirects').fetchone() == ('https://example.test/one',)


def test_old_oversized_receipt_rejects_before_any_batch_member_is_published(tmp_path, monkeypatch):
    declared = target(tmp_path, batch_rows=2)
    old = prepared(declared, text_request(source_id='old'))
    publish(declared, [old])
    with sqlite3.connect(declared.library.index_path) as db:
        db.execute('UPDATE documents SET receipt=?', ('x'*8193,))
    fresh = prepared(declared, text_request('Another document', source_id='new'))
    from demiflow.collect import document_index
    original = document_index.publish_prepared
    calls = []
    def observed(*args):
        calls.append(True)
        return original(*args)
    monkeypatch.setattr(document_index, 'publish_prepared', observed)
    with pytest.raises(DataflowError, match='Existing document receipt exceeds'):
        publish(declared, [fresh, old])
    assert calls == []
    with sqlite3.connect(declared.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 1


def test_memory_refusal_happens_before_opening_destination(tmp_path):
    declared = target(tmp_path)
    item = dict(kind='failure', receipt=dict(status='invalid_document', reason='failure', attempts=[]))
    def refuse(amount):
        raise DataflowError('BUDGET_EXCEEDED', 'original publication memory unavailable')
    with pytest.raises(DataflowError, match='original publication memory unavailable'):
        publish_document_batch(declared, [item], check_stop=lambda: None, admit=refuse)
    assert not Path(declared.library.index_path).exists()


def test_closed_receipt_bound_covers_real_typed_payload_and_unicode(tmp_path):
    from demiflow.execution.contracts.record_codec import dumps_row
    from demiflow.execution.contracts.record_codec import metadata_bytes
    declared = target(tmp_path)
    value = prepared(declared, text_request(source_id='中🌐'*200))['receipt']
    validate_document_receipt(value, declared.max_receipt_bytes)
    bounds = receipt_shape_bound(declared.max_receipt_bytes)
    assert len(dumps_row(value, max_bytes=bounds['payload_bytes'])) <= bounds['payload_bytes']
    assert metadata_bytes(value) <= bounds['resident_bytes']
    value['surprise'] = {'nested': ['untrusted']}
    with pytest.raises(DataflowError, match='fields differ'):
        validate_document_receipt(value, declared.max_receipt_bytes)


@pytest.mark.parametrize('form', ['text', 'reference', 'redirect'])
def test_preparation_memory_refusal_is_fatal_before_object_or_index_io(tmp_path, monkeypatch, form):
    from demiflow.objects import LocalObjectStore
    from demiflow.collect.documents import DocumentError
    declared = target(tmp_path)
    request = (text_request() if form == 'text' else
               dict(document_ref=dict(uri='not-opened', sha256='0' * 64)) if form == 'reference' else
               dict(format='redirect', url='https://example.test/from', target_url='https://example.test/to'))
    observed = []
    def refuse(amount):
        observed.append(amount)
        raise DataflowError('BUDGET_EXCEEDED', 'original preparation grant refused')
    def forbidden(*args, **kwargs):
        raise AssertionError('memory refusal must precede object/publication I/O')
    monkeypatch.setattr(LocalObjectStore, 'put', forbidden)
    monkeypatch.setattr(DocumentLibrary, '_db', forbidden)
    with pytest.raises(DataflowError, match='original preparation grant refused') as caught:
        declared.library.prepare(request, max_bytes=declared.max_bytes,
                                 max_document_bytes=declared.max_document_bytes, memory_admission=refuse)
    assert not isinstance(caught.value, DocumentError)
    assert len(observed) == 1 and observed[0] > 0
    assert not Path(declared.library.index_path).exists()


def test_preparation_admits_text_and_verified_document_peak_before_allocating(tmp_path, monkeypatch):
    from demiflow.collect import documents
    declared = target(tmp_path)
    holds = []
    first = declared.library.prepare(text_request('中🌐\n\nsecond paragraph'),
        max_bytes=declared.max_bytes, max_document_bytes=declared.max_document_bytes,
        memory_admission=holds.append)
    assert len(holds) >= 4
    decode = documents.json.loads
    seen = []
    def observed(raw, *args, **kwargs):
        from demiflow.execution.contracts.record_codec import raw_workspace
        assert holds[-1] >= raw_workspace(raw, typed=False)
        seen.append(True)
        return decode(raw, *args, **kwargs)
    holds.clear()
    monkeypatch.setattr(documents.json, 'loads', observed)
    second = declared.library.prepare(dict(document_ref=first['receipt']['document_ref']),
        max_bytes=declared.max_bytes, max_document_bytes=declared.max_document_bytes,
        memory_admission=holds.append)
    assert seen == [True]
    assert first['identity'] == second['identity']
    assert not Path(declared.library.index_path).exists()  # Preparation is not publication.


def test_all_invalid_members_do_not_open_an_empty_business_index(tmp_path, monkeypatch):
    declared = target(tmp_path, batch_rows=2)
    def forbidden(*args, **kwargs):
        raise AssertionError('invalid inputs do not open a publication connection')
    monkeypatch.setattr(DocumentLibrary, '_db', forbidden)
    failures = [dict(kind='failure', receipt=dict(status='invalid_document', reason=reason, attempts=[]))
                for reason in ('bad source', 'too large')]
    assert publish(declared, failures) == [row['receipt'] for row in failures]
    assert not Path(declared.library.index_path).exists()
