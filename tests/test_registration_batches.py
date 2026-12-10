"""Generic text imports, native reuse and bounded batch publication."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace
import sqlite3
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from _document_write_fixtures import LIMITS as RUN_LIMITS, document_rows
from demiflow.collect.document_library import DocumentLibrary
from demiflow.collect.documents import read_document

URL='https://en.wikipedia.org/wiki/Example'
LIMITS={'max_bytes':100000,'max_document_bytes':100000}

def material(text='A [[bird|visible bird]] {{convert|10|cm}}.',url=URL):
    return {'format':'text','source':{'url':url,'final_url':url,'title':'Example','retrieved_at':''},
            'text':text, 'source_id':'source:1','revision':'3'}

@pytest.fixture(autouse=True)
def execution(tmp_path, request):
    if request.node.name == 'test_cancel_waits_for_original_index_commit_before_closing_publication':
        yield
        return
    with RunContext.start(tmp_path/'run', limits=RUN_LIMITS), _local_execution(workers=4, worker_mode='thread'):
        yield


@pytest.fixture
def library(tmp_path):
    return DocumentLibrary(index_path=tmp_path/'index.sqlite',object_directory=tmp_path/'objects')

def collect(graph):
    return list(graph.iter_rows())

def test_fidelity_unknown_time_and_raw_provenance(library):
    text='10<sup>2</sup> and H<sub>2</sub>O. [[bird|bird]]\n\nAnother literal paragraph.'
    receipt=library.register(material(text),**LIMITS)
    doc=read_document(receipt['document_ref'])
    body='\n'.join(b['text'] for b in doc['blocks'])
    assert '10<sup>2</sup>' in body and 'H<sub>2</sub>O' in body
    assert 'Another literal paragraph.' in body
    assert '[[bird|bird]]' in body
    assert doc['parser']['raw_format'].startswith('supplied extracted')
    assert receipt['retrieved_at']==''
    assert library.lookup(URL,**LIMITS)['document_ref']==receipt['document_ref']
    assert replace(library,max_age_s=999999999).lookup(URL,**LIMITS) is None

def test_batch_native_registration_and_fetch_no_http(library,tmp_path,monkeypatch):
    rows=[{'request':material()}, {'request':{'format':'redirect','url':URL+'Alias','target_url':URL}},
          {'request':{'format':'redirect','url':URL+'Alias2','target_url':URL+'Alias'}},
          {'request':material('')}, {'request':None,'receipt':{'status':'skipped'}}]
    graph=document_rows(data.from_items(rows),library,batch_rows=2,when=lambda r:r['request'] is not None)
    got=collect(graph)
    assert sorted(r['receipt']['status'] for r in got)==['invalid_document','ok','redirect_registered','redirect_registered','skipped']
    assert library.lookup(URL+'Alias2',**LIMITS)['final_url']==URL
    result=library.lookup(URL+'Alias2',**LIMITS)
    assert result['acquisition']['kind']=='shared_library'
    assert read_document(result['document_ref'])['blocks']


def test_redirect_missing_cycles_conflicts_and_bad_shape(library):
    library.register({'format':'redirect','url':URL,'target_url':URL+'1'},**LIMITS)
    assert library.lookup(URL,**LIMITS) is None
    library.register({'format':'redirect','url':URL+'1','target_url':URL},**LIMITS)
    assert library.lookup(URL,**LIMITS) is None
    conflict=library.register({'format':'redirect','url':URL,'target_url':URL+'2'},**LIMITS)
    assert conflict['status']=='invalid_document'
    rows=collect(document_rows(data.from_items([{'request':{'format':'redirect'}}]),
        library,output='out',batch_rows=2))
    assert rows[0]['out']['status']=='invalid_document'


def test_common_batches_publish_serially_and_target_can_run_again(library, monkeypatch):
    import threading
    from demiflow.collect import document_index
    original = document_index.publish_prepared
    active = peak = calls = 0
    guard = threading.Lock()
    def observed(*args):
        nonlocal active, peak, calls
        with guard:
            active += 1; peak = max(peak, active); calls += 1
        try:
            return original(*args)
        finally:
            with guard: active -= 1
    monkeypatch.setattr(document_index, 'publish_prepared', observed)
    rows=[{'request':{'format':'redirect','url':URL+str(i),'target_url':URL}} for i in range(8)]
    for _ in range(2):
        result=collect(document_rows(data.from_items(rows),library,batch_rows=2))
        assert all(row['receipt']['status']=='redirect_registered' for row in result)
    assert peak == 1 and active == 0 and calls == 8
    with sqlite3.connect(library.index_path) as db:
        assert db.execute('SELECT count(*) FROM redirects').fetchone()[0] == 8


def test_cancel_waits_for_original_index_commit_before_closing_publication(library, monkeypatch, tmp_path):
    import threading
    from demiflow.collect import document_index
    from demiflow.collect.document_publication import DocumentPublicationSink
    started, release, finished, closed = (threading.Event() for _ in range(4))
    original, original_close = document_index.publish_prepared, DocumentPublicationSink.close
    def delayed(*args):
        started.set()
        assert release.wait(5)
        result = original(*args)
        finished.set()
        return result
    def close(sink):
        if sink._dispatched:
            assert finished.is_set(), 'logical cancellation cannot retire physical publisher'
            closed.set()
        return original_close(sink)
    monkeypatch.setattr(document_index, 'publish_prepared', delayed)
    monkeypatch.setattr(DocumentPublicationSink, 'close', close)
    errors = []
    def stop():
        try:
            assert started.wait(5)
            RunContext.cancel(run.ref)
            assert not finished.is_set() and not closed.is_set()
        except BaseException as exc:
            errors.append(exc)
        finally:
            release.set()
    with pytest.raises(Exception, match='cancel'):
        with RunContext.start(tmp_path/'run', limits=RUN_LIMITS) as run, _local_execution(workers=4, worker_mode='thread'):
            stopper = threading.Thread(target=stop)
            stopper.start()
            try:
                document_rows(data.from_items([{'request':{'format':'redirect','url':URL+'Cancel','target_url':URL}}]),library).run()
            finally:
                release.set(); stopper.join(5)
    assert not stopper.is_alive() and not errors and finished.is_set() and closed.is_set()
    with sqlite3.connect(library.index_path) as db:
        assert db.execute('SELECT target_url FROM redirects WHERE url=?',(URL+'Cancel',)).fetchone()[0] == URL


def test_completed_batch_releases_sqlite_before_next_publisher(library, monkeypatch):
    from demiflow.collect import DocumentLibraryTarget
    from demiflow.collect.document_publication import DocumentPublicationSink
    original, released = DocumentPublicationSink.close, []
    def closed(sink):
        result = original(sink)
        if sink._dispatched:
            with sqlite3.connect(library.index_path, timeout=.05) as db:
                db.execute('BEGIN IMMEDIATE')
                db.rollback()
            released.append(sink.rows)
        return result
    monkeypatch.setattr(DocumentPublicationSink, 'close', closed)
    inputs=[{'request':{'format':'redirect','url':URL+str(i),'target_url':URL}} for i in range(4)]
    result=collect(document_rows(data.from_items(inputs),library,batch_rows=2))
    assert all(row['receipt']['status']=='redirect_registered' for row in result)
    assert released == [2,2]
    # Private-pool/pause tuning is explicitly retired, never accepted then ignored.
    for option in ({'prepare_workers': 2}, {'publish_pause_s': .15}):
        with pytest.raises(TypeError):
            DocumentLibraryTarget(library, 'request', **option)
