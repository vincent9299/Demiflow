"""The common fixed WriteOp reaches actual document preparation and publication."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from demiflow import data
from _document_write_fixtures import LIMITS, document_rows
from demiflow.collect.document_library import DocumentLibrary
from demiflow.execution.pipeline.run_context import RunContext


def rows():
    return [{'request':{'format':'text','text':'owned text '+str(i),'source':{
        'url':'https://fixture.invalid/'+str(i),'final_url':'https://fixture.invalid/'+str(i),
        'title':'Owned','retrieved_at':''}}} for i in range(2)]


def test_real_batched_registration_uses_native_preparation_and_publication(tmp_path):
    library=DocumentLibrary(index_path=tmp_path/'index.sqlite',object_directory=tmp_path/'objects')
    with RunContext.start(tmp_path/'run', limits=LIMITS) as run,_local_execution():
        output=document_rows(data.from_items(rows()), library, output='registration',
            batch_rows=2).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert len(output)==2 and all(r['registration']['status']=='ok' for r in output)
        assert run.journal.execution_commits('action-1')[-1]['status']=='acked'
    for i,row in enumerate(output):
        original=library.lookup('https://fixture.invalid/'+str(i),max_bytes=1024,max_document_bytes=4096)
        assert original['document_ref']==row['registration']['document_ref']


def test_oversized_document_is_an_explicit_failed_row_without_library_entry(tmp_path):
    library=DocumentLibrary(index_path=tmp_path/'index.sqlite',object_directory=tmp_path/'objects')
    inputs=rows();inputs[1]['request']['text']='x'*1000
    with RunContext.start(tmp_path/'run', limits=LIMITS),_local_execution():
        output=document_rows(data.from_items(inputs), library, output='registration',
            batch_rows=2, max_bytes=128).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert [r['registration']['status'] for r in output]==['ok','invalid_document']
    assert library.lookup('https://fixture.invalid/0',max_bytes=1024,max_document_bytes=4096)
    assert library.lookup('https://fixture.invalid/1',max_bytes=1024,max_document_bytes=4096) is None
