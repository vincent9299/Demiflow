"""Ordinary fetch cannot publish a short or failed scratch write as content."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import errno
import hashlib
import os
import sqlite3

import pytest
from demiflow import data
from demiflow.collect import FetchPolicy, HttpSource
from demiflow.execution.storage.scratch import KernelScratch
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.objects import ObjectRef
from test_raw_fetch import origin_server, BODY


@pytest.mark.parametrize('failure',[None,'zero','full'])
def test_partial_writes_complete_or_fail_before_prepare(tmp_path,monkeypatch,failure):
    original_open,original_write=KernelScratch._open,os.pwrite
    downloads=set()
    writes={}
    def opened(self):
        value=original_open(self)
        # Observe the actual original scratch FD, not a parallel domain writer.
        downloads.add(self.fd)
        writes[self.fd]=0
        return value
    def short_write(fd,body,offset):
        if fd not in downloads:
            return original_write(fd,body,offset)
        writes[fd]+=1
        if writes[fd]==2 and failure=='zero':return 0
        if writes[fd]==2 and failure=='full':raise OSError(errno.ENOSPC,'fixture full')
        return original_write(fd,body[:min(4096,len(body))],offset)
    monkeypatch.setattr(KernelScratch,'_open',opened)
    monkeypatch.setattr(os,'pwrite',short_write)
    with origin_server() as (url,calls):
        try:
            with RunContext.start(tmp_path/'run'), _local_execution(
                    workers=1,partitions=1,worker_mode='thread'):
                rows=data.from_items([{'request':{'uri':url+'/file'}}]).map_fetch(
                    concurrency=1,policy=FetchPolicy(max_object_bytes=128*1024,
                        http=HttpSource(allow_private=True))).take_all(max_rows=1,max_bytes=1024**2)
        except OSError as exc:
            assert failure is not None
            assert ('Scratch write made no progress' if failure=='zero' else 'fixture full') in str(exc)
            assert not list((tmp_path/'run').glob('.dataflow-store/*/staging/*.data'))
            with sqlite3.connect(tmp_path/'run/run.sqlite') as db:
                assert db.execute("SELECT count(*) FROM runtime_commits WHERE status='prepared'").fetchone()[0]==0
                assert db.execute("SELECT count(*) FROM runtime_dataflow_settlements WHERE digest=?",
                    (hashlib.sha256(BODY).hexdigest(),)).fetchone()[0]==0
        else:
            assert failure is None and len(rows)==1
            assert ObjectRef(**rows[0]['result']['raw_ref']).read(max_bytes=len(BODY))==BODY
        assert calls['/file']==1 and max(writes.values())>1
