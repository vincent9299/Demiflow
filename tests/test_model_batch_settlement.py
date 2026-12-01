"""Actual batch transport preserves original row settlement through cancellation."""
import asyncio
from contextlib import asynccontextmanager

import pytest

from demiflow.execution.worker.row_scope import RowScope, current_row_scope, set_row_scope
from demiflow.operator_llm.client import AsyncOperatorLLMClient
from demiflow.operator_llm.model import PromptModel
from demiflow.operator_llm.systemone_batch import BatchTransport
from test_systemone_batch import server, request


@pytest.mark.asyncio
@pytest.mark.parametrize('sent',[False,True])
async def test_cancelled_member_retains_original_scope_and_paid_response(server,tmp_path,sent):
    base,adapter=server
    client=AsyncOperatorLLMClient(PromptModel('fixture','systemone',base_url=base),
        {'model_revision':'r1','systemone_batch':{'max_size':2,'wait_ms':100},'trust_env':False,
         'sqlite_journal':{'path':str(tmp_path/'calls.sqlite'),'max_requests':2}})
    entered,release=asyncio.Event(),asyncio.Event()
    original=client._http_stream
    @asynccontextmanager
    async def controlled(method,url,**kwargs):
        if method=='POST' and not sent:
            entered.set()
            await release.wait()
        async with original(method,url,**kwargs) as response:
            if method=='POST' and sent:
                entered.set()
                await release.wait()
            yield response
    client._http_stream=controlled
    saved,failed=[],[]
    save=client.journal.response; fail=client.journal.failed
    def response(source,record):
        saved.append(current_row_scope().occurrence)
        return save(source,record)
    def failure(source,error,elapsed):
        failed.append((current_row_scope().occurrence,error.call))
        return fail(source,error,elapsed)
    client.journal.response=response;client.journal.failed=failure
    transport=client._batch_transport=BatchTransport(client.options['systemone_batch'],client._send_batch,controlled_send=True)
    submit=transport.submit;arrived=0;ready=asyncio.Event()
    async def together(payload,**kwargs):
        nonlocal arrived
        arrived+=1
        if arrived==2:ready.set()
        await ready.wait()
        return await submit(payload,**kwargs)
    transport.submit=together
    async def call(index):
        set_row_scope(RowScope('row-'+str(index)))
        return await client.execute(request(index))
    one=asyncio.create_task(call(1));two=asyncio.create_task(call(2))
    try:
        await asyncio.wait_for(entered.wait(),5)
        one.cancel()
        await asyncio.sleep(0)
        assert not one.done()
        release.set()
        result=await asyncio.wait_for(asyncio.gather(one,two,return_exceptions=True),5)
        assert isinstance(result[0],asyncio.CancelledError) and not isinstance(result[1],BaseException)
        assert sum(map(len,adapter.batches))==(2 if sent else 1)
        assert sorted(saved)==(['row-1','row-2'] if sent else ['row-2'])
        assert [row for row,_ in failed]==([] if sent else ['row-1'])
        if sent:
            assert await client.prepare_lookup(request(1)) is not None
            assert client.lookup(request(1)).metadata['reused'] is True
        else:
            assert failed[0][1]['request_sent'] is False
            assert failed[0][1]['batch_cancelled_before_dispatch'] is True
    finally:
        release.set()
        await asyncio.gather(one,two,return_exceptions=True)
        await client.aclose()


@pytest.mark.asyncio
async def test_batch_never_combines_foreign_work_and_one_settle_failure_keeps_other_rows():
    from demiflow.operator_llm.systemone_batch import BatchCallContext
    sent,settled=[],[]
    async def send(dispatch):
        rows=dispatch.prepare();dispatch.started();sent.append(rows);return rows
    async def settle_one(result,error,started):
        settled.append(('one',started))
        raise OSError('original journal write failed')
    async def settle_two(result,error,started):
        settled.append(('two',started))
        if error:raise error
        return result
    deadline=asyncio.get_running_loop().time()+2
    a=BatchCallContext(None,('work-a',1),None,None,deadline,lambda:None,settle_one)
    b=BatchCallContext(None,('work-b',1),None,None,deadline,lambda:None,settle_two)
    transport=BatchTransport({'max_size':2,'wait_ms':20},send,controlled_send=True)
    try:
        values=await asyncio.gather(transport.submit(b'one',context=a),transport.submit(b'two',context=b),return_exceptions=True)
        assert isinstance(values[0],OSError) and values[1]==b'two'
        assert sent==[[b'one'],[b'two']] and settled==[('one',True),('two',True)]
    finally:await transport.aclose()


@pytest.mark.asyncio
async def test_expired_selected_member_settles_unsent_without_extending_call_deadline():
    from demiflow.operator_llm.systemone_batch import BatchCallContext
    sent,settled=[],[]
    async def send(dispatch):
        rows=dispatch.prepare();dispatch.started();sent.append(rows);return rows
    async def settle(result,error,started):
        settled.append(started)
        if error:raise error
        return result
    context=BatchCallContext(None,('work',1),None,None,asyncio.get_running_loop().time()+.01,lambda:None,settle)
    transport=BatchTransport({'max_size':2,'wait_ms':100},send,controlled_send=True)
    try:
        with pytest.raises(TimeoutError,match='deadline'):
            await transport.submit(b'one',context=context)
        assert not sent and settled==[False]
    finally:await transport.aclose()
