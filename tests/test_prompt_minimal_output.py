"""Managed prompt output requirements control trace retention before HTTP hashing."""
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.operator_llm.client import AsyncOperatorLLMClient
from demiflow.operator_llm.http_options import request_options
from demiflow.operator_llm.http_stream import ChatCompletionStream
from demiflow.operator_llm.model import OperatorLLMRequestUsage, OperatorLLMResponse
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.operator_llm.runtime import AsyncOperatorLLMRuntime, InProcessOperatorLLMCoordinator
from test_map_prompt_async import PACK, prompt, server
from test_prompt_http_stream import sse_server, wire


def test_plain_managed_prompt_never_builds_attempts_usage_or_header_copies(server, tmp_path, monkeypatch):
    traces, records = [], []
    original_exchange = AsyncOperatorLLMRuntime._exchange
    original_decode = AsyncOperatorLLMClient.decode
    def exchange(self, *args, **kwargs):
        traces.append(args[3] if len(args) > 3 else kwargs.get('traces'))
        return original_exchange(self, *args, **kwargs)
    def decode(self, request, record, *args):
        records.append(record)
        result = original_decode(self, request, record, *args)
        assert result.usage is None
        assert not {'usage', 'elapsed_s', 'response_headers', 'headers_received_s', 'attempts'} & result.metadata.keys()
        return result
    def forbidden(*args, **kwargs):
        raise AssertionError('ordinary output must not decode token usage')
    monkeypatch.setattr(AsyncOperatorLLMRuntime, '_exchange', exchange)
    monkeypatch.setattr(AsyncOperatorLLMClient, 'decode', decode)
    monkeypatch.setattr(OperatorLLMRequestUsage, 'from_value', forbidden)
    import demiflow.operator_llm.client as client_module
    monkeypatch.setattr(client_module, 'time', SimpleNamespace(monotonic=forbidden))
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')):
        assert prompt(data.from_items([{'item': 1}]), max_requests=1).take_all(max_rows=1,max_bytes=65536) == [{'item':1,'answer':'ok'}]
    assert traces == [None] and len(records) == len(server['requests']) == 1
    assert 'usage' not in records[0]['body'] and 'elapsed_s' not in records[0]
    assert records[0]['transport_metadata'] == {'transport':'json', 'http_status':200}


@pytest.mark.parametrize('retain', [False, True])
def test_real_sse_keeps_protocol_bounds_and_explicit_trace(sse_server, tmp_path, retain):
    options = {'stream':True, 'trust_env':False}
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')):
        row = prompt(data.from_items([{'item':'text'}]), max_requests=1,
            call_output='call' if retain else None, options=options).take_all(max_rows=1,max_bytes=65536)[0]
    [request] = sse_server['requests']
    assert row['answer'] == request['messages'][-1]['content']
    assert request.get('stream_options') == ({'include_usage':True} if retain else None)
    if retain:
        assert row['call']['usage']['completion_tokens'] == 7
        assert row['call']['attempts'][0]['usage']['prompt_tokens'] == 11
        assert row['call']['stream_complete']
    else:
        assert set(row) == {'item','answer'}


def test_stream_explicit_usage_option_wins_and_no_sample_allocates_timing_state():
    assert request_options({'stream':True}, retain_call_output=False) == {'stream':True}
    assert request_options({'stream':True, 'stream_include_usage':True}, retain_call_output=False)['stream_options'] == {'include_usage':True}
    assert request_options({'stream':True, 'stream_include_usage':False}) == {'stream':True}
    parser = ChatCompletionStream({}, sampled=False, retain_call_output=False)
    parser.feed(wire(), None)
    body = parser.complete()
    assert 'usage' not in body and parser.usage is None
    assert set(parser.metrics) == {'bytes_received', 'events_received'}
    assert parser.metrics['bytes_received'] == len(wire()) and parser.metrics['events_received'] == 4
    with pytest.raises(Exception, match='max_response_bytes'):
        ChatCompletionStream({'max_response_bytes':1}, sampled=False, retain_call_output=False).feed(wire(), None)


@pytest.mark.asyncio
async def test_standalone_runtime_and_unknown_client_override_keep_original_trace(server):
    runtime = AsyncOperatorLLMRuntime(parse_prompt_pack(PACK), InProcessOperatorLLMCoordinator(1))
    async def execute(request):
        return OperatorLLMResponse('{"result":"original"}', metadata={'custom':'business', 'usage':{'x':3}})
    custom = SimpleNamespace(execute=execute)
    result, trace = await runtime.call_with_trace('enrich', {'payload':'x'}, client_override=custom)
    assert result == {'result':'original'} and trace['attempts'] == [{'custom':'business','usage':{'x':3}}]
    assert not hasattr(custom, '_retain_call_output') and not server['requests']
    await runtime.aclose()


@pytest.mark.asyncio
async def test_plain_decoder_accepts_saved_record_without_elapsed_and_preserves_error_facts(server):
    from demiflow.operator_llm.errors import PromptResponseContractError
    from demiflow.operator_llm.model import OperatorLLMRequest, TextPart
    config=parse_prompt_pack(PACK)
    model=config.prompt_definitions['enrich'].model
    client=AsyncOperatorLLMClient(model, {'trust_env':False}, retain_call_output=False)
    request=OperatorLLMRequest('enrich','v1',model.name,(TextPart('question'),))
    record={'status_code':429, 'body':{'error':{'code':'quota'}},
            'transport_metadata':{'request_sent':True, 'batch_cancelled_before_dispatch':False, 'elapsed_s':10}}
    try:
        with pytest.raises(PromptResponseContractError) as failed:
            client.decode(request, record, reused=True)
        assert failed.value.http_status == 429
        assert failed.value.call['provider_error_code'] == 'quota'
        assert failed.value.call['reused'] is True and failed.value.call['request_sent'] is True
        assert 'elapsed_s' not in failed.value.call
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_real_truncated_http_without_trace_keeps_unknown_without_elapsed(sse_server, tmp_path, monkeypatch):
    import demiflow.operator_llm.client as client_module
    from demiflow.operator_llm.call_ref import PromptRecordRef
    from demiflow.operator_llm.errors import PromptStreamError
    from demiflow.operator_llm.journal import UncertainPromptCall
    from demiflow.operator_llm.model import OperatorLLMRequest, TextPart
    def forbidden():
        raise AssertionError('No default client diagnostic clock')
    monkeypatch.setattr(client_module, 'time', SimpleNamespace(monotonic=forbidden))
    sse_server['done']=False
    model=parse_prompt_pack(PACK).prompt_definitions['enrich'].model
    client=AsyncOperatorLLMClient(model, {'stream':True,'trust_env':False,
        'sqlite_journal':{'path':str(tmp_path/'calls.sqlite')}}, max_requests=1, retain_call_output=False)
    request=OperatorLLMRequest('enrich','v1',model.name,(TextPart('question'),))
    try:
        with pytest.raises(PromptStreamError) as failed:
            await client.execute(request)
        saved=PromptRecordRef(**failed.value.call['error_ref']).read()
        assert 'elapsed_s' not in saved and 'elapsed_s' not in saved['call']
        assert saved['call']['stream_complete'] is False
        with pytest.raises(UncertainPromptCall):
            client.lookup(request)
        assert len(sse_server['requests'])==1
    finally:
        await client.aclose()
