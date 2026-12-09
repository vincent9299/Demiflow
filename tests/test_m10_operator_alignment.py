"""M10 behavioral counterexamples; loopback HTTP and controlled local I/O only."""
import asyncio
import threading

import pytest

from demiflow.embeddings.runtime import EmbeddingActor
from demiflow.embeddings.payload import EmbeddingProtocolError, prepare
from demiflow.data.result_cache import CachedMap
from demiflow.operator_llm.systemone_batch import BatchTransport
from test_embeddings import server


@pytest.mark.asyncio
@pytest.mark.parametrize('packed', [False, True])
@pytest.mark.parametrize('call_output', [None, 'call'])
async def test_embedding_keeps_original_mixed_members(server, packed, call_output):
    shared = {'text': 'a' * 90}
    rows = [{'text': None}, shared, {'text': ''}, shared,
            {'text': 'c' * 650}, {'text': 'b' * 90}, {'text': None}]
    actor = EmbeddingActor(model=server['model'], inputs={'text': 'text'}, output='embedding',
        call_output=call_output, error_output='error', concurrency=1, label=None,
        options={'max_request_bytes': 2048, 'batch_request_bytes': 300 if packed else None},
        max_requests=None, service=None, request_gate=None)
    await actor.astart()
    try:
        result = await actor(rows)
        assert [r['text'] for r in result] == [r['text'] for r in rows]
        assert [r['embedding'] is None for r in result] == [True, False, True, False, False, False, True]
        if call_output:
            assert all('_input_ordinal' not in (r['call'] or {}) for r in result)
            assert result[1]['call']['usage'] == {'prompt_tokens': 7}
        assert '_input_ordinal' not in repr(server['bodies'])
        assert len(server['bodies']) == (3 if packed else 1)
    finally:
        await actor.aclose()


@pytest.mark.asyncio
async def test_embedding_all_invalid_does_not_send(server):
    actor = EmbeddingActor(model=server['model'], inputs={'text': 'text'}, output='embedding',
        call_output='call', error_output='error', concurrency=1, label=None,
        options={}, max_requests=None, service=None, request_gate=None)
    await actor.astart()
    try:
        result = await actor([{'text': None}, {'text': ''}])
        assert [r['text'] for r in result] == [None, '']
        assert all(r['embedding'] is None and r['call'] is None for r in result)
        assert server['bodies'] == []
    finally:
        await actor.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize('ordinals', [[0, 0], [0, 2], [False, 1], [-1, 0]])
async def test_embedding_rejects_corrupt_members_before_http(server, ordinals):
    actor = EmbeddingActor(model=server['model'], inputs={'text': 'text'}, output='embedding',
        call_output=None, error_output='error', concurrency=1, label=None,
        options={}, max_requests=None, service=None, request_gate=None)
    prepared = prepare([{'text': 'a'}, {'text': 'b'}], model=actor.model,
        inputs=actor.inputs, options=actor.options, error_output=actor.error_output)
    for meta, ordinal in zip(prepared[2], ordinals):
        meta['_input_ordinal'] = ordinal
    with pytest.raises(EmbeddingProtocolError):
        await actor._encode_prepared(prepared)
    assert server['bodies'] == []


@pytest.mark.asyncio
async def test_cache_repeated_cancel_waits_for_actual_thread():
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    def blocking():
        started.set()
        assert release.wait(5)
        finished.set()
    task = asyncio.create_task(CachedMap._io(None, blocking))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        task.cancel()
        await asyncio.sleep(.01)
        task.cancel()
        await asyncio.sleep(.01)
        assert not task.done() and not finished.is_set()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert finished.is_set()


@pytest.mark.asyncio
async def test_batch_close_repeated_cancel_and_reentry_drain_the_same_send():
    entered, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
    async def send(items):
        entered.set()
        await release.wait()
        finished.set()
        return [b'ok' for _ in items]
    transport = BatchTransport({'max_size': 1, 'wait_ms': 0}, send)
    row = asyncio.create_task(transport.submit(b'{}'))
    await asyncio.wait_for(entered.wait(), 5)
    first = asyncio.create_task(transport.aclose())
    second = None
    try:
        await asyncio.sleep(.01)
        first.cancel()
        await asyncio.sleep(.01)
        first.cancel()
        second = asyncio.create_task(transport.aclose())
        await asyncio.sleep(.01)
        assert not first.done() and not second.done() and not finished.is_set()
    finally:
        release.set()
        await asyncio.gather(first, *([] if second is None else [second]), return_exceptions=True)
        await row
    assert first.cancelled() and second.result() is None
    assert finished.is_set() and all(worker.done() for worker in transport.workers)


def test_passive_hooks_do_not_evaluate_properties():
    from demiflow.execution.compiler_support.operator_policy import _lifecycle_facts, _adapter_present
    class Trap:
        @property
        def astart(self):
            raise AssertionError('passive inspection executed a descriptor')
        @property
        def snapshot_state(self):
            raise AssertionError('passive inspection executed a descriptor')
        def restore_state(self, value):
            pass
    assert _lifecycle_facts(Trap()) == {'kind': 'actor', 'astart': False, 'astop': False, 'aclose': False}
    assert not _adapter_present(Trap())


@pytest.mark.asyncio
async def test_plain_adapter_detaches_and_unknown_version_rejects():
    from types import SimpleNamespace
    from demiflow.execution.operator_bindings.work import OperatorAdapter, detach_work, resolve_operator_adapter
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    await detach_work(object(), adapter=OperatorAdapter(), deadline=0)
    with pytest.raises(DataflowError, match='Unknown sealed operator adapter'):
        resolve_operator_adapter(SimpleNamespace(kind='MapOp', configuration={
            'binding_adapter': {'adapter_id': 'demiflow.operator.MapOp', 'version': 'unknown'}}))


@pytest.mark.parametrize('identities', [('x',), ('x', 'x'), ('x', 0)])
def test_predict_membership_rejects_missing_duplicate_and_invalid_id(identities):
    from demiflow.operators.arrow_batches import correlate_prediction_input
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError):
        correlate_prediction_input([{'x': 1}, {'x': 1}], None, identities)


def test_reducer_bounds_apply_without_stage_assignment():
    from types import SimpleNamespace
    from demiflow.execution.kernels.relational import check_grant
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError):
        check_grant(None, SimpleNamespace(max_resident_bytes=10), None, required=11)


def test_positional_rename_rejects_duplicate_output_names():
    from demiflow.operators.relational import rename_columns
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError):
        rename_columns({'x': 1, 'y': 2}, ['duplicate', 'duplicate'])


@pytest.mark.asyncio
async def test_row_environment_cancel_still_closes_every_original_owner():
    from contextlib import nullcontext
    from types import SimpleNamespace
    from demiflow.environment import RowEnvironment
    entered, release = asyncio.Event(), asyncio.Event()
    closed = []
    class Actor:
        async def astop(self):
            entered.set()
            await release.wait()
    class Lifecycle:
        async def close(self):
            closed.append('actor')
    class Clients:
        def active(self):
            return nullcontext()
        async def close(self):
            closed.append('clients')
    declaration = SimpleNamespace(max_resources=1, max_context_chars=128, operators=())
    row = RowEnvironment(declaration, {})
    row._clients = Clients()
    row._actors = {'first': (Actor(), Lifecycle()), 'second': (Actor(), Lifecycle())}
    first = asyncio.create_task(row.aclose())
    await asyncio.wait_for(entered.wait(), 5)
    first.cancel()
    await asyncio.sleep(.01)
    first.cancel()
    second = asyncio.create_task(row.aclose())
    await asyncio.sleep(.01)
    assert not first.done() and not second.done() and not closed
    release.set()
    result = await asyncio.gather(first, second, return_exceptions=True)
    assert isinstance(result[0], BaseExceptionGroup) and result[1] is None
    assert closed == ['actor', 'actor', 'clients']


def test_native_projection_composes_without_thawing_or_changing_owner(monkeypatch):
    import numpy as np
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import describe_buffer_block, restore_buffer_block
    from demiflow.execution.kernels import dataflow
    from test_runtime_v3_k import rec, services
    svc = services()
    original = rec({'array': np.arange(32), 'drop': 2})
    block = describe_buffer_block((original,), bounds=svc.bounds)
    owner = object()
    native, = restore_buffer_block(block.layout, block.buffers, owner=owner, bounds=svc.bounds)
    monkeypatch.setattr(dataflow, '_materialize_row', lambda *a, **k: pytest.fail('thawed native input'))
    dropped, = dataflow.invoke_unary(SimpleNamespace(kind='DropColumnsOp', configuration={
        'columns': ['absent', 'drop']}), native, instance=None, services=svc)
    renamed, = dataflow.invoke_unary(SimpleNamespace(kind='RenameColumnsOp', configuration={
        'names': {'array': 'a'}}), dropped, instance=None, services=svc)
    selected, = dataflow.invoke_unary(SimpleNamespace(kind='SelectColumnsOp', configuration={
        'columns': ['a']}), renamed, instance=None, services=svc)
    assert selected.inline.block is native.inline.block
    assert selected._transport_hold is owner
    assert list(selected.inline) == ['a']
    assert np.array_equal(selected.inline['a'], np.arange(32))
    assert selected.record_id == native.record_id
    from demiflow.operators.relational import drop_columns
    from demiflow.operators.arrow_batches import _apply
    from demiflow.data.plan import DropColumnsOp
    plain = {'first': 1, 'drop': 2, 'last': 3}
    expected = {'first': 1, 'last': 3}
    assert list(drop_columns(plain, ['absent', 'drop']).items()) == list(expected.items())
    assert list(_apply([plain], [DropColumnsOp(('absent', 'drop'))])) == [expected]
    assert plain == {'first': 1, 'drop': 2, 'last': 3}


def test_native_arrow_batch_borrows_contiguous_original_arrays():
    import json
    import pyarrow as pa
    from dataclasses import replace
    from demiflow.execution.worker.arrow_output import native_arrow_records
    from demiflow.execution.kernels.dataflow import _callback_table
    from test_runtime_v3_k import services
    svc = services()
    source = pa.array([1, 2, 3], type=pa.int64())
    packed = pa.RecordBatch.from_arrays([
        pa.StructArray.from_arrays([source], names=['a']),
        pa.StructArray.from_arrays([pa.array([0, 1, 2])], names=['offset']),
    ], names=['row', 'position'])
    packed = packed.replace_schema_metadata({b'demiflow.result.positions.v1': json.dumps({
        'version': 'v1', 'source': 's', 'split': 'p', 'occurrence': 'o', 'sequence': 0}).encode()})
    rows = native_arrow_records(packed, schema_ref=None, bounds=svc.bounds, admit=lambda size: None)
    table = _callback_table(rows, svc, zero_copy=True, schema=pa.schema([('a', pa.int64())]))
    assert table.to_pydict() == {'a': [1, 2, 3]}
    assert table.column(0).chunk(0).buffers()[1].address == source.buffers()[1].address
    projected = tuple(replace(row, inline=row.inline.project((('a', 'renamed'),))) for row in rows)
    table = _callback_table(projected, svc, zero_copy=True, schema=pa.schema([('renamed', pa.int64())]))
    assert table.to_pydict() == {'renamed': [1, 2, 3]}
    assert _callback_table((rows[0], rows[2]), svc, zero_copy=True) is None


def test_write_reference_preserves_nested_finite_progress():
    from dataclasses import replace
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.outputs.write_projection import project_record
    from test_runtime_v3_k import services, rec
    svc = services()
    progress = {'dataflow_task': {'stage': 'finite-reducer', 'inputs': [1, 2]}}
    record = replace(rec({'a': 1}), source_position=progress)
    schemas = SimpleNamespace(read=lambda ref: None, put=lambda schema: None)
    spec = SimpleNamespace(configuration={'output_ref': 'snapshot', 'reference_kind': 'lance'})
    reference = {'uri': '/original-target.lance', 'version': 1}
    result = project_record(record, selected=True, reference=reference,
        spec=spec, services=svc, schemas=schemas)
    assert thaw_json(result.source_position) == progress
    assert result.block_partition == record.block_partition
    assert dict(result.inline)['snapshot'] == reference
    assert 'snapshot' not in record.inline


def test_write_finish_requires_real_eoi_and_publication_before_output(monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.kernels.dataflow import finish_kernel
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.outputs import write_operator, write_projection
    from test_runtime_v3_k import services, rec
    svc, events = services(), []
    original = object()
    def records():
        try:
            events.append('read')
            yield rec({'a': 1})
        finally:
            events.append('closed')
    port = SimpleNamespace(eoi=False, count=1, records=records, whole_seal=lambda: original)
    spec = SimpleNamespace(kind='WriteOp', configuration={})
    def submit(spec, manifest, **kwargs):
        assert manifest is original
        events.append('published')
    monkeypatch.setattr(write_operator, 'submit_write', submit)
    args = dict(services=svc, mode='whole', ordinal=0, finite_input=port,
                cursor={'port': 'input', 'emitted': 0}, retain=lambda ref: None)
    with pytest.raises(DataflowError, match='complete original input'):
        list(finish_kernel(spec, **args))
    assert events == []
    port.eoi = True
    iterator = finish_kernel(spec, **args)
    assert next(iterator).inline == {'a': 1}
    iterator.close()
    assert events == ['published', 'read', 'closed']
    def failed(*args, **kwargs):
        raise DataflowError('UNKNOWN_EFFECT', 'publication outcome unknown')
    monkeypatch.setattr(write_operator, 'submit_write', failed)
    events.clear()
    with pytest.raises(DataflowError, match='publication outcome unknown'):
        list(finish_kernel(spec, **args))
    assert events == []


def test_write_restore_validates_original_selection_before_retaining(monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.kernels.dataflow import restore_finish_cursor
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.outputs import write_projection
    from test_runtime_v3_k import services
    original, manifest, bits = object(), object(), object()
    port = SimpleNamespace(eoi=True, count=2, whole_seal=lambda: original)
    spec = SimpleNamespace(kind='WriteOp', configuration={'write_selection': True})
    cursor = {'port': 'input', 'emitted': 1, 'selection': manifest}
    monkeypatch.setattr(write_projection, 'read_selection', lambda *a, **k: ({'rows': 2}, original, bits))
    def damaged(*a, **k):
        yield True
        raise DataflowError('CORRUPT_ARTIFACT', 'truncated selection')
    monkeypatch.setattr(write_projection, 'selection_bits', damaged)
    retained = []
    args = dict(services=services(), finite_input=port, cursor=cursor, retain=retained.append)
    with pytest.raises(DataflowError, match='truncated selection'):
        restore_finish_cursor(spec, **args)
    assert retained == [] and cursor['emitted'] == 1
    monkeypatch.setattr(write_projection, 'selection_bits', lambda *a, **k: (x for x in (True, False)))
    restore_finish_cursor(spec, **args)
    assert retained == [manifest, bits]
    with pytest.raises(DataflowError, match='original write finish frontier'):
        restore_finish_cursor(spec, **{**args, 'cursor': {**cursor, 'foreign': 1}})


@pytest.mark.asyncio
async def test_embedding_rebind_keeps_http_pools_and_drops_old_authority(server):
    from types import SimpleNamespace
    from time import monotonic
    from demiflow import data
    from demiflow.execution.operator_bindings.dataflow_model_factory import (
        native_model_declaration, embedding_residency_declared)
    from demiflow.execution.operator_bindings.dataflow_model_journal import (
        bind_embedding_adapter, detach_embedding_work, rebind_embedding_work)
    from demiflow.execution.worker.row_scope import RowScope, set_row_scope
    from test_runtime_v3_k import services
    operation = data.from_items([{'text': 'one'}]).map_embeddings(model=server['model'],
        inputs={'text': 'text'}, batch_size=1, concurrency=1,
        options={'max_request_bytes': 65536, 'max_response_bytes': 65536})._plan.operations[-1]
    declaration = native_model_declaration(operation)
    assert embedding_residency_declared(declaration)
    actor = declaration.instantiate()
    commands = []
    def work(name):
        svc = services()
        svc.assignment = SimpleNamespace(action_id=name, fence='fence', stages=())
        def rpc(command):
            commands.append(command)
            return SimpleNamespace(operation_id=command.operation_id, value_ref=None, value=True)
        svc.journal = SimpleNamespace(read_action=lambda _: {'limits': {'max_requests': 4}}, native_request=rpc)
        return svc
    first, second = work('action1'), work('action2')
    bind_embedding_adapter(actor, services=first, node_id='node')
    from demiflow.execution.operator_bindings.work import bind_tasks
    bind_tasks(actor, create_task=asyncio.create_task)
    await actor.astart()
    resources = actor._client, actor._pool, actor._prepare_pool, actor._response_pool
    old = actor._native_recovery.journal
    try:
        set_row_scope(RowScope('a' * 64, record_ids=('b' * 64,), ordinal=0))
        assert (await actor([{'text': 'one'}]))[0]['embedding'] is not None
        await detach_embedding_work(actor, deadline=monotonic() + 5)
        assert actor._native_recovery is None and actor._journal is None and old._closed
        await rebind_embedding_work(actor, spec=SimpleNamespace(kind='embedding', configuration={}),
                                    services=second, node_id='node')
        assert actor._started and resources == (actor._client, actor._pool, actor._prepare_pool, actor._response_pool)
        assert actor._native_recovery.journal is not old
        set_row_scope(RowScope('c' * 64, record_ids=('d' * 64,), ordinal=0))
        assert (await actor([{'text': 'two'}]))[0]['embedding'] is not None
        assert [c.action_id for c in commands if c.operation == 'reserve'] == ['action1', 'action2']
        assert len(server['bodies']) == 2
    finally:
        set_row_scope(None)
        await actor.aclose()


@pytest.mark.asyncio
async def test_worker_http_owner_retains_actual_cleanup_authority_after_rebind(tmp_path):
    from types import SimpleNamespace
    from demiflow.services import ManagedHTTPService
    from demiflow.services.contracts import bind_service_tasks
    from demiflow.execution.operator_bindings.dataflow_managed_http import (
        WorkerHTTPOwner, rebind_idle_worker_service)
    service = ManagedHTTPService(['fixture'], base_url='http://127.0.0.1:1234', root=tmp_path)
    closes = []
    class Control:
        def spawn(self, *args, **kwargs):
            return SimpleNamespace(poll=lambda: None)
        async def close(self, process, **kwargs):
            closes.append(self)
    old, new = Control(), Control()
    service._worker_process_control = old
    owner = WorkerHTTPOwner(service)
    bind_service_tasks(owner, create_task=asyncio.create_task)
    assert owner._create_service_task == asyncio.create_task
    owner._process = owner._spawn_process({})
    owner._startup = asyncio.create_task(asyncio.sleep(0))
    await owner._startup
    service._worker_process_control = new
    rebind_idle_worker_service(owner, service)
    await owner.aclose()
    assert closes == [old]


@pytest.mark.asyncio
async def test_default_embedding_does_not_generate_optional_timing(server, monkeypatch):
    from types import SimpleNamespace
    from demiflow.embeddings import runtime
    from demiflow.execution.operator_bindings import request_diagnostics
    actor = EmbeddingActor(model=server['model'], inputs={'text': 'text'}, output='embedding',
        call_output=None, error_output=None, concurrency=1, label=None,
        options={}, max_requests=None, service=None, request_gate=None)
    def forbidden(*args, **kwargs):
        pytest.fail('default request generated optional timing')
    monkeypatch.setattr(request_diagnostics, 'time', SimpleNamespace(monotonic_ns=forbidden))
    monkeypatch.setattr(runtime, 'datetime', SimpleNamespace(now=forbidden))
    await actor.astart()
    try:
        value = await actor([{'text': 'a'}])
        assert set(value[0]) == {'text', 'embedding'}
        assert len(server['bodies']) == 1
    finally:
        await actor.aclose()


def test_rebinding_gate_keeps_original_pacing_boundary():
    from demiflow.services.request_limits import RequestGate
    gate = RequestGate(1, interval_s=10)
    gate.next_start = 12345.5
    gate.begin_action()
    assert gate.next_start == 12345.5


@pytest.mark.asyncio
async def test_search_close_retains_unknown_descendant_and_original_directory(tmp_path, monkeypatch):
    import sys
    import tempfile
    import psutil
    from types import SimpleNamespace
    from demiflow.collect.native_search.runtime import Worker
    worker = Worker(SimpleNamespace())
    worker.directory = tempfile.TemporaryDirectory(dir=tmp_path)
    directory = worker.directory.name
    worker.process = await asyncio.create_subprocess_exec(sys.executable, '-c',
        'import time; time.sleep(30)', start_new_session=True)
    process = worker.process
    class Child:
        def __init__(self):
            self.kills = 0
        def kill(self):
            self.kills += 1
    child = Child()
    monkeypatch.setattr(psutil, 'Process', lambda pid: SimpleNamespace(children=lambda **k: [child]))
    monkeypatch.setattr(psutil, 'wait_procs', lambda children, **k: ([], list(children)))
    try:
        with pytest.raises(BaseExceptionGroup, match='cleanup is unconfirmed'):
            await worker.close()
        assert process.returncode is not None
        assert worker.process is process and worker.directory.name == directory
        assert worker._closing_descendants == [child]
        monkeypatch.setattr(psutil, 'wait_procs', lambda children, **k: (list(children), []))
        await worker.close()
        assert child.kills == 2
        assert worker.process is None and worker.directory is None
        from pathlib import Path
        assert not Path(directory).exists()
    finally:
        monkeypatch.setattr(psutil, 'wait_procs', lambda children, **k: (list(children), []))
        await worker.close()


def test_group_output_identity_isolated_by_work_and_stable_across_epoch():
    from types import SimpleNamespace
    from demiflow.execution.kernels.relational import batch_ordered_groups
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_k import services, spec, rec
    svc = services()
    grouped = spec('BatchGroupsOp', {'on': ['k'], 'max_rows': 2, 'output': 'items'})
    def output(work_id, epoch):
        svc.work = SimpleNamespace(work_id=work_id)
        svc.assignment_epoch = epoch
        row = {'k': 1, 'value': 'a'}
        result, = batch_ordered_groups(iter([(b'k', row, rec(row))]), spec=grouped, services=svc)
        return result
    first, retry, other = output('first', 1), output('first', 9), output('second', 1)
    assert first.record_id == retry.record_id != other.record_id
    svc.work = None
    with pytest.raises(DataflowError, match='original logical work'):
        list(batch_ordered_groups(iter([(b'k', {'k': 1}, rec({'k': 1}))]), spec=grouped, services=svc))


def test_ordinary_group_path_rejects_unadmitted_retained_rows():
    from types import SimpleNamespace
    from demiflow.execution.kernels.relational import batch_ordered_groups
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_k import services, spec, rec, Bounds
    svc = services(bounds=Bounds(max_resident_bytes=2048))
    svc.work = SimpleNamespace(work_id='work')
    row = {'k': 1, 'payload': 'x' * 400}
    grouped = spec('BatchGroupsOp', {'on': ['k'], 'max_rows': 20, 'output': 'items'})
    with pytest.raises(DataflowError, match='resident|workspace'):
        list(batch_ordered_groups(iter([(b'k', row, rec(row))] * 10), spec=grouped, services=svc))


def test_sse_business_output_does_not_select_diagnostic_timing(monkeypatch):
    from demiflow.operator_llm.http_stream import ChatCompletionStream
    from test_prompt_http_stream import wire
    parser = ChatCompletionStream({}, retain_call_output=True)
    parser.feed(wire(), None)
    assert parser.complete()['usage']['prompt_tokens'] == 11
    assert set(parser.metrics) == {'bytes_received', 'events_received'}
    monkeypatch.setattr(parser, 'body', lambda: pytest.fail('snapshot copied a business body'))
    assert set(parser.snapshot()) == {'transport', 'stream', 'stream_complete'}
    default = ChatCompletionStream({})
    default.feed(wire(), None)
    assert default.failure_details() == {} and default.last_event is None
    sampled = ChatCompletionStream({}, sampled=True)
    sampled.feed(wire(), .5)
    assert sampled.metrics['first_byte_s'] == .5 and 'usage' not in sampled.complete()


def test_adaptive_feedback_does_not_write_a_second_diagnostic_log(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from demiflow.services import adaptive_requests
    def forbidden():
        pytest.fail('adaptive feedback generated a diagnostic wall clock')
    monkeypatch.setattr(adaptive_requests, 'time', SimpleNamespace(monotonic=lambda: 1., time=forbidden))
    gate = adaptive_requests.AdaptiveRequestGate({'initial_concurrency': 4})
    gate.result(transient=True)
    assert gate.capacity == 2
    with pytest.raises(ValueError, match='state_path is retired'):
        adaptive_requests.AdaptiveRequestGate({}, state_path=tmp_path/'gate.json')
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
async def test_shared_http_close_cancellation_and_reentry_wait_for_real_cleanup(monkeypatch):
    from types import SimpleNamespace
    from demiflow.services.shared_http import _SharedOwner
    owner = _SharedOwner(SimpleNamespace())
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    closes = []
    def close(rollback=False):
        closes.append(rollback)
        started.set()
        assert release.wait(5)
        finished.set()
    monkeypatch.setattr(owner, '_close', close)
    first = asyncio.create_task(owner.aclose())
    second = None
    try:
        assert await asyncio.to_thread(started.wait, 5)
        first.cancel()
        await asyncio.sleep(.01)
        first.cancel()
        second = asyncio.create_task(owner.aclose())
        await asyncio.sleep(.01)
        assert not first.done() and not second.done() and not finished.is_set()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await first
        if second is not None:
            await second
    assert closes == [False] and finished.is_set()


def test_join_reader_owners_close_even_when_file_admission_fails():
    from types import SimpleNamespace
    from demiflow.execution.kernels.join_spool import join_pairs
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_k import services
    svc = services()
    closed = []
    def refused(*args, **kwargs):
        raise DataflowError('BUDGET_EXCEEDED', 'file window')
    svc.store = SimpleNamespace(file_window=refused)
    left, right = (SimpleNamespace(close=lambda: closed.append('left')),
                   SimpleNamespace(close=lambda: closed.append('right')))
    with pytest.raises(DataflowError, match='file window'):
        list(join_pairs(left, right, left_keys=('k',), right_keys=('k',), how='inner', services=svc))
    assert closed == ['right', 'left']
