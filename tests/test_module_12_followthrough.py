"""Original output entry points preserve target, reader and cleanup ownership."""
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.datasink import Datasink, FileWriteTarget
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.sinks import describe_target
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle
from demiflow.lance.model import LanceWriteSpec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def bounds():
    return replace(resolve_runtime_policy({}, {}, provider='local')[1], timeout_ms=500,
                   max_resident_bytes=4 << 20, max_open_files=32, max_pending_events=32)


def test_current_replay_does_not_accept_an_internal_leaf_projection_as_a_manifest():
    from demiflow.execution.outputs.replay import PublishedRecordReader
    from demiflow.execution.outputs.manifests import WORK_SCHEMA
    incomplete = {'schema': WORK_SCHEMA, 'schema_ref': None, 'partitions': []}
    with pytest.raises(DataflowError, match='closed shape'):
        PublishedRecordReader({'manifest': incomplete}, store=None, bounds=bounds())


def test_public_write_uses_target_scope_and_seals_all_matching_options(tmp_path):
    from demiflow.execution.compiler_support.dataflow_native import graph_write_configuration
    target = LanceWriteSpec(str(tmp_path / 'target'), mode='merge', on=('id',),
                            when_not_matched='ignore')
    ds = data.range(2).write(target, mode='merge', on='id', when_not_matched='ignore')
    configuration = graph_write_configuration(ds._plan.operations[-1])
    assert configuration['commit_scope'] == 'whole'
    assert configuration['on'] == ['id']
    assert configuration['when_not_matched'] == 'ignore'
    assert configuration['native_options'] is None
    inherited = data.range(2).write(target, mode='merge')
    assert graph_write_configuration(inherited._plan.operations[-1]) == configuration
    with pytest.raises(DataflowError, match='matching'):
        data.range(2).write(target, mode='merge', on='id', when_not_matched='error')
    with pytest.raises(ValueError, match='unsupported'):
        data.range(2).write(target, mode='write')


def test_scope_is_target_capability_and_whole_preserves_native_hash(tmp_path):
    spec = LanceWriteSpec(str(tmp_path / 'table'))
    assert 'commit_scope' not in spec.to_dict()
    assert spec.content_hash == replace(spec, commit_scope='whole').content_hash
    assert replace(spec, commit_scope='batch').content_hash != spec.content_hash
    assert describe_target(replace(spec, commit_scope='batch'), mode='append')['commit_scope'] == 'batch'
    with pytest.raises(DataflowError, match='scope'):
        describe_target(spec, mode='append', commit_scope='batch')
    file = FileWriteTarget('json', str(tmp_path / 'output'))
    assert describe_target(file, mode='create')['commit_scope'] == 'whole'
    class Callback(Datasink):
        commit_scope = 'batch'  # User claims do not grant platform capabilities.
        def recovery_identity(self):
            return {'path': 'x'}
        def write(self, blocks, context):
            pass
    assert describe_target(Callback(), mode='append')['commit_scope'] == 'whole'


def test_terminal_owns_one_nonserving_controller_and_installs_original_pair():
    from demiflow.execution.contracts.dataflow import TransportEndpoint
    limit = bounds()
    reader = TransportEndpoint(None, 'reader', 'boot', 'host', 'process', None,
                               ('local_ref',), ('records',))
    sender = TransportEndpoint('worker', None, 'boot', 'host', 'process', None,
                               ('local_ref',), ('records',))
    subscription = TerminalSubscription(limit, None, batch_commands=nullcontext)
    subscription.bind_transport(reader, bounds=limit, shared_min_bytes=1024, deadline_ms=500)
    original = subscription.transport
    assert original._listeners == [] and original.endpoint == reader
    subscription.bind_transport(reader, bounds=limit, shared_min_bytes=1024, deadline_ms=500,
                                producer=sender)
    assert subscription.transport is original
    original._authorize(sender)
    with pytest.raises(DataflowError, match='threshold'):
        subscription.bind_transport(reader, bounds=limit, shared_min_bytes=2048, deadline_ms=500)
    subscription.close()


def test_failed_handle_close_retries_same_execution_and_reader():
    class Subscription:
        close_pending = True
        attempts = 0
        def close(self):
            self.attempts += 1
            if self.attempts == 1:
                raise OSError('reader still owns a live view')
            self.close_pending = False
    class Execution:
        def __init__(self):
            self.subscription, self.closed, self.cancelled = Subscription(), 0, 0
            self.request = SimpleNamespace(action=None)
        def subscribe_terminal(self):
            return self.subscription
        def cancel(self, reason):
            self.cancelled += 1
        def close(self):
            self.closed += 1
    execution = Execution()
    handle = RuntimeActionHandle(execution, bounds=bounds())
    with pytest.raises(OSError, match='live view'):
        handle.close()
    assert not handle._cleanup_complete and not handle._close_called
    handle.close()
    assert handle._cleanup_complete and handle._close_called
    assert (execution.closed, execution.cancelled, execution.subscription.attempts) == (2, 1, 2)
    handle.close()
    assert execution.closed == 2


def test_historical_append_without_declaration_uses_original_intent_mode():
    from demiflow.execution.outputs.lance_sink import verify_target_write_receipt
    from demiflow.lance.model import LanceWriteReceipt
    from demiflow.execution.contracts.errors import PublicationMismatch
    spec = LanceWriteSpec('/target', mode='append')
    receipt = LanceWriteReceipt(spec.content_hash, spec.uri, None, 2, 3, 3, 'schema', 'committed')
    def verify(intent):
        return verify_target_write_receipt(receipt, None, intent, expected_uri=spec.uri,
            require_current_head=False, deadline=1,
            metadata_reader=lambda uri, version: dict(version=2, schema_hash='schema', schema_identity='s', row_count=10),
            check_deadline=lambda deadline: None)
    assert verify(dict(request_hash=spec.content_hash, spec=spec.to_dict()))['row_count'] == 10
    with pytest.raises(PublicationMismatch, match='original mode'):
        verify(dict(request_hash=spec.content_hash, spec={**spec.to_dict(), 'kind': 'overwrite'}))


@pytest.mark.parametrize('rows,unmatched,updated', [([{'id': 1, 'extra': 'a'}], 'error', 1),
    ([{'id': 7, 'extra': 'ignored'}], 'ignore', 0), ([], 'error', 0)])
def test_standalone_added_columns_uses_original_native_preparation(tmp_path, rows, unmatched, updated):
    import lance
    from demiflow.lance.write import write_lance
    path = tmp_path / 'table.lance'
    original = lance.write_dataset(pa.table({'id': [1, 2], 'keep': ['x', 'y']}), path)
    schema = pa.schema([('id', pa.int64()), ('extra', pa.string())])
    spec = LanceWriteSpec(str(path), mode='merge', on=('id',), expected_version=original.version,
                          schema=schema, when_not_matched=unmatched)
    receipt = write_lance(spec, [pa.Table.from_pylist(rows, schema=schema)])
    actual = lance.dataset(path)
    assert receipt.status == 'committed' and actual.version == original.version + 1
    assert receipt.merge_stats == dict(updated_rows=updated, inserted_rows=0, ignored_rows=len(rows)-updated)
    assert actual.to_table(columns=['id', 'keep']).equals(original.to_table())
    assert actual.to_table(columns=['extra']).column(0).to_pylist() == (['a', None] if updated else [None, None])
    assert not tuple(tmp_path.glob('demiflow-merge-*'))


def test_materialized_current_output_retires_original_closure_after_action(tmp_path):
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import TerminalResult
    from demiflow.execution.contracts.recovery_contract import document, identity
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    from demiflow.execution.outputs.manifests import PUBLICATION_MEDIA, PUBLICATION_SCHEMA
    from output_v4_fixtures import whole_work, write_rows, combine
    with _output_store(tmp_path) as (run, store, port):
        action = port._action.action_id
        work = whole_work(action)
        root = write_rows([{'n': 1}], action_id=action, sink_id='output', work=work,
                          store=store, bounds=store._bounds)
        manifest = combine((root,), (work,), sink_id='output', store=store, bounds=store._bounds)
        raw = document(dict(schema=PUBLICATION_SCHEMA, sink_id='output',
                            commit_id=identity('original commit'), manifest=manifest))
        publication = store.put(iter((raw,)), max_bytes=len(raw), media_type=PUBLICATION_MEDIA)
        result = TerminalResult(kind='materialize', rows=1, scalar=None, result_ref=publication,
            write_result=None, complete=True, completion='source_exhausted', write_receipts={})
        from demiflow.execution.outputs.terminals import materialized_handle
        handle = materialized_handle(result, execution=SimpleNamespace(services=SimpleNamespace(
            action=port._action, store=store, bounds=store._bounds)))
        assert handle._closure_owned
        assert list(handle.rows()) == [{'n': 1}]
        store.close()
    # No active action/fence remains. This exact handle retires only its
    # original complete closure capability and does not refund physical bytes.
    handle.release()
    assert handle._released
    handle.release()
    assert store.inspect(publication)


def test_semantic_write_roots_never_follow_custom_metadata_ref_shapes():
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.outputs.material_roots import write_material_roots
    root = ArtifactRef('a' * 64, 1, 'store', 'a' * 64, 'application/octet-stream')
    scope = dict(schema='demiflow.write.v1', request=dict(schema='demiflow.write.v1',
        scope='whole', manifest=asdict(root)))
    prepared = dict(schema='demiflow.callback-write.v1', run_id='run', action_id='action',
        commit_id='commit', sink_id='sink', target={'pretend_ref': asdict(root)}, scope=scope)
    fake = ArtifactRef('b' * 64, 1, 'store', 'b' * 64, 'application/octet-stream')
    receipt = dict(commit_id='commit', sink_id='sink', status='committed',
        data=dict(written_rows=1, target='x', metadata={'pretend_ref': asdict(fake)}))
    assert write_material_roots(declaration=scope, prepared=prepared, receipt=receipt, bounds=bounds()) == (root,)


from contextlib import contextmanager


@contextmanager
def _output_store(tmp_path):
    """Real original RunAction/ArtifactPort; public request assembly tested separately."""
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.storage.objects import RunArtifactStore
    class EndScope(Exception):
        pass
    with pytest.raises(EndScope):
        with RunContext.start(tmp_path / 'run') as run, run.action({'kind': 'materialize'}) as action:
            policy, limit = resolve_runtime_policy({}, run.limits, provider='local')
            port = DriverArtifactPort(action, bounds=limit)
            store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id=policy.store_id,
                                     journal=port, bounds=limit)
            yield run, store, port
            raise EndScope()


@pytest.mark.parametrize('mode,rows', [('append', [{'id': 3, 'keep': 'z'}]),
                                     ('merge', [{'id': 1, 'keep': 'changed'}]), ('merge', [])])
def test_native_sink_prepared_target_facts_and_original_retry(tmp_path, mode, rows):
    import lance
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.contracts.recovery_contract import identity, UnresolvedCommit
    from demiflow.lance.model import LanceWriteReceipt
    path = tmp_path / 'sink.lance'
    original = lance.write_dataset(pa.table({'id': [1, 2], 'keep': ['x', 'y']}), path)
    schema = original.schema
    spec = LanceWriteSpec(str(path), mode=mode, expected_version=original.version,
                         schema=schema, **(dict(on=('id',), when_not_matched='error') if mode == 'merge' else {}))
    with _output_store(tmp_path / 'run') as (run, store, port):
        sink = LanceSink(port._action, spec, exact_merge_source=True)
        context = SimpleNamespace(commit_id=identity(['sink commit', mode, rows]))
        prepared = sink.prepare([pa.Table.from_pylist(rows, schema=schema)], context)
        assert prepared['input_schema_hash'] and prepared['schema_hash']
        assert prepared['effect'] == ('none' if mode == 'merge' and not rows else 'publish')
        result = sink.commit(prepared, context)
        parsed = LanceWriteReceipt.from_dict(result['data'])
        assert parsed.to_dict() == result['data']
        assert parsed.target_rows_after == (3 if mode == 'append' else 2)
        assert parsed.committed_version == original.version + bool(rows)
        assert sink.commit(prepared, context) == result
        if mode == 'merge' and rows:
            sink._marker(context).unlink()
            with pytest.raises(UnresolvedCommit, match='reliable receipt'):
                sink.commit(prepared, context)
        assert lance.dataset(path).version == parsed.committed_version


@pytest.mark.parametrize('unmatched,rows', [('error', [{'id': 1, 'keep': 'new'}]),
    ('insert', [{'id': 1, 'keep': 'new'}, {'id': 9, 'keep': 'inserted'}]),
    ('ignore', [{'id': 9, 'keep': 'ignored'}])])
def test_existing_merge_private_preparation_preserves_original_files(tmp_path, unmatched, rows):
    import lance
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.lance.model import LanceWriteReceipt
    path = tmp_path / 'native.lance'
    lance.write_dataset(pa.table({'id': [1, 2], 'keep': ['x', 'y'], 'other': ['retained', 'same']}), path)
    original = lance.write_dataset(pa.table({'id': [3], 'keep': ['z'], 'other': ['old']}), path, mode='append')
    schema = pa.schema([original.schema.field(name) for name in ('id', 'keep')])
    if unmatched == 'insert':
        # Native insert requires the exact full target schema.
        schema = original.schema
        rows = [{**row, 'other': 'new'} for row in rows]
    spec = LanceWriteSpec(str(path), mode='merge', expected_version=original.version,
                         schema=schema, on=('id',), when_not_matched=unmatched)
    before = sorted(str(p.relative_to(path)) for p in path.rglob('*') if p.is_file())
    with _output_store(tmp_path / 'run') as (run, store, port):
        sink = LanceSink(port._action, spec, exact_merge_source=True)
        context = SimpleNamespace(commit_id=identity(['fixed native merge', unmatched]))
        prepared = sink.prepare([pa.Table.from_pylist(rows, schema=schema)], context)
        assert sorted(str(p.relative_to(path)) for p in path.rglob('*') if p.is_file()) == before
        assert lance.dataset(path).version == original.version
        receipt = LanceWriteReceipt.from_dict(sink.commit(prepared, context)['data'])
        actual = lance.dataset(path)
        assert actual.count_rows() == receipt.target_rows_after == (4 if unmatched == 'insert' else 3)
        assert actual.version == original.version + (unmatched != 'ignore')
        actual_rows = {row['id']: row for row in actual.to_table().to_pylist()}
        assert actual_rows[2] == {'id': 2, 'keep': 'y', 'other': 'same'}
        assert actual_rows[1]['keep'] == ('x' if unmatched == 'ignore' else 'new')


def test_history_projection_keeps_native_grammar_out_of_journal():
    from demiflow.execution.outputs.write_history import write_history_target, verify_write_history_receipt
    from demiflow.execution.seal.program_identity import describe
    from demiflow.lance.model import LanceWriteReceipt
    spec = LanceWriteSpec('/target', mode='append')
    target = write_history_target(dict(kind='write_table', sink=describe(spec)), bounds=bounds())
    assert target == dict(uri=spec.uri, mode='append', request_hash=spec.content_hash, expected_version=None)
    old = LanceWriteReceipt(spec.content_hash, spec.uri, None, 2, 3, 3, 'schema', 'committed').to_dict()
    result = verify_write_history_receipt(old, None, dict(request_hash=spec.content_hash, spec=spec.to_dict()),
        expected_uri=spec.uri, require_current_head=False, deadline=1,
        metadata_reader=lambda *args: dict(version=2, schema_hash='schema', schema_identity='s', row_count=9),
        check_deadline=lambda value: None)
    assert result['version'] == 2 and old['schema_version'] == 'demiflow_lance_write_receipt_v1'


def test_original_pickle_row_media_remains_readable_and_unknown_is_not_guessed():
    import json
    from dataclasses import asdict, replace
    from test_runtime_v3_t import FakeStore, build_materialized
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    store = FakeStore()
    result, _, blocks = build_materialized(store, [{'id': 3}])
    handle = StoredMaterializedHandle(result, store=store, owner='historical', bounds=bounds())
    assert list(handle.rows()) == [{'id': 3}]
    handle.release()
    result, _, blocks = build_materialized(store, [{'id': 3}])
    bad = replace(blocks[0], media_type='application/business-unknown')
    original = json.loads(b''.join(store.read(result.result_ref, max_bytes=result.result_ref.size_bytes)))
    original['blocks'] = [asdict(bad)]
    raw = json.dumps(original).encode()
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    handle = StoredMaterializedHandle(replace(result, result_ref=ref), store=store, owner='unknown', bounds=bounds())
    with pytest.raises(DataflowError, match='Unknown historical'):
        list(handle.rows())
    handle.release()


def test_batch_preparation_authenticates_original_journal_scope_before_reading(tmp_path):
    from dataclasses import replace
    from demiflow.execution.outputs.lance_sink import _BatchSink
    from demiflow.execution.checkpoint.commit import commit_write_context
    from demiflow.execution.contracts.recovery_contract import SourcePosition, identity
    with _output_store(tmp_path) as (run, store, port):
        action = port._action
        fact = run.journal.begin_commit(run.fence, action.action_id, 1,
            dict(position=SourcePosition('original-batch', 0).to_dict(), sinks=['lance'], states=[], requires_ack=False))
        context = commit_write_context(action, fact['commit_id'])
        sink = _BatchSink(action, dict(spec=None, reference=None, request_key=identity('original request')))
        with pytest.raises(DataflowError, match='scope owner'):
            sink.prepare((), replace(context, attempt=context.attempt + 1))
        assert sink.prepare((), context)['native'] is None


def test_native_merge_admits_null_to_wide_cast_before_allocating(tmp_path, monkeypatch):
    import lance
    from demiflow.errors import InvalidLanceRequest
    from demiflow.lance import mutate
    target = tmp_path / 'wide.lance'
    schema = pa.schema([('id', pa.int64()), ('value', pa.binary(256 << 10))])
    original = lance.write_dataset(pa.Table.from_pylist([{'id': 1, 'value': None}], schema=schema), target)
    spec = LanceWriteSpec(str(target), mode='merge', expected_version=original.version,
                         on=('id',), schema=schema, when_not_matched='error')
    limits = dict(memory_bytes=128 << 10, max_batch_bytes=128 << 10, max_row_bytes=32 << 10,
                  max_scratch_bytes=8 << 20, max_output_rows=10, batch_rows=1)
    def unexpected_allocation(*args):
        raise AssertionError('cast began before its output buffers were admitted')
    monkeypatch.setattr(mutate, '_type_nulls', unexpected_allocation)
    with pytest.raises(InvalidLanceRequest, match='publication memory'):
        mutate.merge_lance(spec, [pa.table({'id': [1], 'value': [None]})], limits=limits)
    assert lance.dataset(target).version == original.version


def test_native_merge_keeps_nested_null_cast_and_untouched_fields(tmp_path):
    import lance
    from demiflow.lance.mutate import merge_lance
    target = tmp_path / 'nested.lance'
    item = pa.struct([('label', pa.large_string()), ('missing', pa.string()),
                      ('support', pa.struct([('text', pa.large_string())]))])
    schema = pa.schema([('id', pa.int32()), ('items', pa.list_(item)), ('other', pa.string())])
    original = lance.write_dataset(pa.Table.from_pylist([{'id': 1, 'items': [], 'other': 'keep'}],
                                                       schema=schema), target)
    row = {'id': 1, 'items': [{'label': 'a', 'missing': None, 'support': None}]}
    spec = LanceWriteSpec(str(target), mode='merge', expected_version=original.version,
                         on=('id',), update_columns=('items',), when_not_matched='error')
    receipt = merge_lance(spec, [pa.Table.from_pylist([row])])
    assert receipt.committed_version == original.version + 1
    assert lance.dataset(target).to_table().to_pylist() == [{**row, 'other': 'keep'}]


def test_historical_stream_scope_keeps_original_batch_material_without_reenabling_writer():
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.errors import UnprovenGC
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.outputs.material_roots import write_material_roots
    batch = ArtifactRef('b' * 64, 100, 'store', 'b' * 64, 'application/x-demiflow-stream-lance-batch')
    request = dict(schema='demiflow.stream_lance.v3', invocation='a' * 64, ordinal=0,
                   partition='partition', records=['original-record'], selected=[0],
                   batch=asdict(batch), finish=False)
    declaration = dict(schema=request['schema'], node_id='write', request=request,
        request_key=identity(request), fresh=[], spec=None, schema_identity='original-schema',
        reference=dict(uri='/original-target', version=2))
    prepared = {key: declaration[key] for key in ('reference', 'request_key')}
    prepared['native'] = None
    receipt = dict(commit_id='c' * 64, sink_id='lance', status='committed', data=prepared)
    assert write_material_roots(declaration=declaration, prepared=prepared,
                                receipt=receipt, bounds=bounds()) == (batch,)
    with pytest.raises(UnprovenGC, match='selection'):
        write_material_roots(declaration={**declaration, 'fresh': [1]}, prepared=None,
                             receipt=None, bounds=bounds())


@pytest.mark.parametrize('carried', [False, True])
def test_history_summary_counts_actual_scope_effect_not_previous_reference(carried):
    from demiflow.execution.outputs.write_history import write_history_summary
    from demiflow.execution.seal.program_identity import describe
    from demiflow.lance.model import LanceWriteReceipt
    target = LanceWriteSpec('/original', mode='append')
    native = dict(commit_id='a' * 64, sink_id='lance', status='committed', data=
        LanceWriteReceipt(target.content_hash, target.uri, None, 3, 9, 9, 'schema', 'committed').to_dict())
    effect = (dict(reason='finish', previous_scope_key='scope', previous_commit_id='a' * 64,
                   previous_sink_id='write') if carried else None)
    ref = dict(uri=target.uri, version=3) if carried else None
    declaration = dict(schema='demiflow.write.v1', target=describe(target), request_key='request',
                       no_effect=effect, reference=ref)
    receipt = dict(commit_id='b' * 64, sink_id='write', status='committed', data=
                   dict(native=native, reference=ref, request_key='request', no_effect=effect))
    actual = write_history_summary(declaration=declaration, receipt=receipt, bounds=bounds())
    assert actual == dict(status='committed', rows=0 if carried else 9,
        reference=dict(uri=target.uri, version=3), connector='lance', no_effect=effect)


def test_history_summary_keeps_material_reference_and_rejects_missing_effect():
    from dataclasses import asdict
    from demiflow.execution.outputs.write_history import write_history_summary
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.errors import PublicationMismatch
    from demiflow.execution.contracts.write_material import MATERIAL_SCHEMA
    material = dict(schema=MATERIAL_SCHEMA, material_ref=asdict(ArtifactRef('f' * 64, 1, 'store',
        'f' * 64, 'application/x-demiflow-records-v3')), rows=2, origin='origin', run_id='run',
        action_id='scope', sink_id='write')
    declaration = dict(schema='demiflow.write.v1', target={'schema': 'demiflow.document-library-target.v1'},
                       request_key='request', reference=None, no_effect=None)
    native = dict(commit_id='origin', sink_id='write', status='committed', data=material)
    receipt = dict(commit_id='origin', sink_id='write', status='committed', data=
                   dict(native=native, reference=None, request_key='request', no_effect=None))
    result = write_history_summary(declaration=declaration, receipt=receipt, bounds=bounds())
    assert result['reference'] == material and result['rows'] == 2
    assert result['connector'] == 'document_library'
    receipt['data']['native'] = None
    with pytest.raises(PublicationMismatch, match='lost its original'):
        write_history_summary(declaration=declaration, receipt=receipt, bounds=bounds())


def test_publication_charges_next_records_materials_while_converting_previous_batch(tmp_path, monkeypatch):
    from dataclasses import asdict
    from demiflow.execution.contracts import record_codec
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA
    from demiflow.execution.outputs.sinks import publication_blocks
    with _output_store(tmp_path) as (_, store, port):
        limit = port._bounds
        # Actual registered material references, carried only in the sidecar.
        materials = tuple(store.put(iter((bytes((i,)),)), max_bytes=1,
            media_type='application/octet-stream') for i in range(24))
        first = Record('a' * 64, {}, None, {'id': 1}, record_codec.row_bytes({'id': 1}, max_bytes=limit.max_row_bytes), 0)
        second = Record('b' * 64, {}, None, {'id': 2}, record_codec.row_bytes({'id': 2}, max_bytes=limit.max_row_bytes), 1,
                        material_refs=materials)
        raw = record_codec.encode_frame(first, limit) + record_codec.encode_frame(second, limit)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MATERIAL_RECORDS_MEDIA)
        manifest = dict(partitions=[dict(partition_id='part', data_ref=asdict(ref), rows=2,
                                        bytes=len(raw))], total_rows=2, total_bytes=len(raw), columns=['id'])
        admissions = []
        original = record_codec.admit_batch_conversion
        def observe(values, *args, **kwargs):
            admissions.append((values[0]['id'], kwargs['reserved_bytes']))
            return original(values, *args, **kwargs)
        monkeypatch.setattr(record_codec, 'admit_batch_conversion', observe)
        source = publication_blocks(manifest, store=store, bounds=limit, batch_rows=1,
            publication_workspace=limit.max_resident_bytes, publication_metadata=True)
        try:
            assert [row for batch in source for row in batch.to_pylist()] == [{'id': 1}, {'id': 2}]
        finally:
            source.close()
        first_reservation = next(amount for row, amount in admissions if row == 1)
        assert first_reservation >= record_codec.retained_record_bytes(second, limit)


@pytest.mark.parametrize('primary', [False, True])
def test_material_batch_close_keeps_original_adapter_until_physical_retry(primary):
    from demiflow.execution.outputs.write_operator import GraphWriteService
    from demiflow.execution.outputs.lance_sink import _BatchSink
    from demiflow.execution.outputs.material_batches import MaterialBatchSink
    class OriginalHandle:
        attempts = 0
        closed = False
        def close(self):
            self.attempts += 1
            if self.attempts == 1:
                raise OSError('original native handle remains open')
            self.closed = True
    handle = OriginalHandle()
    material = MaterialBatchSink.__new__(MaterialBatchSink)
    material.native = handle
    material._inspection_sinks = []
    adapter = _BatchSink.__new__(_BatchSink)
    adapter._material = material
    service = GraphWriteService.__new__(GraphWriteService)
    service._unclosed_sinks = []
    if primary:
        error = RuntimeError('publication outcome unknown')
        with pytest.raises(RuntimeError) as observed:
            try:
                raise error
            finally:
                service._close_sink(adapter)
        assert observed.value is error
        assert any('close is still pending' in note for note in error.__notes__)
    else:
        with pytest.raises(OSError, match='remains open'):
            service._close_sink(adapter)
    assert service.close_pending and service._unclosed_sinks == [adapter]
    assert not handle.closed
    service.close_unclosed_sinks()
    assert not service.close_pending and handle.closed and handle.attempts == 2


@pytest.mark.parametrize('inspection_error', [False, True])
def test_no_effect_material_history_keeps_original_inspection_close_owner(tmp_path, monkeypatch, inspection_error):
    """Actual native ACK/leaf inspection; close fault keeps its one cold adapter."""
    from demiflow.collect.document_library import DocumentLibrary
    from demiflow.collect.document_library_target import DocumentLibraryTarget
    from demiflow.collect.document_publication import DocumentPublicationSink
    from demiflow.execution.checkpoint.commit import CommitCoordinator
    from demiflow.execution.contracts.recovery_contract import SourcePosition, identity
    from demiflow.execution.outputs.lance_sink import _BatchSink
    from demiflow.execution.outputs.material_batches import MaterialBatchSink
    from demiflow.execution.outputs.write_operator import GraphWriteService, WRITE_SCHEMA
    from demiflow.execution.pipeline.run_context import RunAction
    target = DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index.sqlite', tmp_path / 'objects'), 'request',
        max_bytes=4096, max_document_bytes=4096, max_receipt_bytes=4096, index_cache_mb=1)
    from test_module_04_runtime_fixtures import prepared
    # The 4 KiB closed receipt adds 4 KiB of typed Record framing. Keep the
    # original memory/storage grants; describe that actual publication row.
    with prepared(tmp_path / 'run', data.from_items([{}]).write(target, mode='append'),
            limits={'max_row_bytes': 8192, 'max_batch_bytes': 8192,
                    'max_state_bytes': 1024**2, 'max_control_bytes': 8*1024**2},
            options={'max_active_workers': 1, 'fusion': True}) as ex:
        run, store, action = ex._action.context, ex._store, ex._action
        node = next(node for node in ex._graph.nodes if node.kernel.kind == 'WriteOp')
        writer = node.occurrence_id
        publication_bounds = ex._graph_write.bounds_for(node)
        declaration = dict(schema=WRITE_SCHEMA, node_id=writer, sink_id=writer,
            target=target.recovery_identity(), write_options=dict(mode='append', commit_scope='batch'),
            reference=None, request_key=identity('request'), no_effect=None,
            batch=dict(finish=False, rows=1, selected=None), previous_scope=None)
        run.journal.bind_commit_scope(run.fence, 'original-material-scope', action.action_id, declaration)
        scope = RunAction(run, 'original-material-scope', declaration)
        adapter = _BatchSink(scope, declaration, store=store, bounds=publication_bounds,
                             parent_action_id=action.action_id)
        try:
            fact = CommitCoordinator(scope).commit(1, outputs={writer: (adapter, iter([{}]))},
                                                  position=SourcePosition('members', 1))
        finally:
            adapter.close()
        native = fact['receipts'][writer]['data']['native']
        # A finish/empty-selection adapter checks the preceding ACK's material.
        current = MaterialBatchSink(scope, {**declaration, 'no_effect': dict(reason='finish'),
            'batch': dict(finish=True, rows=0, selected=None)}, store=store, bounds=publication_bounds,
            parent_action_id=action.action_id)
        seen = []
        actual_inspect = DocumentPublicationSink.inspect_recorded
        actual_close = DocumentPublicationSink.close
        def inspect(sink, *args):
            seen.append(sink)
            actual_inspect(sink, *args)
            if inspection_error:
                raise ValueError('original material inspection failed')
        def close(sink):
            if sink in seen and not getattr(sink, '_original_close_retried', False):
                sink._original_close_retried = True
                raise OSError('original inspection close pending')
            return actual_close(sink)
        monkeypatch.setattr(DocumentPublicationSink, 'inspect_recorded', inspect)
        monkeypatch.setattr(DocumentPublicationSink, 'close', close)
        with pytest.raises(ValueError if inspection_error else OSError) as error:
            current._inspect_original(native)
        assert len(seen) == 1 and current._inspection_sinks == seen
        if inspection_error:
            assert any('close is still pending' in note for note in error.value.__notes__)
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            current._inspect_original(native)
        # Original service cleanup reaches the retained same nested adapter.
        service = GraphWriteService.__new__(GraphWriteService)
        service._unclosed_sinks = [current]
        service.close_unclosed_sinks()
        assert not service.close_pending and current._inspection_sinks == []
        assert run.journal.execution_commit(fact['commit_id']) == fact
