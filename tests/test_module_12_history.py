"""Original selected F records inspect without a publication or journal mutation."""
from dataclasses import asdict
import time

import pyarrow as pa
import pytest

from demiflow.execution.checkpoint.commit import CommitCoordinator, commit_write_context
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.errors import PublicationMismatch
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition, identity, document
from demiflow.execution.journal.publication_facts import observation_action
from demiflow.execution.journal.run_reader import _ReadonlyJournal, _check_deadline
from demiflow.execution.outputs.write_history import create_absence_history_binding, inspect_write_history
from demiflow.execution.outputs.write_operator import WRITE_SCHEMA, write_scope_id, _invocation
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.seal.program_identity import describe
from demiflow.lance.model import LanceWriteSpec
from test_module_12_followthrough import _output_store


def test_absence_history_is_pure_and_never_substitutes_for_current_intent(tmp_path, monkeypatch):
    spec = LanceWriteSpec(str(tmp_path / 'target'), mode='create')
    declaration = dict(kind='write_table', sink=describe(spec))
    intent = dict(kind='write_table', spec=spec.to_dict(), request_hash=spec.content_hash,
                  operation_id=identity(['run', 'action', 1]))
    def forbidden(*args, **kwargs):
        raise AssertionError('Pure absence history must not inspect any target')
    monkeypatch.setattr('demiflow.execution.outputs.lance_sink.inspect_lance', forbidden)
    binding = create_absence_history_binding('run', 'action', declaration, intent)
    assert binding is not None
    assert create_absence_history_binding('run', 'action', declaration, intent, recorded=binding) == binding
    assert create_absence_history_binding('run', 'action', declaration, None, recorded=binding) is None
    assert create_absence_history_binding('run', 'action', dict(schema=WRITE_SCHEMA), intent) is None
    for bad in ({**binding, 'uri': '/another'}, {**binding, 'extra': True}):
        with pytest.raises(PublicationMismatch):
            create_absence_history_binding('run', 'action', declaration, intent, recorded=bad)
    with pytest.raises(PublicationMismatch):
        create_absence_history_binding('run', 'action', dict(schema=WRITE_SCHEMA), intent, recorded=binding)



from contextlib import contextmanager


@contextmanager
def sealed_output_store(tmp_path, dataset=None):
    """Current material publication uses its actual sealed parent and domain."""
    from types import SimpleNamespace
    from demiflow import data
    from test_module_14_runtime_fixture import prepared
    with prepared(tmp_path, data.range(1) if dataset is None else dataset,
            limits={'max_row_bytes': 8192, 'max_batch_bytes': 8192},
            options={'max_active_workers': 1, 'fusion': True}) as execution:
        node = next((n for n in execution._graph.nodes if n.kernel.kind == 'WriteOp'), None)
        port = SimpleNamespace(_action=execution._action,
            _bounds=execution._bounds if node is None else execution._graph_write.bounds_for(node),
            occurrence='writer' if node is None else node.occurrence_id)
        yield execution._action.context, execution._store, port


def material_root(store, row, *, materials=()):
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA
    from test_module_14_runtime_fixture import record
    frame = encode_frame(record(row, store._bounds, materials=materials), store._bounds)
    return store.put(iter((frame,)), max_bytes=len(frame), media_type=MATERIAL_RECORDS_MEDIA)


def stage_object_root(owner, store, raw):
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    reply = owner.objects.stage_material(raw, store=store, bounds=store._bounds)
    root = material_root(store, {'object': reply['value']},
                         materials=(decode_record_material_reference(reply['material_ref']),))
    return reply['value'], root

def scope(run, store, parent, target, *, batch, mode, occurrence='writer', input_root=None):
    work = identity('work')
    key = write_scope_id(parent.action_id, occurrence, work, 0)
    # The read-only inspector must not recreate or read legitimately retired
    # input bodies. The original target preparation below still uses real rows.
    old = input_root or ArtifactRef('f' * 64, 100, store.store_id, 'f' * 64, 'application/x-demiflow-records-v1')
    options = dict(mode=mode, commit_scope='batch' if batch else 'whole')
    body = dict(schema=WRITE_SCHEMA, scope=options['commit_scope'], work_id=work,
        partition='part', invocation=_invocation(occurrence, work, 0), ordinal=0,
        manifest=asdict(old), eoi=not batch)
    if batch:
        from demiflow.execution.outputs.write_batches import BATCH_SCHEMA
        members = dict(schema=BATCH_SCHEMA, finish=False, rows=1, selected=None, data_ref=asdict(old))
        raw = document(members)
        body['manifest'] = asdict(store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json'))
        declaration = dict(schema=WRITE_SCHEMA, node_id=occurrence, sink_id=occurrence, request=body,
            request_key=identity(body), target=target, write_options=options,
            reference=None, previous_scope=None, no_effect=None, batch=members)
    else:
        declaration = dict(schema=WRITE_SCHEMA, node_id=occurrence, request=body, target=target, options=options)
    run.journal.bind_commit_scope(run.fence, key, parent.action_id, declaration)
    return RunAction(run, key, declaration), work


def inspect_original(run, store, parent, action, fact, *, wrong_parent=False, changed_prepared=False):
    deadline = time.monotonic() + 10
    reader = _ReadonlyJournal(run.directory, attempt=run.attempt, deadline=deadline)
    observed = observation_action(reader, action.action_id, action.declaration)
    # Exact requested15 readonly stop callback. This component does not claim
    # the public maintenance consumer has migrated before its provider commit.
    observed.context.check_stop = lambda: _check_deadline(deadline)
    prepared = fact['prepared']['sinks']
    if changed_prepared:
        prepared = {**prepared, 'another': {}}
    before = run.journal.execution_commit(fact['commit_id'])
    result = inspect_write_history(observed, prepared, sink_ids=fact['intent']['sinks'],
        store=store, bounds=store._bounds, make_context=lambda: commit_write_context(observed, fact['commit_id']),
        parent_action_id='wrong-parent' if wrong_parent else parent.action_id)
    assert run.journal.execution_commit(fact['commit_id']) == before
    return result


@pytest.mark.parametrize('target_kind', ['file', 'lance'])
@pytest.mark.parametrize('state', ['prepared', 'published', 'acked'])
def test_current_whole_history_uses_original_native_proof_only(tmp_path, monkeypatch, target_kind, state):
    from demiflow.data.datasink import FileWriteTarget
    from demiflow.execution.outputs.file_sink import FileSink
    from demiflow.execution.outputs.lance_sink import LanceSink
    with _output_store(tmp_path) as (run, store, port):
        target = (FileWriteTarget('json', str(tmp_path / 'output.json')) if target_kind == 'file'
                  else LanceWriteSpec(str(tmp_path / 'output.lance'), mode='create'))
        declared = target.declaration() if target_kind == 'file' else describe(target)
        action, work = scope(run, store, port._action, declared, batch=False, mode='create')
        sink = FileSink(action, target, mode='create') if target_kind == 'file' else LanceSink(action, target)
        coordinator = CommitCoordinator(action)
        fact = run.journal.begin_commit(run.fence, action.action_id, 1, dict(
            position=SourcePosition(work, 1).to_dict(), sinks=[target_kind], states=[], requires_ack=False))
        context = coordinator._context(fact['commit_id'])
        prepared = sink.prepare([pa.table({'id': [1]})], context)
        run.journal.prepare_commit(run.fence, fact['commit_id'], dict(sinks={target_kind: prepared}, state={}))
        expected = None
        if state == 'published':
            expected = sink.commit(prepared, context)
        elif state == 'acked':
            expected = coordinator.recover({target_kind: sink})[0]['receipts'][target_kind]
        fact = run.journal.execution_commit(fact['commit_id'])
        def forbidden(*args, **kwargs):
            raise AssertionError('History inspection cannot prepare or publish')
        monkeypatch.setattr(type(sink), 'prepare', forbidden)
        monkeypatch.setattr(type(sink), 'commit', forbidden)
        assert inspect_original(run, store, port._action, action, fact) == expected
        with pytest.raises((PublicationMismatch, DataflowError), match='parent|another action'):
            inspect_original(run, store, port._action, action, fact, wrong_parent=True)
        with pytest.raises(PublicationMismatch, match='prepared commit'):
            inspect_original(run, store, port._action, action, fact, changed_prepared=True)


@pytest.mark.parametrize('material', [False, True])
def test_current_fixed_batch_history_verifies_original_recorded_native_receipt(tmp_path, monkeypatch, material):
    from demiflow.collect.document_library import DocumentLibrary
    from demiflow.collect.document_library_target import DocumentLibraryTarget
    from demiflow.collect.document_publication import DocumentPublicationSink
    from demiflow.execution.outputs.lance_sink import _BatchSink, LanceSink
    from demiflow import data
    target = (DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index.sqlite', tmp_path / 'objects'), 'request',
                    max_bytes=4096, max_document_bytes=4096, max_receipt_bytes=4096, index_cache_mb=1)
              if material else LanceWriteSpec(str(tmp_path / 'output.lance'), mode='create', commit_scope='batch'))
    context = (sealed_output_store(tmp_path, data.from_items([{}]).write(target, mode='append'))
               if material else _output_store(tmp_path))
    with context as (run, store, port):
        declared = target.recovery_identity() if material else describe(target)
        root = material_root(store, {}) if material else None
        action, work = scope(run, store, port._action, declared, batch=True, mode='append' if material else 'create',
                             occurrence=port.occurrence if material else 'writer', input_root=root)
        sink_id = action.declaration['sink_id']
        sink = _BatchSink(action, action.declaration, store=store, bounds=port._bounds,
                          parent_action_id=port._action.action_id)
        try:
            rows = iter([{}]) if material else [pa.table({'id': [1]})]
            fact = CommitCoordinator(action).commit(1, outputs={sink_id: (sink, rows)},
                                                    position=SourcePosition(work, 1))
        finally:
            sink.close()
        def forbidden(*args, **kwargs):
            raise AssertionError('History inspection cannot prepare or publish')
        for cls in (_BatchSink, DocumentPublicationSink if material else LanceSink):
            monkeypatch.setattr(cls, 'prepare', forbidden)
            monkeypatch.setattr(cls, 'commit', forbidden)
        if root is not None:
            read = store.read
            def without_retired_input(ref, **kwargs):
                assert ref != root, 'History reopened the original input body'
                return read(ref, **kwargs)
            monkeypatch.setattr(store, 'read', without_retired_input)
        assert inspect_original(run, store, port._action, action, fact) == fact['receipts'][sink_id]


def test_historical_stream_scope_keeps_full_original_wrapper_without_writer_revival(tmp_path, monkeypatch):
    from demiflow.execution.outputs.lance_sink import _BatchSink
    with _output_store(tmp_path) as (run, store, port):
        raw = b'[]'
        batch = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-stream-lance-batch')
        request = dict(schema='demiflow.stream_lance.v3', invocation='original-invocation', ordinal=0,
            partition='part', records=[], selected=[], batch=asdict(batch), finish=True)
        declaration = dict(schema=request['schema'], node_id='writer', request=request,
            request_key=identity(request), fresh=[], spec=None, schema_identity='schema', reference=None)
        run.journal.bind_commit_scope(run.fence, 'legacy-scope', port._action.action_id, declaration)
        action = RunAction(run, 'legacy-scope', declaration)
        fact = run.journal.begin_commit(run.fence, action.action_id, 1,
            dict(position=SourcePosition('work', 1).to_dict(), sinks=['lance'], states=[], requires_ack=False))
        prepared = dict(native=None, reference=None, request_key=declaration['request_key'])
        run.journal.prepare_commit(run.fence, fact['commit_id'], dict(sinks={'lance': prepared}, state={}))
        fact = run.journal.execution_commit(fact['commit_id'])
        def forbidden(*args, **kwargs):
            raise AssertionError('Legacy scope is read-only')
        monkeypatch.setattr(_BatchSink, 'commit', forbidden)
        monkeypatch.setattr(_BatchSink, 'prepare', forbidden)
        assert inspect_original(run, store, port._action, action, fact) == dict(
            commit_id=fact['commit_id'], sink_id='lance', status='committed', data=prepared)


@pytest.mark.parametrize('owned_objects', [False, True])
def test_current_callback_history_uses_original_receipt_without_loading_business_target(tmp_path, owned_objects):
    from demiflow.data.datasink import WriteResult
    from demiflow.execution.outputs.sinks import _CallbackSink
    calls = []
    class Target:
        def recovery_identity(self):
            return {'name': 'original-callback'}
        def write(self, blocks, context):
            calls.append(context.commit_id)
            return WriteResult(written_rows=1)
    with (sealed_output_store(tmp_path) if owned_objects else _output_store(tmp_path)) as (run, store, port):
        target = Target()
        action, work = scope(run, store, port._action, target.recovery_identity(), batch=False, mode='append')
        sink = _CallbackSink(target, action, sink_id='callback')
        rows = pa.table({'id': [1]})
        if owned_objects:
            from demiflow.execution.outputs.object_sink import ObjectRowsSink, object_rows_for_write_scope, write_scope_deadline
            owner = ObjectRowsSink(port._action, object_specs={str(tmp_path / 'assets'): 4096})
            port._action.object_sinks = owner.object_sinks
            ref, root = stage_object_root(owner, store, b'original callback object')
            rows = pa.Table.from_pylist([{'id': 1, 'object': ref}])
            sink = object_rows_for_write_scope(port._action, action, sink,
                material_roots=(root,), bounds=store._bounds,
                deadline=write_scope_deadline(run, store._bounds))
        fact = CommitCoordinator(action).commit(1, outputs={'callback': (sink, iter((rows,)))},
                                                position=SourcePosition(work, 1))
        assert inspect_original(run, store, port._action, action, fact) == fact['receipts']['callback']
        assert calls == [fact['commit_id']]


def test_current_empty_selection_history_never_opens_target(tmp_path, monkeypatch):
    from demiflow.execution.outputs.write_projection import NoEffectSink
    with _output_store(tmp_path) as (run, store, port):
        spec = LanceWriteSpec(str(tmp_path / 'not-created.lance'), mode='append')
        action, work = scope(run, store, port._action, describe(spec), batch=False, mode='append')
        sink = NoEffectSink(action, 'lance')
        fact = CommitCoordinator(action).commit(1, outputs={'lance': (sink, ())},
                                                position=SourcePosition(work, 1))
        def forbidden(*args, **kwargs):
            raise AssertionError('Empty selection does not inspect or create a target')
        monkeypatch.setattr('demiflow.execution.outputs.lance_sink.open_lance_dataset', forbidden)
        assert inspect_original(run, store, port._action, action, fact) == fact['receipts']['lance']


def test_current_object_history_checks_native_target_beside_object_receipts(tmp_path, monkeypatch):
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.outputs.object_sink import ObjectRowsSink, object_rows_for_write_scope, write_scope_deadline
    with sealed_output_store(tmp_path) as (run, store, port):
        owner = ObjectRowsSink(port._action, object_specs={str(tmp_path / 'assets'): 4096})
        port._action.object_sinks = owner.object_sinks
        ref, root = stage_object_root(owner, store, b'original object')
        rows = pa.Table.from_pylist([{'id': 1, 'object': ref}])
        spec = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        action, work = scope(run, store, port._action, describe(spec), batch=False, mode='create')
        sink = object_rows_for_write_scope(port._action, action, LanceSink(action, spec),
            material_roots=(root,), bounds=store._bounds,
            deadline=write_scope_deadline(run, store._bounds))
        fact = CommitCoordinator(action).commit(1, outputs={'lance': (sink, iter((rows,)))},
                                                position=SourcePosition(work, 1))
        assert inspect_original(run, store, port._action, action, fact) == fact['receipts']['lance']
        # Original object receipt + ledger receipt cannot replace the native
        # target inspector's evidence that this same effect is still present.
        monkeypatch.setattr(LanceSink, 'inspect', lambda *args: None)
        with pytest.raises(PublicationMismatch, match='native target'):
            inspect_original(run, store, port._action, action, fact)
