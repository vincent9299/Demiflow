"""Original journal/native F scopes are reconciled without inventing an E cut.

These tests compose actual RunContext, FileSink, CommitCoordinator and original
scope records. The phase/target binding is supplied directly; they do not claim
normal Dataset/worker recovery integration.
"""
from dataclasses import asdict
from threading import Lock
from types import SimpleNamespace

import pyarrow as pa
import pytest

from demiflow.data.datasink import FileWriteTarget
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import SEAL_MEDIA_TYPE
from demiflow.execution.contracts.recovery_contract import SourcePosition, identity
from demiflow.execution.outputs.write_operator import (
    GraphWriteService, WRITE_SCHEMA, whole_work_id, write_scope_id, _invocation,
)
from demiflow.execution.outputs.file_sink import FileSink
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.checkpoint.commit import CommitCoordinator
from test_module_12_followthrough import _output_store


@pytest.mark.parametrize('state', ['pending', 'prepared', 'acked'])
def test_whole_preflight_keeps_original_fact_and_never_recreates_retired_input(tmp_path, state):
    target = FileWriteTarget('json', str(tmp_path / 'target.json'))
    with _output_store(tmp_path / 'run') as (run, store, port):
        action = port._action
        action.replaying = True  # Original records below; no reconstructed input.
        stage = SimpleNamespace(stage_id='stage', partitions=('part',))
        physical = SimpleNamespace(plan_id=identity('plan'))
        options = dict(mode='create', commit_scope='whole')
        node = SimpleNamespace(occurrence_id='writer', kernel=SimpleNamespace(configuration={
            **options, 'target': target.declaration(), 'target_kind': 'file'}))
        work = whole_work_id(physical.plan_id, stage.stage_id, 'part')
        scope_id = write_scope_id(action.action_id, 'writer', work, 0)
        # A selected old ACK can outlive its input. This absent original ref
        # must be harmless for ACKed scopes and fatal before unresolved publish.
        original_input = ArtifactRef('f' * 64, 100, store.store_id, 'f' * 64, SEAL_MEDIA_TYPE)
        body = dict(schema=WRITE_SCHEMA, scope='whole', work_id=work, partition='part',
                    invocation=_invocation('writer', work, 0), ordinal=0, manifest=asdict(original_input), eoi=True)
        declaration = dict(schema=WRITE_SCHEMA, node_id='writer', request=body,
                           target=target.declaration(), options=options)
        run.journal.bind_commit_scope(run.fence, scope_id, action.action_id, declaration)
        scope = RunAction(run, scope_id, declaration)
        sink = FileSink(scope, target, mode='create')
        intent = dict(position=SourcePosition(work, 1).to_dict(), sinks=['file'], states=[], requires_ack=False)
        fact = run.journal.begin_commit(run.fence, scope_id, 1, intent)
        if state != 'pending':
            context = CommitCoordinator(scope)._context(fact['commit_id'])
            prepared = sink.prepare([pa.table({'id': [1]})], context)
            run.journal.prepare_commit(run.fence, fact['commit_id'], dict(sinks={'file': prepared}, state={}))
            if state == 'acked':
                CommitCoordinator(scope).recover({'file': sink})
        before = run.journal.latest_execution_commit(scope_id)
        service = GraphWriteService.__new__(GraphWriteService)
        service.action, service.run, service.store, service.bounds = action, run, store, store._bounds
        service.execution = SimpleNamespace(_physical=physical, _graph=SimpleNamespace(edges=(), sources=()))
        service._lock, service._targets, service._batches = Lock(), {'writer': (node, stage, None, None)}, {}
        service._started_targets = set()
        service._whole_target = lambda node: (target, 'file', options, store._bounds, None)
        if state == 'prepared':
            with pytest.raises(DataflowError, match='original record material closure'):
                service.preflight_recovery()
            assert not (tmp_path / 'target.json').exists()
        else:
            service.preflight_recovery()
        assert run.journal.latest_execution_commit(scope_id) == before
        if state == 'acked':
            assert (tmp_path / 'target.json').read_text() == '{"id": 1}\n'
        else:
            assert not (tmp_path / 'target.json').exists()


@pytest.mark.parametrize('state', ['pending', 'prepared', 'acked'])
def test_batch_preflight_reconciles_original_empty_finish_without_a_parent_cut(tmp_path, state):
    import hashlib
    import lance
    from demiflow.execution.outputs.write_batches import GraphWriteBatches, BATCH_SCHEMA
    from demiflow.execution.outputs.lance_sink import _BatchSink
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.seal.program_identity import describe
    from demiflow.lance.model import LanceWriteSpec
    target = tmp_path / 'existing.lance'
    original = lance.write_dataset(pa.table({'id': [1]}), target)
    spec = LanceWriteSpec(str(target), mode='append', schema=original.schema,
                         expected_version=original.version, commit_scope='batch')
    with _output_store(tmp_path / 'run') as (run, store, port):
        action = port._action
        action.replaying = True
        physical = SimpleNamespace(plan_revision=1, sources=())
        stage = SimpleNamespace(stage_id='stage', partitions=('part',))
        node = SimpleNamespace(occurrence_id='writer', kind='operator', kernel=SimpleNamespace(kind='WriteOp', configuration={
            'commit_scope': 'batch', 'batch_size': 1}))
        work = compute_whole_work_id(action.action_id, 1, 'stage', 'part')
        scope_id = write_scope_id(action.action_id, 'writer', work, 0)
        batch = dict(schema=BATCH_SCHEMA, finish=True, rows=0, data_ref=None, selected=None)
        raw = document(batch, store._bounds.max_control_bytes)
        manifest = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
        body = dict(schema=WRITE_SCHEMA, scope='batch', work_id=work, partition='part',
            invocation=_invocation('writer', work, 0), ordinal=0, manifest=asdict(manifest), eoi=False)
        options = dict(mode='append', commit_scope='batch')
        declaration = dict(schema=WRITE_SCHEMA, node_id='writer', sink_id='writer', request=body,
            request_key=hashlib.sha256(document(body, store._bounds.max_control_bytes)).hexdigest(),
            target=describe(spec), write_options=options, reference=dict(uri=spec.uri, version=original.version),
            previous_scope=None, no_effect=dict(reason='finish', previous_scope_key=None,
                previous_commit_id=None, previous_sink_id=None), batch=batch)
        run.journal.bind_commit_scope(run.fence, scope_id, action.action_id, declaration)
        scope = RunAction(run, scope_id, declaration)
        sink = _BatchSink(scope, declaration)
        fact = run.journal.begin_commit(run.fence, scope_id, 1, dict(
            position=SourcePosition(work, 1).to_dict(), sinks=['writer'], states=[], requires_ack=False))
        if state != 'pending':
            prepared = sink.prepare((), CommitCoordinator(scope)._context(fact['commit_id']))
            run.journal.prepare_commit(run.fence, fact['commit_id'], dict(sinks={'writer': prepared}, state={}))
            if state == 'acked':
                CommitCoordinator(scope).recover({'writer': sink})
        service = GraphWriteService.__new__(GraphWriteService)
        service.action, service.run, service.store, service.bounds = action, run, store, store._bounds
        source = SimpleNamespace(occurrence_id='source', kind='source', kernel=SimpleNamespace(configuration={}))
        service.execution = SimpleNamespace(_physical=physical, _graph=SimpleNamespace(
            edges=(SimpleNamespace(producer='source', consumer='writer'),), sources=('source',), nodes=(source, node)))
        service.retain_output, service.confirm_output, service.batch_rows = None, None, 1
        service._lock, service._targets = Lock(), {'writer': (node, stage, None, None)}
        consumer = GraphWriteBatches.__new__(GraphWriteBatches)
        consumer.service, consumer.node, consumer.stage = service, node, stage
        consumer.run, consumer.action, consumer.store, consumer.bounds = run, action, store, store._bounds
        consumer.material, consumer.target, consumer.options = None, spec, options
        consumer.binding = dict(base_version=original.version)
        service._batches = {'writer': consumer}
        service.preflight_recovery()
        actual = run.journal.latest_execution_commit(scope_id)
        assert actual['status'] == 'acked'
        service.preflight_recovery()
        assert run.journal.latest_execution_commit(scope_id) == actual
        assert lance.dataset(target).version == original.version


def test_batch_first_dispatch_uses_original_sealed_predecessor_shape(tmp_path):
    from demiflow.execution.outputs.lance_sink import _BatchSink
    from demiflow.execution.seal.program_identity import describe
    from demiflow.lance.model import LanceWriteSpec
    spec = LanceWriteSpec(str(tmp_path / 'target.lance'), mode='append',
                         schema=pa.schema([('id', pa.int64())]), commit_scope='batch')
    with _output_store(tmp_path / 'run') as (run, store, port):
        declaration = dict(schema=WRITE_SCHEMA, sink_id='writer', target=describe(spec),
            write_options=dict(mode='append', commit_scope='batch'),
            previous_scope=('original-previous-scope', 'a' * 64), reference=None,
            request_key=identity('original request'),
            no_effect=dict(reason='finish', previous_scope_key='original-previous-scope',
                           previous_commit_id='a' * 64, previous_sink_id='writer'),
            batch=dict(finish=True, rows=0, selected=None))
        scope = RunAction(run, 'original-current-scope', declaration)
        run.journal.bind_commit_scope(run.fence, scope.action_id, port._action.action_id, declaration)
        fact = run.journal.begin_commit(run.fence, scope.action_id, 1, dict(
            position=SourcePosition('work', 1).to_dict(), sinks=['writer'], states=[], requires_ack=False))
        context = CommitCoordinator(scope)._context(fact['commit_id'])
        sink = _BatchSink(scope, declaration)
        assert sink.declaration == scope.declaration
        assert sink.prepare((), context)['native'] is None
        # Changing the caller's original mutable value cannot alter admitted
        # state; an actual change to the retained sealed value remains fenced.
        declaration['no_effect']['previous_commit_id'] = 'b' * 64
        assert sink.prepare((), context)['native'] is None
        sink.declaration['previous_scope'][1] = 'c' * 64
        with pytest.raises(DataflowError, match='sealed scope'):
            sink.prepare((), context)


@pytest.mark.parametrize('version', ['v5', 'v7'])
@pytest.mark.parametrize('fault', [None, 'stale', 'different-owner'])
def test_completed_batch_versions_keep_original_checkpoint_authority(version, fault):
    """Strict provider seam: version acceptance alone must not authorize replay."""
    from demiflow.execution.outputs.write_batches import GraphWriteBatches
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
    class OriginalReaderReached(Exception):
        pass
    stage = SimpleNamespace(stage_id='stage', partitions=('partition',))
    work = compute_whole_work_id('action', 0, stage.stage_id, 'partition')
    participant = compute_participant_id(stage.stage_id, 'partition')
    ref = ArtifactRef('a' * 64, 1, 'store', 'a' * 64, 'application/x-demiflow-work-completion-v1')
    image = SimpleNamespace(schema='demiflow.dataflow_recovery_image.' + version,
        cut=SimpleNamespace(final=False), completed_work={work: ref},
        contributions=(SimpleNamespace(participant_id=participant, work_id=work if fault != 'different-owner' else 'other',
                                       completion_ref=ref),))
    def original_reader(received, received_stage):
        assert received is image and received_stage is stage
        raise OriginalReaderReached()
    owner = GraphWriteBatches.__new__(GraphWriteBatches)
    owner.action = SimpleNamespace(action_id='action', replaying=True)
    owner.stage, owner.node = stage, SimpleNamespace(occurrence_id='writer')
    owner.service = SimpleNamespace(execution=SimpleNamespace(_physical=SimpleNamespace(plan_revision=0),
        _checkpoint=SimpleNamespace(is_latest_image=lambda value: value is image and fault != 'stale')),
        writer_completion=original_reader)
    with pytest.raises(OriginalReaderReached if fault is None else DataflowError):
        owner.verify_recovery(image)
