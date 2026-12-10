"""Current publications use v4 and transfer their original typed closure."""
from dataclasses import replace

import pytest

from demiflow.data.datasink import FileWriteTarget
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
from demiflow.execution.outputs.file_sink import FileSink
from demiflow.execution.outputs.manifests import PUBLICATION_SCHEMA
from demiflow.execution.outputs.sinks import _DataflowArtifactSink
from test_output_combine_v4 import add, blocks, combine, prepared, whole
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def current_output(store, bounds):
    writer = blocks(store, bounds)
    try:
        add(writer, [0, 1], bounds)
        return dict(combine([prepared(writer, whole(), store, bounds)], [whole()],
                            store, bounds), final=True)
    finally:
        writer.close()


def sink_for(store, port):
    return _DataflowArtifactSink(sink_id='sink', store=store, action=port._action,
                                bounds=port._bounds, configuration={})


def test_current_identity_names_the_current_publication(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        assert sink_for(store, port).recovery_identity() == {
            'format': PUBLICATION_SCHEMA, 'sink_id': 'sink', 'configuration': {}}


def test_current_prepare_rejects_v3_before_creating_or_pinning_anything(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, port):
        old = {'schema': 'demiflow.dataflow_sink_combined.v3', 'sink_id': 'sink',
               'partitions': [], 'total_rows': 0, 'total_bytes': 0, 'columns': None}
        context = CommitCoordinator(port._action)._context('old-input')
        monkeypatch.setattr(store, 'put', lambda *a, **k: pytest.fail('v3 reached the current writer'))
        with pytest.raises(DataflowError) as failure:
            sink_for(store, port).prepare(old, context)
        assert failure.value.code == 'INVALID_CONTRACT'


def test_prepare_adopts_complete_closure_under_original_driver_commit_owner(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        output = current_output(store, port._bounds)
        context = CommitCoordinator(port._action)._context('current-output')
        commands = []
        original = port.artifact
        def observe(command):
            if command.kind == 'retain_closure':
                commands.append(command)
            return original(command)
        monkeypatch.setattr(port, 'artifact', observe)
        value = sink_for(store, port).prepare(output, context)
        root = ArtifactRef(**value['ref'])
        assert len(commands) == 1
        assert commands[0].ref == root and commands[0].owner == context.commit_id
        assert commands[0].allocation_scope_id is None
        assert run.journal.recoverable_driver_closure(root, owner=context.commit_id)


@pytest.mark.parametrize('outcome', ['lost', 'incomplete', 'charged'])
def test_uncertain_adoption_never_returns_prepared_or_releases_its_membership(tmp_path, monkeypatch, outcome):
    with store_fixture(tmp_path) as (run, store, port):
        output = current_output(store, port._bounds)
        context = CommitCoordinator(port._action)._context('uncertain-adoption')
        original = store.retain_closure
        retained = []
        def uncertain(ref, *, owner):
            reply = original(ref, owner=owner)
            retained.append(ref)
            if outcome == 'lost':
                raise UnresolvedCommit('closure response lost')
            return replace(reply, present=False) if outcome == 'incomplete' else replace(reply, charged_bytes=1)
        monkeypatch.setattr(store, 'retain_closure', uncertain)
        sink = sink_for(store, port)
        with pytest.raises((DataflowError, UnresolvedCommit)):
            sink.prepare(output, context)
        assert len(retained) == 1
        assert run.journal.recoverable_driver_closure(retained[0], owner=context.commit_id)
        assert not sink._marker(context).exists()


def test_unpublished_abort_releases_only_its_closure_without_refunding_bytes(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        sink = sink_for(store, port)
        context = CommitCoordinator(port._action)._context('unpublished')
        value = sink.prepare(current_output(store, port._bounds), context)
        root = ArtifactRef(**value['ref'])
        store.retain_closure(root, owner='other-reader')
        before = consumed(run)
        assert run.journal.recoverable_driver_closure(root, owner=context.commit_id)
        sink.abort(value, context)
        sink.abort(value, context)
        assert not run.journal.recoverable_driver_closure(root, owner=context.commit_id)
        assert run.journal.recoverable_driver_closure(root, owner='other-reader')
        assert consumed(run) == before and store.inspect(root)


@pytest.mark.parametrize('state', ['committed', 'unknown-marker'])
def test_internal_committed_or_unknown_publication_keeps_its_closure(tmp_path, state):
    with store_fixture(tmp_path) as (run, store, port):
        sink = sink_for(store, port)
        context = CommitCoordinator(port._action)._context('retain-result')
        value = sink.prepare(current_output(store, port._bounds), context)
        root = ArtifactRef(**value['ref'])
        sink.commit(value, context)
        if state == 'unknown-marker':
            sink._marker(context).write_text('{broken')
            with pytest.raises(UnresolvedCommit):
                sink.abort(value, context)
        else:
            sink.abort(value, context)
        assert run.journal.recoverable_driver_closure(root, owner=context.commit_id)


@pytest.mark.parametrize('state', ['published-before-marker', 'unknown-effect'])
def test_native_failure_keeps_original_finite_input_after_effect_or_unknown(tmp_path, monkeypatch, state):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.outputs.write_operator import GraphWriteService
    from demiflow.execution.journal.run_journal import RunJournal
    observed = {}
    original = GraphWriteService._commit
    def inspect_input(service, command, body, *args, **kwargs):
        ref = ArtifactRef(**body['manifest'])
        observed.update(ref=ref, path=service.store._object_path(ref), scope=command.operation_id)
        try:
            return original(service, command, body, *args, **kwargs)
        finally:
            assert service.store.inspect(ref)
    monkeypatch.setattr(GraphWriteService, '_commit', inspect_input)
    target = tmp_path/'rows.jsonl'
    def unknown(*args):
        raise UnresolvedCommit('native result unknown')
    with pytest.raises(RuntimeError, match='after actual file effect'), RunContext.start(tmp_path/'run') as run, \
            local_execution(worker_mode='thread', workers=3):
        def fault(where, commit_id):
            fact = run.journal.execution_commit(commit_id)
            if where == 'after_sink_commit_before_receipt' and fact['action_id'] != 'action-1':
                if state == 'unknown-effect':
                    monkeypatch.setattr(FileSink, 'inspect', unknown)
                raise RuntimeError('after actual file effect')
        monkeypatch.setattr(commit, 'fault_point', fault)
        data.range(2).write(FileWriteTarget('json', str(target)), mode='overwrite').run()
    assert target.exists() and observed['path'].exists()
    journal = RunJournal(tmp_path/'run')
    fact = journal.latest_execution_commit(observed['scope'])
    assert fact['status'] == 'prepared' and fact['receipts'] == {}
    assert all(c['status'] == 'acked' for c in journal.execution_commits('action-1'))
