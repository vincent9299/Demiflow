"""Original selected child publications inspect through the neutral 12 facade."""
from dataclasses import asdict
import time

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.recovery_contract import SourcePosition, identity, RecoveryContractError
from demiflow.execution.journal.publication_facts import inspect_write_receipt, observation_context
from demiflow.execution.journal.run_reader import _ReadonlyJournal
from demiflow.execution.outputs.write_operator import WRITE_SCHEMA, write_scope_id, _invocation
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.seal.program_identity import describe
from test_module_14_runtime_fixture import prepared


@pytest.mark.parametrize('target_kind', ['file', 'lance'])
@pytest.mark.parametrize('state', ['prepared', 'published', 'acked'])
def test_selected_child_uses_original_parent_and_reads_without_publish(tmp_path, monkeypatch, target_kind, state):
    from demiflow.data.datasink import FileWriteTarget
    from demiflow.execution.outputs.file_sink import FileSink
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.lance.model import LanceWriteSpec
    target = (FileWriteTarget('json', str(tmp_path / 'output.json')) if target_kind == 'file'
              else LanceWriteSpec(str(tmp_path / 'output.lance'), mode='create'))
    # Receipt inspection needs an admitted write parent. Its checkpoint,
    # terminal spool and native publication share the same storage ceiling;
    # the historical 64 MiB fixture cannot contain all three reservations.
    with prepared(tmp_path, data.range(1).write(target, mode='create'),
                  limits={'max_scratch_bytes': 128 << 20, 'max_control_bytes': 9 << 20},
                  options={'max_active_workers': 2, 'fusion': True}) as execution:
        parent = execution._action
        run, journal = parent.context, parent.context.journal
        occurrence, = (node.occurrence_id for node in execution._graph.nodes if node.kernel.kind == 'WriteOp')
        work = identity('original-work')
        key = write_scope_id(parent.action_id, occurrence, work, 0)
        old = ArtifactRef('f' * 64, 10, execution._store.store_id, 'f' * 64, 'application/x-demiflow-records-v1')
        request = dict(schema=WRITE_SCHEMA, scope='whole', work_id=work, partition='part',
            invocation=_invocation(occurrence, work, 0), ordinal=0, manifest=asdict(old), eoi=True)
        declaration = dict(schema=WRITE_SCHEMA, node_id=occurrence, request=request,
            target=target.declaration() if target_kind == 'file' else describe(target),
            options=dict(mode='create', commit_scope='whole'))
        journal.bind_commit_scope(run.fence, key, parent.action_id, declaration)
        action = RunAction(run, key, declaration)
        sink = FileSink(action, target, mode='create') if target_kind == 'file' else LanceSink(action, target)
        coordinator = CommitCoordinator(action)
        fact = journal.begin_commit(run.fence, key, 1, dict(position=SourcePosition(work, 1).to_dict(),
            sinks=[target_kind], states=[], requires_ack=False))
        context = coordinator._context(fact['commit_id'])
        preparation = sink.prepare([pa.table({'id': [1]})], context)
        journal.prepare_commit(run.fence, fact['commit_id'], dict(sinks={target_kind: preparation}, state={}))
        expected = None
        if state == 'published':
            expected = sink.commit(preparation, context)
        elif state == 'acked':
            expected = coordinator.recover({target_kind: sink})[0]['receipts'][target_kind]
        before = journal.path.read_bytes()
        fact_before = journal.execution_commit(fact['commit_id'])
        def forbidden(*args, **kwargs):
            pytest.fail('History inspection attempted prepare or commit')
        with monkeypatch.context() as patch:
            patch.setattr(type(sink), 'prepare', forbidden)
            patch.setattr(type(sink), 'commit', forbidden)
            reader = _ReadonlyJournal(run.directory, attempt=run.attempt, deadline=time.monotonic() + 10)
            assert inspect_write_receipt(reader, key) == expected
        assert journal.path.read_bytes() == before
        assert journal.execution_commit(fact['commit_id']) == fact_before


def test_observation_context_keeps_original_read_deadline(tmp_path):
    from test_module_15_typed_closures import stored
    with stored(tmp_path) as (journal, _, _):
        reader = _ReadonlyJournal(journal.directory, attempt=1, deadline=time.monotonic() + 10)
        context = observation_context(reader)
        context.check_stop()
        reader.deadline = time.monotonic() - 1
        with pytest.raises(RecoveryContractError, match='deadline'):
            context.check_stop()
        assert context.fence == 'observation-only'
