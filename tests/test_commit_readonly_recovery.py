"""ACKed commit recovery verifies original material without exercising write authority."""
import copy

import pytest

from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, SourcePosition
from test_runtime_v3_artifact_accounting import store_fixture


def forbid_write(*args, **kwargs):
    raise AssertionError('ACKed recovery attempted to mutate original facts')


def test_acked_finish_and_paged_recovery_are_readonly(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        owner = CommitCoordinator(port._action)
        facts = [owner.commit(sequence, outputs={}, states={'state': {'sequence': sequence}},
                              position=SourcePosition('input', sequence))
                 for sequence in range(1, 18)]
        assert all(fact['status'] == 'acked' for fact in facts)
        with monkeypatch.context() as frozen:
            for name in ('publication_guard', 'execution_guard', 'publish_receipt', 'confirm_commit',
                         'claim_publication_dispatch', 'execution_commits'):
                frozen.setattr(run.journal, name, forbid_write)
            assert owner._finish(facts[-1], {}, None) == facts[-1]
            assert owner.recover({}) == facts
            # The material is still actually read, rather than skipping the old
            # write path by trusting the ACK flag alone.
            reference = facts[-1]['prepared']['state']['state']
            (run.journal.directory / reference['path']).unlink()
            with pytest.raises((RecoveryContractError, FileNotFoundError)):
                owner._finish(facts[-1], {}, None)


def test_acked_membership_and_ack_contract_are_checked_before_inspection(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        owner = CommitCoordinator(port._action)
        fact = owner.commit(1, outputs={}, states={'state': {'value': 1}},
                            position=SourcePosition('input', 1))
        monkeypatch.setattr(run.journal, 'publication_guard', forbid_write)
        for section in ('sinks', 'state'):
            changed = copy.deepcopy(fact)
            changed['prepared'][section]['foreign'] = {}
            with pytest.raises(RecoveryContractError, match='participant'):
                owner._finish(changed, {}, None)
        with pytest.raises(RecoveryContractError, match='ACK contract'):
            owner._finish(fact, {}, lambda *args: None)
        changed = copy.deepcopy(fact)
        changed['action_id'] = 'foreign'
        with pytest.raises(RecoveryContractError, match='different action'):
            owner._finish(changed, {}, None)


def test_streamed_recovery_decodes_only_requested_original_fact(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        owner = CommitCoordinator(port._action)
        first = None
        for sequence in range(1, 18):
            fact = owner.commit(sequence, outputs={}, states={'state': {'sequence': sequence}},
                                position=SourcePosition('input', sequence))
            first = first or fact
        decoded = []
        original = run.journal.execution_commit
        def read(commit_id):
            decoded.append(commit_id)
            return original(commit_id)
        monkeypatch.setattr(run.journal, 'execution_commit', read)
        monkeypatch.setattr(run.journal, 'execution_commits', forbid_write)
        stream = owner.iter_recover({}, skip_acked=True)
        assert next(stream) == first
        stream.close()
        assert decoded == [first['commit_id']]


def test_latest_historical_checkpoint_reads_one_acked_carrier_with_readonly_pages(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import history
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    from demiflow.execution.journal.run_journal import RunJournal
    with store_fixture(tmp_path) as (run, store, port):
        owner = CommitCoordinator(port._action)
        for sequence in range(1, 18):
            manifest = dict(schema_version=history.CHECKPOINT_MANIFEST_SCHEMA,
                checkpoint_id='checkpoint-' + str(sequence), run_id=run.ref.run_id,
                action_id=port._action.action_id, epoch=1, topology_revision=0, route_epoch=0,
                plan_revision=0, artifact_manifest_ref=None,
                participants=dict(sources=[dict(source_id='source', partition_id='p0')]),
                source_progress=[dict(source_id='source', partition_id='p0', position=dict(next_ordinal=sequence))],
                channel_cuts=[], operator_states=[], inflight=[], sink_receipts=[], seal=dict(sealed=True))
            last = owner.commit(sequence, outputs={}, states={'state': manifest},
                                position=SourcePosition('input', sequence))
        run.journal.begin_commit(run.fence, port._action.action_id, 18,
            {'position': SourcePosition('input', 18).to_dict(), 'states': {}, 'sinks': []})
        reader = _ReadonlyJournal(run.directory)
        reads = []
        original = history._read_carrier
        def carrier(directory, ref, **kwargs):
            reads.append(ref)
            return original(directory, ref, **kwargs)
        with monkeypatch.context() as frozen:
            frozen.setattr(RunJournal, '__init__', forbid_write)
            frozen.setattr(reader, 'execution_commits', forbid_write)
            frozen.setattr(history, '_read_carrier', carrier)
            image = history.latest_checkpoint_image(reader, run.directory, port._action.action_id,
                max_bytes=65536)
        assert image.commit_id == last['commit_id'] and image.cut.sequence == 17
        assert image.source_vector[0].offset == {'next_ordinal': 17}
        assert reads == [{key: last['prepared']['state']['state'][key] for key in ('path', 'sha256', 'bytes')}]
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            history.latest_checkpoint_image(reader, run.directory, port._action.action_id, max_bytes=1)
