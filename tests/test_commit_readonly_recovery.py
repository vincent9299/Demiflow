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
