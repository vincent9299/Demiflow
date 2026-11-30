"""Run ownership borrows 07 only after the original resource recovery succeeds."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.scheduler.execution_shares import ExecutionShareState
from demiflow.planning.dataflow_policy import resolve_runtime_policy


class Interrupted(Exception):
    pass


def _bounds(run):
    return resolve_runtime_policy({}, run.limits, provider='local')[1]


def test_node_only_run_lazily_owns_one_authority_and_never_reopens_after_exit(tmp_path):
    run = RunContext.start(tmp_path / 'run')
    assert run._execution_shares is None and not run.directory.exists()
    with pytest.raises(RecoveryContractError, match='active run'):
        run.get_execution_shares(bounds=None)
    with run:
        assert run.execution is None
        bounds = _bounds(run)
        assert run._execution_shares is None
        assert run.journal.source_binding('execution-control-origin') is None
        state = run.get_execution_shares(bounds=bounds)
        assert type(state) is ExecutionShareState and state.node_groups == {}
        assert (state.run_id, state.fence, state.quota_epoch) == (run.ref.run_id, run.fence, run.attempt)
        assert run.request_shares is None
        assert run.get_execution_shares(bounds=bounds) is state
        assert run.journal.source_binding('execution-control-origin') is None
        with pytest.raises(DataflowError, match='bounds changed'):
            run.get_execution_shares(bounds=replace(bounds, max_nodes=bounds.max_nodes - 1))
    with pytest.raises(RecoveryContractError, match='active run'):
        run.get_execution_shares(bounds=bounds)
    assert run._execution_shares is state  # Closing is not a grant refund.


def test_parallel_actions_borrow_same_frozen_run_group_authority(tmp_path):
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(node_groups={'models': 2})) as run:
        bounds, barrier = _bounds(run), Barrier(4)
        def borrow():
            barrier.wait(timeout=5)
            return run.get_execution_shares(bounds=bounds)
        with ThreadPoolExecutor(4) as pool:
            states = list(pool.map(lambda _: borrow(), range(4)))
        assert all(state is states[0] for state in states)
        assert dict(states[0].node_groups) == {'models': 2}


def test_control_binding_snapshot_and_conflicts_are_atomic_and_never_persisted(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        bounds = _bounds(run)
        first_snapshot = run.control_declarations
        first = {'build-token-a': 'canonical-a'}
        assert run.commit_control_bindings(first, bounds=bounds)
        first['build-token-a'] = 'mutated'
        assert first_snapshot == {}
        snapshot = run.control_declarations
        assert dict(snapshot) == {'build-token-a': 'canonical-a'}
        with pytest.raises(TypeError):
            snapshot['build-token-b'] = 'canonical-b'
        assert run.commit_control_bindings({'build-token-a': 'canonical-a'}, bounds=bounds)
        assert not run.commit_control_bindings({'build-token-b': 'canonical-b', 'build-token-a': 'different'}, bounds=bounds)
        assert not run.commit_control_bindings({'build-token-b': 'canonical-a'}, bounds=bounds)
        assert run.control_declarations == snapshot
        assert run.commit_control_bindings({'build-token-b': 'canonical-b'}, bounds=bounds)
        assert snapshot == {'build-token-a': 'canonical-a'}
        run.record_execution_control_admission()
        run.record_execution_control_admission()
        assert run.journal.source_binding('execution-control-origin') == {
            'schema': 'demiflow.execution-control-origin.v1', 'run_id': run.ref.run_id}
        with run.journal._connection() as db:
            durable = '\n'.join(db.iterdump())
        assert 'build-token-a' not in durable and 'canonical-a' not in durable


def test_simultaneous_binding_conflict_has_one_winner_and_no_partial_increment(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        bounds, barrier = _bounds(run), Barrier(2)
        def commit(suffix):
            barrier.wait(timeout=5)
            return run.commit_control_bindings({'shared-build': 'canonical-' + suffix,
                                                'exclusive-' + suffix: 'only-' + suffix}, bounds=bounds)
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(commit, ('a', 'b')))
        assert sorted(results) == [False, True]
        winner = 'a' if results[0] else 'b'
        assert dict(run.control_declarations) == {'shared-build': 'canonical-' + winner,
                                                  'exclusive-' + winner: 'only-' + winner}


def test_binding_node_and_byte_budgets_reject_without_changing_snapshot(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        bounds = _bounds(run)
        assert run.commit_control_bindings({'a': 'first'}, bounds=bounds)
        for limited in (replace(bounds, max_nodes=1), replace(bounds, max_control_bytes=8)):
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                run.commit_control_bindings({'b': 'second'}, bounds=limited)
            assert run.control_declarations == {'a': 'first'}
        with pytest.raises(DataflowError):
            run.commit_control_bindings({'b': True}, bounds=bounds)
        assert run.control_declarations == {'a': 'first'}


@pytest.mark.parametrize('admitted', [False, True])
@pytest.mark.parametrize('external', [False, True])
def test_failed_original_resource_recovery_cannot_create_fresh_authority(tmp_path, monkeypatch, admitted, external):
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run') as original:
        reference = original.ref
        if admitted:
            original.record_execution_control_admission()
        raise Interrupted()
    if external:
        journal = RunJournal(reference.directory)
        status = journal.execution_status()
        journal.begin_attempt(expected_attempt=status['attempt'], expected_revision=status['revision'])
        resumed = RunContext.attach(journal)
    else:
        resumed = RunContext.resume(reference)
    from demiflow.execution.hosts import execution_recovery
    def unconfirmed(journal, configuration, fence, *, preserve_jobs=False):
        assert preserve_jobs and configuration['run_id'] == reference.run_id
        assert not resumed.active and not resumed._execution_control_ready
        assert resumed._execution_shares is None
        raise RecoveryContractError('original physical exit remains unconfirmed')
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', unconfirmed)
    with pytest.raises(RecoveryContractError, match='physical exit'):
        resumed.__enter__()
    assert resumed._execution_shares is None and not resumed._execution_control_ready
    assert resumed._lease is None
    with pytest.raises(RecoveryContractError, match='active run'):
        resumed.get_execution_shares(bounds=_bounds(original))
    with pytest.raises(RecoveryContractError, match='cannot be reused'):
        resumed.__enter__()


def test_recovery_rebuilds_only_memory_ids_after_actual_original_cleanup_path(tmp_path, monkeypatch):
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run') as original:
        reference, bounds = original.ref, _bounds(original)
        state = original.get_execution_shares(bounds=bounds)
        assert original.commit_control_bindings({'random-build-token': 'canonical-node'}, bounds=bounds)
        original.record_execution_control_admission()
        raise Interrupted()
    resumed = RunContext.resume(reference)
    from demiflow.execution.hosts import execution_recovery
    real, observed = execution_recovery.recover_execution_resources, []
    def recover(journal, configuration, fence, *, preserve_jobs=False):
        assert not resumed._execution_control_ready and resumed._execution_shares is None
        result = real(journal, configuration, fence, preserve_jobs=preserve_jobs)
        observed.append((configuration['run_id'], preserve_jobs))
        return result
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', recover)
    with resumed:
        assert observed == [(reference.run_id, True)]
        assert resumed.attempt == 2 and resumed._execution_control_ready
        assert not resumed.control_declarations and resumed._execution_shares is None
        assert resumed.get_execution_shares(bounds=bounds) is not state
        assert resumed._execution_shares.quota_epoch == 2
        assert resumed.journal.source_binding('execution-control-origin') == {
            'schema': 'demiflow.execution-control-origin.v1', 'run_id': reference.run_id}
    with pytest.raises(RecoveryContractError, match='cannot be reused'):
        resumed.__enter__()
    assert resumed.journal.execution_status()['attempt'] == 2


def test_changed_protocol_origin_refuses_control_admission_without_creating_state(tmp_path):
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run') as original:
        reference = original.ref
        original.journal.bind_source(original.fence, 'execution-control-origin', {
            'schema': 'demiflow.execution-control-origin.v1', 'run_id': 'another-run'})
        raise Interrupted()
    resumed = RunContext.resume(reference)
    with pytest.raises(RecoveryContractError, match='admission binding'):
        resumed.__enter__()
    assert resumed._execution_shares is None and not resumed._execution_control_ready


def test_run_exit_stops_new_control_before_original_resource_cleanup(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        bounds = _bounds(run)
        state = run.get_execution_shares(bounds=bounds)
        observed = []
        def cleanup():
            with pytest.raises(RecoveryContractError, match='active run'):
                run.get_execution_shares(bounds=bounds)
            with pytest.raises(RecoveryContractError, match='active run'):
                run.record_execution_control_admission()
            observed.append(True)
        run._finish_worker_hosts = cleanup
    assert observed == [True] and run._execution_shares is state
