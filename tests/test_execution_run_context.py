"""Run ownership borrows 07 only after the original resource recovery succeeds."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
import time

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


def test_source_recovery_orchestration_captures_before_current_action_binding(tmp_path, monkeypatch):
    """Entry ordering uses real claims/15 reads; 13's proof is an explicit seam."""
    from demiflow.execution.checkpoint import history
    captured = []
    def capture(run, *, bounds):
        assert not run.active and not run._execution_control_ready
        assert run._execution_shares is None
        assert run.execution_binding[:3] == (run.ref.run_id, run.attempt, run.fence)
        original_ids = run.journal.native_recovery_action_ids(run.fence, bounds=bounds)
        snapshot = object()  # Only 13 interprets the actual snapshot shape.
        captured.append((run, original_ids, snapshot, bounds))
        return snapshot
    monkeypatch.setattr(history, 'capture_run_source_recovery', capture, raising=False)
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run') as first:
        reference = first.ref
        assert captured[-1][1] == ()
        first.journal.bind_execution_action(first.fence, 'prior-action', {})
        assert first._source_recovery_snapshot is captured[-1][2]
        raise Interrupted()
    with pytest.raises(RecoveryContractError, match='unconfirmed actions'), RunContext.resume(reference) as resumed:
        assert captured[-1][1] == ('prior-action',)
        resumed.journal.bind_execution_action(resumed.fence, 'current-action', {})
        assert captured[-1][1] == ('prior-action',)
        assert resumed._source_recovery_snapshot is captured[-1][2]
        state = resumed.get_execution_shares(bounds=_bounds(resumed))
        assert resumed._source_window_recovery_pending
        assert state._source_window_recovery_pending


def test_source_recovery_orchestration_retains_gate_on_proof_error_and_retries(tmp_path, monkeypatch):
    """This tests 01/07 gate wiring, not 13's material authentication."""
    from demiflow.execution.checkpoint import history
    snapshot, calls = object(), []
    monkeypatch.setattr(history, 'capture_run_source_recovery',
                        lambda run, *, bounds: snapshot, raising=False)
    def proof(run, *, snapshot, bounds):
        calls.append((snapshot, bounds))
        if len(calls) == 1:
            raise DataflowError('CAPACITY_PENDING', 'original material disposition unresolved')
    monkeypatch.setattr(history, 'assert_run_source_recovery', proof, raising=False)
    with RunContext.start(tmp_path / 'run') as run:
        state = run.get_execution_shares(bounds=_bounds(run))
        assert state._source_window_recovery_pending
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            run.confirm_source_window_recovery()
        assert run._source_window_recovery_pending and state._source_window_recovery_pending
        run.confirm_source_window_recovery()
        run.confirm_source_window_recovery()
        assert len(calls) == 2
        assert all(value is snapshot and bounds is run._run_control_bounds
                   for value, bounds in calls)
        assert not run._source_window_recovery_pending and not state._source_window_recovery_pending


def test_source_recovery_orchestration_cannot_open_after_closing_starts(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import history
    monkeypatch.setattr(history, 'capture_run_source_recovery',
                        lambda run, *, bounds: object(), raising=False)
    def closing(run, *, snapshot, bounds):
        # Closing can begin while the original material reads run outside 01's
        # lifecycle lock. A completed proof cannot reverse that transition.
        with run._lifecycle_lock:
            run._closing = True
            run._execution_control_ready = False
    monkeypatch.setattr(history, 'assert_run_source_recovery', closing, raising=False)
    with RunContext.start(tmp_path / 'run') as run:
        state = run.get_execution_shares(bounds=_bounds(run))
        try:
            with pytest.raises(RecoveryContractError, match='active run'):
                run.confirm_source_window_recovery()
            assert run._source_window_recovery_pending and state._source_window_recovery_pending
        finally:
            run._closing = False  # Let the real owner perform its actual exit.
            run._execution_control_ready = True


def test_source_recovery_orchestration_capture_failure_never_opens_action_entry(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import history
    def capture(run, *, bounds):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'original inventory unavailable')
    monkeypatch.setattr(history, 'capture_run_source_recovery', capture, raising=False)
    run = RunContext.start(tmp_path / 'run')
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        run.__enter__()
    assert not run.active and not run._execution_control_ready
    assert run._source_window_recovery_pending and run._execution_shares is None
    assert run._lease is None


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
        assert run.get_request_shares(bounds=bounds) is None
        assert run.get_execution_shares(bounds=bounds) is state
        assert run.journal.source_binding('execution-control-origin') is None
        assert run.get_execution_shares(bounds=replace(bounds, max_nodes=1)) is state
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


@pytest.mark.parametrize('limits,mode', [
    (None, 'target'),
    ({'checkpoint_unconfirmed_rows': 7, 'checkpoint_unconfirmed_bytes': 4096}, 'hard'),
])
def test_source_window_uses_frozen_original_run_limits_before_any_action_borrows(tmp_path, limits, mode):
    with RunContext.start(tmp_path / 'run', limits=limits) as run:
        original = run.journal.recovery_identity()['limits']
        capacity = {'rows': original['checkpoint_unconfirmed_rows'],
                    'bytes': original['checkpoint_unconfirmed_bytes']}
        bounds = _bounds(run)
        assert run._execution_shares is None
        assert run._source_window_limits['byte_mode'] == mode
        assert run._source_window_limits['headroom_bytes'] == 0
        with pytest.raises(TypeError):
            run._source_window_limits['bytes'] = 2 * capacity['bytes']
        # Neither a later mutable limits view nor the first caller's graph or
        # row budget can replace the original run's single shared window.
        run.limits = {**run.limits, 'checkpoint_unconfirmed_rows': 1,
                      'checkpoint_unconfirmed_bytes': 1}
        state = run.get_execution_shares(bounds=replace(bounds, max_nodes=1))
        assert state.source_window_capacity == capacity
        with pytest.raises(TypeError):
            state.source_window_capacity['bytes'] = capacity['bytes'] + bounds.max_row_bytes
        assert run.get_execution_shares(bounds=bounds) is state
        assert state.source_window_capacity == capacity
        assert state.node_groups == {}
        assert (state.run_id, state.fence, state.quota_epoch) == (run.ref.run_id, run.fence, run.attempt)
        assert run.journal.recovery_identity()['limits'] == original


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
                run.commit_control_bindings({'b': 'second', 'c': 'third'}, bounds=limited)
            assert run.control_declarations == {'a': 'first'}
        with pytest.raises(DataflowError):
            run.commit_control_bindings({'b': True}, bounds=bounds)
        assert run.control_declarations == {'a': 'first'}


def test_distinct_action_budgets_share_original_run_control_ceiling(tmp_path):
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(node_groups={'a': 1, 'b': 2})) as run:
        original = _bounds(run)
        small = replace(original, max_nodes=1, max_control_bytes=128, max_resident_bytes=1024)
        large = replace(original, max_nodes=8, max_control_bytes=1024, max_resident_bytes=8192)
        first = run.get_execution_shares(bounds=small)
        assert first._bounds == original and dict(first.node_groups) == {'a': 1, 'b': 2}
        assert run.get_execution_shares(bounds=large) is first
        assert run.commit_control_bindings({'first-token': 'first-node'}, bounds=small)
        assert run.commit_control_bindings({'second-token': 'second-node'}, bounds=large)
        assert run.commit_control_bindings({'third-token': 'third-node'}, bounds=small)
        assert len(run.control_declarations) == 3


def test_larger_action_budget_cannot_expand_original_run_node_table(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        original = _bounds(run)
        broader = replace(original, max_nodes=original.max_nodes + 1)
        members = {'token-' + str(i): 'node-' + str(i) for i in range(original.max_nodes)}
        assert run.commit_control_bindings(members, bounds=broader)
        with pytest.raises(DataflowError, match='original node bound'):
            run.commit_control_bindings({'extra-token': 'extra-node'}, bounds=broader)
        assert len(run.control_declarations) == original.max_nodes


def test_larger_action_budget_cannot_expand_original_run_byte_table(tmp_path):
    with RunContext.start(tmp_path / 'run', limits={'max_control_bytes': 1024**2}) as run:
        original = _bounds(run)
        broader = replace(original, max_control_bytes=2 * original.max_control_bytes)
        assert run.get_execution_shares(bounds=broader)._bounds.max_control_bytes == 1024**2
        def members(start, end):
            return {str(i).zfill(128): ('node-' + str(i)).ljust(128, 'x') for i in range(start, end)}
        assert run.commit_control_bindings(members(0, 2048), bounds=broader)
        with pytest.raises(DataflowError, match='control byte bound'):
            run.commit_control_bindings(members(2048, 4096), bounds=broader)
        assert len(run.control_declarations) == 2048


def _never_called_control_compile(row):
    raise AssertionError('compilation must not invoke business code')


def test_sdk_actions_with_different_graph_budgets_lower_commit_and_place_with_one_run_table(tmp_path):
    from demiflow import data
    from demiflow.execution.compiler_support.dataflow_compile_inputs import compile_inputs
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from demiflow.execution.executors.dataflow_api import make_action_request
    never_called = _never_called_control_compile
    from test_runtime_v3_p import _constants, _host

    groups = {'group-' + str(i): 2 for i in range(12)}
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(node_groups=groups),
                          limits={'memory_bytes': 512 * 1024**2}) as run:
        policy, original = resolve_runtime_policy({}, run.limits, provider='local')
        large, small = replace(original, max_nodes=16), replace(original, max_nodes=3)
        many = data.range(3)
        for _ in range(8):
            many = many.map(never_called, node_concurrency=2, concurrency_group='group-0')
        with run.action({'kind': 'run', 'purpose': 'compile larger original graph'}) as first:
            request = make_action_request(many._executor, many._source, many._plan,
                                          kind='run', arguments={})
            assert request.action is first and request.worker_host_ref is run.worker_host
            compiled = lower_action(request, bounds=large, inputs=compile_inputs(request,
                control_declarations=run.control_declarations, node_groups=run.execution.node_groups))
            assert len(compiled.control_bindings) == 8
            assert run.commit_control_bindings(compiled.control_bindings, bounds=large)
            state = run.get_execution_shares(bounds=large)
            first.complete({'compile_only': True})
        one = data.range(2).map(never_called, node_concurrency=1, concurrency_group='group-1')
        with run.action({'kind': 'run', 'purpose': 'compile smaller subsequent graph'}) as second:
            request = make_action_request(one._executor, one._source, one._plan,
                                          kind='run', arguments={})
            assert request.action is second and request.worker_host_ref is run.worker_host
            compiled = lower_action(request, bounds=small, inputs=compile_inputs(request,
                control_declarations=run.control_declarations, node_groups=run.execution.node_groups))
            assert len(compiled.graph.nodes) == 3 and len(compiled.control_bindings) == 1
            assert run.commit_control_bindings(compiled.control_bindings, bounds=small)
            assert len(run.control_declarations) == 9
            assert run.get_execution_shares(bounds=small) is state
            # Preserve the original range(2), including its real finite source
            # proof; an empty synthetic items snapshot is not this SDK input.
            snapshots = tuple(snapshot_source(one._source, action=second, store=None,
                bounds=small, source_id=occurrence, policy=policy) for occurrence in compiled.graph.sources)
            splits = tuple(split for snapshot in snapshots for split in plan_source_splits(
                snapshot, one._source, target_partitions=1, bounds=small, required_domain='local'))
            physical = compile_physical_dataflow(compiled.graph, snapshots, splits, policy=policy,
                bounds=small, hosts=(_host(),), constants_ref=_constants(), node_groups=run.execution.node_groups,
                execution=run.execution)
            assert physical.bounds.max_nodes == 3
            assert physical.schema == 'demiflow.physical_dataflow.v9'
            second.complete({'compile_only': True})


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
    def unconfirmed(journal, configuration, fence, *, preserve_jobs=False, deadline,
                    file_slots, control_memory, max_bytes):
        assert time.monotonic() < deadline <= time.monotonic() + configuration['limits']['cancel_grace_s']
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
    def recover(journal, configuration, fence, *, preserve_jobs=False, deadline,
                file_slots, control_memory, max_bytes):
        assert not resumed._execution_control_ready and resumed._execution_shares is None
        assert time.monotonic() < deadline <= time.monotonic() + configuration['limits']['cancel_grace_s']
        result = real(journal, configuration, fence, preserve_jobs=preserve_jobs, deadline=deadline,
                      file_slots=file_slots, control_memory=control_memory, max_bytes=max_bytes)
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
