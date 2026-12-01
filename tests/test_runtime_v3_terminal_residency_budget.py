"""Optional terminal index space must fit beside the original live payload."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from runtime_v3_resource_scenarios import observe_execution
from test_runtime_v3_durable_residency import LIMITS as ORIGINAL_LIMITS
from test_runtime_v3_terminal_replay_admission import EXECUTION_BYTES

# Preserve row, batch, state and original deadline; the control carrier has its
# own explicit finite budget. Original tiny run rejection is tested separately.
LIMITS = {**ORIGINAL_LIMITS, 'memory_bytes': EXECUTION_BYTES}


def test_terminal_metadata_uses_only_room_after_control_and_payload(tmp_path):
    class StopAfterResult(Exception):
        pass
    with observe_execution(workers=1, memory_bytes=LIMITS['memory_bytes']) as observed:
        with pytest.raises(StopAfterResult):
            with RunContext.start(tmp_path / 'run', limits=LIMITS) as run, _local_execution(workers=1):
                ref = run.ref
                assert data.from_items([{'n': n} for n in range(8)]).take_all(max_rows=1_000_000, max_bytes=1024**3) == [
                    {'n': n} for n in range(8)]
                commits = run.journal.execution_commits('action-1')
                assert len(commits) > 2 and all(item['status'] == 'acked' for item in commits)
                # A run which fully succeeded cannot start another attempt.
                # Interrupt after this action's result while the run is open.
                raise StopAfterResult()
        sealed = observed['plans'][0]
        terminal = next(node for node in sealed['graph']['nodes'] if node['kind'] == 'terminal')
        window = terminal['kernel']['configuration']['terminal_memory']
        from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
        control = sealed['physical']['residency']['control_reserved_bytes']
        grant = terminal['kernel']['profile']['requests']['memory_bytes']
        assert window == {'schema': TERMINAL_WORKSPACE, 'resident_bytes': grant}
        assert control == LIMITS['memory_bytes'] // 8
        # One physical worker may own a fused stage as well as this terminal.
        stage_grant = max(max(item['resident_bytes'], item['profile']['requests']['memory_bytes'])
                          for item in observed['launches'])
        assert observed['charged_peak']['memory_bytes'] == stage_grant >= grant
        assert stage_grant + control <= LIMITS['memory_bytes']
        launches = len(observed['launches'])
        with RunContext.resume(ref) as resumed, _local_execution(workers=1):
            assert data.from_items([{'n': n} for n in range(8)]).take_all(max_rows=1_000_000, max_bytes=1024**3) == [
                {'n': n} for n in range(8)]
            assert resumed.journal.execution_commits('action-1') == commits
        assert len(observed['launches']) == launches
        assert observed['plans'][-1] == sealed


def test_terminal_accounts_live_index_and_payload_in_one_worker_grant(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks

    limits = dict(LIMITS)
    checked = []
    check = TerminalBlocks._check_workspace

    def observe(blocks, extra=0, *, metadata=None):
        result = check(blocks, extra, metadata=metadata)
        if blocks._workspace_limit is not None:
            index = blocks.retained_bytes if metadata is None else metadata
            checked.append((index, blocks._pending_resident, extra, blocks._workspace_limit))
        return result

    monkeypatch.setattr(TerminalBlocks, '_check_workspace', observe)
    with observe_execution(workers=4, memory_bytes=limits['memory_bytes']) as observed:
        with RunContext.start(tmp_path / 'run', limits=limits), _local_execution(workers=4, worker_mode='thread'):
            assert data.from_items([{'n': 1}]).take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': 1}]

    sealed = observed['plans'][0]
    terminal = next(node for node in sealed['graph']['nodes'] if node['kind'] == 'terminal')
    control = sealed['physical']['residency']['control_reserved_bytes']
    assert control == limits['memory_bytes'] // 8
    grant = terminal['kernel']['profile']['requests']['memory_bytes']
    assert terminal['kernel']['configuration']['terminal_memory'] == {'schema': TERMINAL_WORKSPACE, 'resident_bytes': grant}
    assert observed['charged_peak']['memory_bytes'] + control <= limits['memory_bytes']
    assert any(index and pending for index, pending, _, _ in checked)
    assert any(extra for _, _, extra, _ in checked)
    assert all(index + pending + extra <= limit == grant for index, pending, extra, limit in checked)


@pytest.mark.parametrize(('overrides', 'resource', 'required', 'available'), [
    ({'memory_bytes': 8192}, 'memory_bytes', 8192, 7168),
    ({'memory_bytes': EXECUTION_BYTES, 'max_state_bytes': 2304}, 'max_state_bytes', 3072, 2304),
])
def test_terminal_minimum_workspace_and_index_reject_before_launch(tmp_path, overrides, resource, required, available):
    limits = {**LIMITS, **overrides}
    from demiflow.planning.dataflow_budget import terminal_budget
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, limits, provider='local')
    # Keep the original compiler boundary proof, even when the public action's
    # narrower host-probe control window now rejects before compilation.
    with pytest.raises(DataflowError) as compiled:
        terminal_budget(None, (), None, bounds=bounds, semantic={})
    assert compiled.value.code == 'RESOURCE_INFEASIBLE'
    assert dict(compiled.value.context) == {'resource': resource, 'required': required, 'available': available}
    with observe_execution(workers=4, memory_bytes=limits['memory_bytes']) as observed:
        with pytest.raises(DataflowError) as raised:
            with RunContext.start(tmp_path / 'run', limits=limits) as run, _local_execution(workers=4):
                data.from_items([{'n': 1}]).take_all(max_rows=1_000_000, max_bytes=1024**3)
        if resource == 'memory_bytes':
            assert raised.value.code == 'BUDGET_EXCEEDED'
            assert 'Control object exceeds its original resident budget' in str(raised.value)
        else:
            assert raised.value.code == 'RESOURCE_INFEASIBLE'
            assert dict(raised.value.context) == {'resource': resource, 'required': required, 'available': available}
        assert run.journal.execution_commits('action-1') == []
        assert not observed['launches']


def test_terminal_small_grant_rejects_real_codec_peak(tmp_path, monkeypatch):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
    from demiflow.execution.action_driver import services
    from demiflow.planning import dataflow_compile

    # Preserve the original 26,880-byte terminal grant while independently
    # funding the control carrier. Seal that exact grant before Worker creation;
    # the original real input, reader, codec and index all compete inside it.
    available = 30 * 1024 - 3840
    original_budget = dataflow_compile.terminal_budget
    original_runtime = services.resolve_action_runtime
    def fixed_terminal(*args, **kwargs):
        budget = original_budget(*args, **kwargs)
        return budget._replace(configuration={**budget.configuration,
            'terminal_memory': {'schema': TERMINAL_WORKSPACE, 'resident_bytes': available}},
            profile=replace(budget.profile, requests={**budget.profile.requests, 'memory_bytes': available}),
            codec_window=None)
    def unfused(request):
        policy, bounds = original_runtime(request)
        return replace(policy, fusion=False), bounds
    monkeypatch.setattr(dataflow_compile, 'terminal_budget', fixed_terminal)
    monkeypatch.setattr(services, 'resolve_action_runtime', unfused)
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    frame_call, rejected = WorkerGraphRunner._frame_call, []
    def inspect_denial(runner, function, *args, **kwargs):
        try:
            return frame_call(runner, function, *args, **kwargs)
        except DataflowError as error:
            if error.code == 'BUDGET_EXCEEDED' and runner._frame_input_hold_bytes:
                assert 0 < runner._frame_input_hold_bytes <= runner._peer.retained_bytes
                assert runner._peer._borrows  # Denial cannot refund its actual input.
                rejected.append(runner)
            raise
    monkeypatch.setattr(WorkerGraphRunner, '_frame_call', inspect_denial)
    row = {'text': 'a' * 7000}
    with observe_execution(workers=4, memory_bytes=LIMITS['memory_bytes']) as observed:
        with pytest.raises(DataflowError, match='workspace') as raised:
            with RunContext.start(tmp_path / 'run', limits=LIMITS), _local_execution(workers=4, worker_mode='thread'):
                data.from_items([row]).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert raised.value.code == 'BUDGET_EXCEEDED'
    assert rejected and all(runner._frame_input_hold_bytes == 0 for runner in rejected)
    assert all(not runner._peer._borrows for runner in rejected)
    terminal = next(node for node in observed['plans'][0]['graph']['nodes'] if node['kind'] == 'terminal')
    assert terminal['kernel']['profile']['requests']['memory_bytes'] == available
    assert terminal['kernel']['configuration']['terminal_memory']['resident_bytes'] == available


def test_fixed_terminal_windows_cannot_borrow_from_each_other_or_control():
    from types import SimpleNamespace
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks

    available = 30 * 1024 - 3840
    bounds = SimpleNamespace(max_resident_bytes=available, max_batch_bytes=16 * 1024,
                             max_row_bytes=8 * 1024, max_state_bytes=128 * 1024)
    # Both variants of the historical sealed window must still fail: 2304
    # cannot fund the first block plus root, and 3072 exceeds the worker grant.
    for metadata in (2304, 3072):
        with pytest.raises(DataflowError, match='terminal payload and metadata exceed the original grant'):
            TerminalBlocks(SimpleNamespace(bounds=bounds), 0, budget={
                'payload_bytes': 24 * 1024, 'metadata_bytes': metadata})
