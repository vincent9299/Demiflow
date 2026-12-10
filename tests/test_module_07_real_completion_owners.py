"""Actual 04/03/09/16 completion proofs and the original 07 control account.

These verify the bounded control handoff independently of program loading;
the public physical-compile/business-chain test remains separately required.
"""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.scheduler.driver_control import prepare_control_budget
from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
from demiflow.execution.compiler_support.capabilities import whole_completion_bound
from demiflow.planning.dataflow_control import _limited_candidate
from demiflow.planning.dataflow_place import completion_control_layout
from test_module_04_finite_residency import whole


def actual_completion_owners():
    graph, _, original, hosts, domains = whole()
    # Use 04's actual permitted concurrency search. Every original partition,
    # row and byte ceiling remains unchanged, including the original 32MiB C.
    physical = _limited_candidate(graph, original, workers=4, replica_limit=1,
        hosts=hosts, source_domains=domains)
    assert physical.bounds == original.bounds
    assert [(s.stage_id, s.partitions) for s in physical.stages] == [
        (s.stage_id, s.partitions) for s in original.stages]
    layout = completion_control_layout(graph, physical, execution=ExecutionConfig())
    args = {key: layout[key] for key in ('capacity_bytes', 'raw_window_bytes', 'operation_bytes',
                                       'completion_peak_bytes', 'control_retained_bytes')}
    budget = prepare_control_budget(None, **args)
    assert budget.capacity_bytes == 32 << 20
    assert budget.capacities['control'] >= layout['control_retained_bytes']
    from demiflow.planning.dataflow_place import _whole_completion_proofs
    # The source is not necessarily the largest format after source-window
    # bounds tighten. Exercise the actual maximum used by 04's original lane.
    stage, work, proof = max(_whole_completion_proofs(graph, physical),
        key=lambda item: item[2].peak_bytes)
    assert 0 < proof.peak_bytes <= budget.capacities['completion']
    # Only initial empty driver containers are supplied; reservation, proof,
    # retained sizing, epoch checks and retirement are production methods.
    execution = NS(**{name: {} for name in _RETAINED_FIELDS})
    execution._action = NS(action_id=graph.action_id)
    execution._chunk_gc_cursor = None
    execution._polled_events = []
    execution._pending_completions = {}
    owner = DriverControlResidency(execution, budget)
    return graph, physical, stage, work, proof, budget, owner, execution, args


def test_original_32mib_candidate_retains_one_real_dispatch_hold_through_pending_and_retirement():
    graph, physical, stage, work, proof, budget, owner, execution, args = actual_completion_owners()
    lease = NS(allocation_id='allocation', boot_id='boot')
    owner.reserve_completion(work, lease, graph=graph, physical=physical, stage=stage)
    owner.bind_completion(work, owner=('allocation', 'boot', 1))
    assert budget.usage()['completion'] == proof.peak_bytes
    owner.reserve_completion(work, lease, graph=graph, physical=physical, stage=stage)
    assert budget.usage()['completion'] == proof.peak_bytes  # unknown send retries the same owner.
    owner.check_completion(work, owner=('allocation', 'boot', 1), encoded_bytes=proof.encoded_bytes)
    with pytest.raises(DataflowError, match='FENCED'):
        owner.bind_completion(work, owner=('allocation', 'boot', 2))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        owner.check_completion(work, owner=('allocation', 'boot', 1), encoded_bytes=proof.encoded_bytes+1)
    owner.adopt_completion(work.work_id)
    execution._pending_completions[work.work_id] = {}
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        owner.retire_completion(work.work_id)
    assert prepare_control_budget(budget, **args) is budget
    assert budget.usage()['completion'] == proof.peak_bytes
    del execution._pending_completions[work.work_id]
    owner.retire_completion(work.work_id)
    owner.retire_completion(work.work_id)
    assert budget.usage()['completion'] == 0
    owner.close()
    assert not any(budget.usage().values())
    assert prepare_control_budget(budget, **args) is budget


def test_ready_cohort_keeps_its_original_room_across_unstarted_restore_retries():
    graph, physical, stage, work, proof, budget, owner, execution, args = actual_completion_owners()
    try:
        assert owner.reserve_cohort_completions((work,), graph=graph, physical=physical,
            stages={stage.stage_id: stage})
        held = owner._completion_reservations[work.work_id]['hold']
        with pytest.raises(DataflowError, match='FENCED'):
            owner.check_completion(work, owner=('allocation', 'unstarted', 1), encoded_bytes=1)
        for birth in ('first', 'second'):
            owner.reserve_completion(work, NS(allocation_id='allocation', boot_id=birth),
                graph=graph, physical=physical, stage=stage)
            owner.defer_completion(work.work_id)
            assert owner._completion_reservations[work.work_id]['owner'] is None
            assert owner._completion_reservations[work.work_id]['hold'] is held
            assert budget.usage()['completion'] == proof.peak_bytes
        owner.reserve_completion(work, NS(allocation_id='allocation', boot_id='actual'),
            graph=graph, physical=physical, stage=stage)
        owner.bind_completion(work, owner=('allocation', 'actual', 1))
        owner.check_completion(work, owner=('allocation', 'actual', 1), encoded_bytes=proof.encoded_bytes)
        with pytest.raises(DataflowError, match='FENCED'):
            owner.defer_completion(work.work_id)
    finally:
        owner.close()
    assert not any(budget.usage().values())
