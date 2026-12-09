"""M07-D09-4 / NATIVE-BATCH-WORK, 2026-12-04 contract-isolated tests.

The 09 physical-instance fee, 04 completion-proof and 03 retained-control
providers are test-only frozen-contract doubles. They supply finite proof values through
their published interfaces; they do not prove production loading costs.
All 06 seal, program, store,
history authentication and version checks remain the actual implementation.
These results must never be reported as real physical-composition integration.
"""
from types import MappingProxyType

import pytest

from test_module_06_unified_decisions import (
    env,
    prepared_plan,
    test_confirmed_results_authenticate_without_resource_admission_or_business_code,
    test_new_execution_roundtrip_keeps_native_marker_and_original_digest,
    test_readable_history_still_needs_strict_execution_admission,
    test_confirmed_results_keeps_budget_and_deadline_failures_then_retries,
    test_confirmed_results_rejects_corrupt_tail_then_retries_original_seal,
    test_worker_load_requires_the_same_original_native_version,
)


@pytest.mark.parametrize('historical', [False, True])
def test_native_projection_keeps_explicit_workspace_deadline_and_original_seal(env, monkeypatch, historical):
    from dataclasses import replace
    import time
    from demiflow.execution.seal import plan
    from demiflow.execution.seal.sealed_plans import load_sealed_plan, sealed_read_bounds
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_module_06_unified_decisions import ACTION
    _, physical, sealed = prepared_plan(env, historical=historical)
    bounds = replace(sealed_read_bounds(), max_resident_bytes=32 * 1024**2)
    def forbidden(*args, **kwargs):
        raise AssertionError('Read material before workspace/deadline admission')
    with monkeypatch.context() as patch:
        patch.setattr(plan, 'read_sealed_chunks', forbidden)
        with pytest.raises(DataflowError):
            load_sealed_plan(env.run_dir, ACTION, bounds=replace(bounds, max_resident_bytes=1))
        with pytest.raises(DataflowError, match='deadline'):
            load_sealed_plan(env.run_dir, ACTION, bounds=bounds, _deadline=time.monotonic()-1)
    result = load_sealed_plan(env.run_dir, ACTION, bounds=bounds, _deadline=time.monotonic()+30)
    assert result['physical']['plan_id'] == physical.plan_id
    assert result['physical']['bounds'] == physical.bounds
    assert result['sealed'] == sealed


@pytest.fixture(autouse=True)
def physical_inventory_contract(monkeypatch):
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.action_driver import control_residency
    from demiflow.execution.contracts.completion_bounds import CompletionFormatBound
    from demiflow.execution.contracts.dataflow import DataflowGraph, Bounds, ArtifactRef

    def inventory(graph, stages, *, bounds, constants_ref):
        assert type(graph) is DataflowGraph
        assert type(bounds) is Bounds
        assert type(constants_ref) is ArtifactRef
        assert stages and len({stage.stage_id for stage in stages}) == len(stages)
        occurrences = [occ for stage in stages for occ in stage.occurrences]
        assert len(occurrences) == len(set(occurrences))
        assert set(occurrences) <= {node.occurrence_id for node in graph.nodes}
        # A contract fixture's declared costs, not measured production fees.
        # Original run limits and source inputs are unchanged.
        return MappingProxyType({'control_bytes': 4096, 'loading_bytes': 4096})

    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', inventory)

    def completion(graph, physical, *, stage, work):
        assert stage in physical.stages
        assert work.stage_id == stage.stage_id
        return CompletionFormatBound(4096, 32768, 262144, 262144)

    monkeypatch.setattr(capabilities, 'whole_completion_bound', completion)

    def retained(graph, physical, *, bounds):
        assert bounds == physical.bounds
        assert graph.dag_id == physical.dag_id
        return 4096

    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', retained)


@pytest.mark.parametrize('failure_code', [
    'RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED', 'CANCELLED',
])
def test_external_admission_error_closes_reader_and_retry_keeps_original_seal(
        env, monkeypatch, failure_code):
    """04 errors do not turn authenticated history into execution permission."""
    import time
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.seal.sealed_plans import load_execution_plan, sealed_read_bounds
    from demiflow.execution.storage import objects
    from demiflow.planning import dataflow_place
    from test_runtime_v3_d import ACTION

    graph, physical, sealed = prepared_plan(env)
    marker = env.run.journal.source_binding(ACTION + '-dataflow-sealed')
    validate, readonly = dataflow_place.validate_physical_dataflow, objects.readonly_run_store
    failure = DataflowError(failure_code, 'original external admission failure')
    calls, closed = [], []
    fail = [True]

    def admission(candidate_graph, candidate, *, purpose='execute', **kwargs):
        assert candidate_graph == graph and candidate == physical
        calls.append(purpose)
        if purpose == 'execute' and fail[0]:
            raise failure
        return validate(candidate_graph, candidate, purpose=purpose, **kwargs)

    def tracked_store(*args, **kwargs):
        store = readonly(*args, **kwargs)
        close = store.close
        def observed_close():
            try:
                return close()
            finally:
                closed.append(store)
        monkeypatch.setattr(store, 'close', observed_close)
        return store

    monkeypatch.setattr(dataflow_place, 'validate_physical_dataflow', admission)
    monkeypatch.setattr(objects, 'readonly_run_store', tracked_store)
    deadline = time.monotonic() + 30
    with pytest.raises(DataflowError) as caught:
        load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(), deadline=deadline)
    assert caught.value is failure and len(closed) == 1
    confirmed = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(),
                                    deadline=deadline, purpose='confirmed_results')
    assert confirmed['sealed'] == sealed and len(closed) == 2
    fail[0] = False
    retry = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(), deadline=deadline)
    assert retry == confirmed and len(closed) == 3
    assert len({id(store) for store in closed}) == 3
    assert calls == ['execute', 'confirmed_results', 'execute']
    assert env.run.journal.source_binding(ACTION + '-dataflow-sealed') == marker
