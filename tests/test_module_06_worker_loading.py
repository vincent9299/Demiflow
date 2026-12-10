"""Actual 06/09 loading projection; only external 04/03 metadata providers doubled."""
import time
import pytest
from test_module_06_unified_decisions import env, prepared_plan
from demiflow.execution.contracts.dataflow_errors import DataflowError


@pytest.fixture
def external_metadata(monkeypatch):
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.action_driver import control_residency
    from demiflow.execution.contracts.completion_bounds import CompletionFormatBound
    def completion(graph, physical, *, stage, work):
        assert stage in physical.stages and work.stage_id == stage.stage_id
        return CompletionFormatBound(4096, 32768, 262144, 262144)
    monkeypatch.setattr(capabilities, 'whole_completion_bound', completion)
    def retained(graph, physical, *, bounds):
        assert bounds == physical.bounds and graph.dag_id == physical.dag_id
        return 4096
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', retained)


def test_real_worker_loader_consumes_exact_proved_original_window(env, external_metadata):
    from demiflow.execution.seal import plan as seal
    from test_runtime_v3_c import make
    graph, physical, sealed = prepared_plan(env)
    stage = physical.stages[0]
    lease = make('WorkerLease', stage_id=stage.stage_id, partition_ids=stage.partitions)
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v9',
        action_id=graph.action_id, plan_id=physical.plan_id, plan_revision=physical.plan_revision,
        sealed=sealed, stages=(stage,), lease=lease, source_splits=physical.splits,
        inputs=(), outputs=(), bounds=physical.bounds, chunk_policies=physical.chunk_policies,
        native_call_schema=physical.native_call_schema)
    proof = seal.program_loading_bound(graph, assignment.stages, constants_ref=sealed.constants_ref, bounds=physical.bounds)
    deadline = time.monotonic() + 30
    with pytest.raises(DataflowError) as failure:
        seal.load_worker_programs(assignment, store=env.store, bounds=physical.bounds,
                                  loading_bytes=proof['loading_bytes']-1, deadline=deadline)
    assert failure.value.code == 'RESOURCE_INFEASIBLE'
    programs = seal.load_worker_programs(assignment, store=env.store, bounds=physical.bounds,
                                         loading_bytes=proof['loading_bytes'], deadline=deadline)
    assert set(programs) == {node.occurrence_id for node in graph.nodes
                           if node.occurrence_id in stage.occurrences and node.program_ref is not None}
    assert programs.native_limits == physical.policy.native_limits
    constants = seal.read_execution_constants(sealed.constants_ref, store=env.store, bounds=physical.bounds,
                                              loading_bytes=proof['loading_bytes'], deadline=deadline)
    assert constants['schema'] == seal.CONSTANTS_SCHEMA
