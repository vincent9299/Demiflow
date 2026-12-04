"""Confirmed-result authentication never acquires execution or rewrites history."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import validate_physical_dataflow
from test_module_04_finite_residency import whole


def original_facts():
    # Authentication uses the actual compiler candidate at its original
    # budgets. It does not need, or assert, current completion-lane admission.
    graph, _, physical, _, _ = whole()
    return graph, physical


def sealed(value):
    return replace(value, plan_id=compute_physical_digest(value))


def test_new_plan_seals_native_work_identity_and_roundtrips():
    from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA, require_native_work_identity
    graph, physical = original_facts()
    assert physical.native_call_schema == NATIVE_WORK_SCOPE_SCHEMA
    assert require_native_work_identity(physical) == NATIVE_WORK_SCOPE_SCHEMA
    wire = encode_wire(physical, type_name='PhysicalDataflow', bounds=physical.bounds)
    assert decode_wire(wire, type_name='PhysicalDataflow', bounds=physical.bounds) == physical
    historical = sealed(replace(physical, native_call_schema=None))
    assert historical.plan_id != physical.plan_id
    validate_physical_dataflow(graph, historical, purpose='confirmed_results')
    with pytest.raises(DataflowError, match='start a new run'):
        require_native_work_identity(historical)


def test_confirmed_results_keep_missing_h_and_skip_current_resource_admission(monkeypatch):
    from demiflow.execution.scheduler import dataflow_publication_budget
    from demiflow.execution.compiler_support import capabilities
    graph, physical = original_facts()
    # Original sealed historical budget. It is deliberately too small for new
    # execution; confirmed output authentication must preserve that distinction.
    old = sealed(replace(physical, native_call_schema=None,
        residency=replace(physical.residency, checkpoint_workspace_bytes=None),
        bounds=replace(physical.bounds, max_resident_bytes=1)))
    def forbidden(*args, **kwargs):
        pytest.fail('Confirmed result authentication invoked execution admission')
    monkeypatch.setattr(dataflow_publication_budget, 'PublicationReservation', forbidden)
    for name in ('whole_completion_bound', 'checkpoint_storage_requirement', 'finite_input_residency'):
        monkeypatch.setattr(capabilities, name, forbidden)
    before = encode_wire(old, type_name='PhysicalDataflow', bounds=physical.bounds)
    validate_physical_dataflow(graph, old, purpose='confirmed_results')
    assert old.residency.checkpoint_workspace_bytes is None and old.native_call_schema is None
    assert encode_wire(old, type_name='PhysicalDataflow', bounds=physical.bounds) == before
    monkeypatch.undo()
    with pytest.raises(DataflowError):
        validate_physical_dataflow(graph, old, purpose='execute')


@pytest.mark.parametrize('corruption', ['digest', 'dag', 'missing_stage', 'missing_edge', 'foreign_split'])
def test_confirmed_results_still_authenticate_original_members(corruption):
    graph, physical = original_facts()
    if corruption == 'digest':
        bad = replace(physical, plan_id='f' * 64)
    elif corruption == 'dag':
        bad = sealed(replace(physical, dag_id='f' * 64))
    elif corruption == 'missing_stage':
        bad = sealed(replace(physical, stages=physical.stages[:-1]))
    elif corruption == 'missing_edge':
        bad = sealed(replace(physical, exchanges=physical.exchanges[:-1]))
    else:
        bad = sealed(replace(physical, splits=(replace(physical.splits[0], source_id='f' * 64),)))
    with pytest.raises(DataflowError):
        validate_physical_dataflow(graph, bad, purpose='confirmed_results')


def test_unknown_read_purpose_does_not_bypass_execution_checks():
    graph, physical = original_facts()
    with pytest.raises(DataflowError, match='purpose'):
        validate_physical_dataflow(graph, physical, purpose='preview')
