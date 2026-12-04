"""11's full projection composed with 16's actual fixed finite authority port."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange import dataflow_channels as channels
from test_module_11_whole_inputs import mixed_whole


def test_complete_projection_and_finite_authority_use_the_same_original_input_order(mixed_whole):
    from demiflow.execution.contracts.whole_finite_input import WholeFiniteSeal, validate_whole_finite_inputs

    store, physical, work, carriers, _ = mixed_whole
    bounds = store._bounds
    refs = channels.project_whole_input_refs(work, physical=physical, channel_refs=carriers,
        store=store, bounds=bounds)
    work = replace(work, input_refs=refs)
    facts = channels.validate_whole_input_refs(work, physical=physical, store=store, bounds=bounds)
    seals = {spec.edge_id: WholeFiniteSeal(ref, spec.scope_id, members)
             for spec, ref, complete, members in facts if complete}
    assert validate_whole_finite_inputs(work, inputs=physical.exchanges, seals=seals, bounds=bounds) == refs
    assert len(refs) == 3 and len(seals) == 2
    # The finite checker cannot silently shrink the carrier set or re-sort edges.
    for invalid in ((refs[2], refs[1], refs[0]), (refs[0], refs[1]),
                    (refs[0], refs[1], refs[1], refs[2])):
        with pytest.raises(DataflowError):
            validate_whole_finite_inputs(replace(work, input_refs=invalid),
                inputs=physical.exchanges, seals=seals, bounds=bounds)
    first, _, last = physical.exchanges
    # Identical manifest bodies never authorize using one seal for two input edges.
    aliased = {first.edge_id: seals[first.edge_id], last.edge_id:
               WholeFiniteSeal(refs[0], last.scope_id, seals[last.edge_id].members)}
    with pytest.raises(DataflowError):
        validate_whole_finite_inputs(work, inputs=physical.exchanges, seals=aliased, bounds=bounds)
