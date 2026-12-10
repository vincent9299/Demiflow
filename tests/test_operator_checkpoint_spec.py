"""Original unit inventories, finite coexistence and explicit sealed wire identity."""
from copy import deepcopy
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint_spec import SCHEMA
from demiflow.execution.worker.operator_budget import operator_unit_memory, operator_stage_memory
from demiflow.planning.operator_checkpoints import bind_operator_checkpoint_spec, validate_operator_checkpoint_topology
from test_checkpoint_plan_storage import prepared, pure
from test_runtime_v3_x import make_bounds


def limits(bounds, *, image=4096, output_streams=1, source=False, replay_roots=None, metadata_copies=6):
    return operator_unit_memory(bounds=bounds, input_streams=0 if source else 1,
        input_ranges=0 if source else 8, pending_inputs=0 if source else 2,
        output_streams=output_streams, output_rows=4, output_ranges=8, output_segments=4,
        row_bytes=16384, row_codec_bytes=65536, image_bytes=image,
        image_workspace_bytes=4 * image, work_wire_bytes=4096, source_window=source,
        replay_roots=replay_roots, metadata_copies=metadata_copies)


def test_metadata_lifetime_refinement_preserves_cold_decode_and_all_other_owners():
    bounds = replace(make_bounds(), max_resident_bytes=128 << 20, max_state_bytes=16 << 20)
    old, current = limits(bounds), limits(bounds, metadata_copies=5)
    assert current['capture_bytes'] < old['capture_bytes']
    assert current['save_bytes'] < old['save_bytes']
    assert {key: value for key, value in current.items() if key not in ('capture_bytes', 'save_bytes')} == {
        key: value for key, value in old.items() if key not in ('capture_bytes', 'save_bytes')}
    with pytest.raises(DataflowError):
        limits(bounds, metadata_copies=4)


def test_finite_replay_reduces_only_restore_capacity_and_unknown_keeps_original_bound():
    from demiflow.execution.contracts.operator_replay_index import MAX_ROOTS
    bounds = replace(make_bounds(), max_resident_bytes=128 << 20, max_state_bytes=16 << 20)
    old, unknown, finite = limits(bounds), limits(bounds, replay_roots=MAX_ROOTS), limits(bounds, replay_roots=5)
    assert {name: value for name, value in unknown.items() if name != 'replay_root_count'} == old
    assert finite['restore_carrier_workspace_bytes'] < old['restore_carrier_workspace_bytes']
    assert finite['restore_metadata_bytes'] < old['restore_metadata_bytes']
    assert all(finite[name] == value for name, value in old.items() if not name.startswith('restore_'))
    with pytest.raises(DataflowError, match='proved finite root count'):
        limits(bounds, replay_roots=MAX_ROOTS + 1)


def specification(execution):
    physical, graph = execution._physical, execution._graph
    units, stages = {}, {}
    for stage in physical.stages:
        for occurrence in stage.occurrences:
            node = next(node for node in graph.nodes if node.occurrence_id == occurrence)
            units[occurrence] = dict(stage_id=stage.stage_id,
                scope_kind='source' if node.kind == 'source' else 'partition',
                state_adapter=node.kind if node.kind in ('source', 'terminal') else 'kernel',
                inputs=sorted(edge.edge_id for edge in graph.edges if edge.consumer == occurrence),
                outputs=sorted(edge.edge_id for edge in graph.edges if edge.producer == occurrence),
                limits=limits(physical.bounds, image=0 if node.kind in ('source', 'terminal') else 4096,
                              source=node.kind == 'source'))
        stages[stage.stage_id] = operator_stage_memory([units[occ]['limits'] for occ in stage.occurrences])
    return dict(schema=SCHEMA, units=units, stages=stages, driver_workspace_bytes=1 << 20)


def test_independent_units_keep_full_state_and_sum_all_live_owners():
    bounds = replace(make_bounds(), max_resident_bytes=128 << 20, max_state_bytes=16 << 20)
    small, large = limits(bounds), limits(bounds, image=8 << 20)
    stage = operator_stage_memory([small, large])
    assert large['image_bytes'] == 8 << 20
    assert stage['capture_bytes'] == large['capture_bytes']
    assert stage['save_bytes'] >= large['image_workspace_bytes']
    assert stage['resident_bytes'] == sum(value[name] for value in (small, large)
        for name in ('progress_bytes', 'output_bytes', 'handoff_bytes', 'snapshot_metadata_bytes', 'spool_metadata_bytes',
                     'control_bytes', 'source_window_bytes'))
    assert stage['restore_bytes'] == sum(value['restore_metadata_bytes'] for value in (small, large)) + max(
        max(value['restore_workspace_bytes'] for value in (small, large)),
        sum(value['restore_carrier_workspace_bytes'] for value in (small, large)))
    assert stage['restore_bytes'] > 0
    with pytest.raises(DataflowError, match='original format limits'):
        limits(replace(bounds, max_resident_bytes=1 << 20), image=512 << 10)


def test_specification_is_versioned_and_topology_cannot_drop_internal_edges(tmp_path):
    from _checkpoint_protocol_fixtures import prepared_cut_storage
    with prepared_cut_storage(tmp_path, data.range(3).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        original = execution._physical
        assert original.operator_checkpoint is None
        assert decode_wire(encode_wire(original, type_name='PhysicalDataflow', bounds=original.bounds),
            type_name='PhysicalDataflow', bounds=original.bounds) == original
        spec = specification(execution)
        candidate = replace(original, operator_checkpoint=spec)
        candidate = replace(candidate, plan_id=compute_physical_digest(candidate))
        assert candidate.plan_id != original.plan_id
        validate_operator_checkpoint_topology(execution._graph, candidate)
        raw = encode_wire(candidate, type_name='PhysicalDataflow', bounds=original.bounds)
        assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v15'
        assert decode_wire(raw, type_name='PhysicalDataflow', bounds=original.bounds) == candidate
        # Historical declarations retain their exact old residency arithmetic.
        # They are readable without acquiring or inventing the v2 cold window.
        from demiflow.execution.contracts.operator_checkpoint_spec import LEGACY_SCHEMA
        legacy = deepcopy(spec)
        legacy['schema'] = LEGACY_SCHEMA
        for member in legacy['units'].values():
            del member['limits']['restore_metadata_bytes'], member['limits']['restore_workspace_bytes']
            del member['limits']['restore_carrier_workspace_bytes']
        for stage in legacy['stages'].values():
            del stage['restore_bytes']
        previous = replace(original, operator_checkpoint=legacy)
        previous = replace(previous, plan_id=compute_physical_digest(previous))
        assert decode_wire(encode_wire(previous, type_name='PhysicalDataflow', bounds=original.bounds),
            type_name='PhysicalDataflow', bounds=original.bounds) == previous
        changed = json.loads(raw)
        changed['schema'] = 'demiflow.runtime_wire.v14'
        with pytest.raises(DataflowError, match='unsupported wire schema'):
            decode_wire(json.dumps(changed).encode(), type_name='PhysicalDataflow', bounds=original.bounds)
        changed = deepcopy(spec)
        source = next(node.occurrence_id for node in execution._graph.nodes if node.kind == 'source')
        changed['units'][source]['outputs'] = []
        with pytest.raises(DataflowError, match='logical edge'):
            validate_operator_checkpoint_topology(execution._graph, replace(candidate, operator_checkpoint=changed))
        changed = deepcopy(spec)
        changed['stages'][original.stages[0].stage_id]['resident_bytes'] -= 1
        with pytest.raises(DataflowError, match='stage peaks'):
            replace(candidate, operator_checkpoint=changed)
        # Binding cannot create a verification grant or spend the same business
        # bytes twice. Original default preparation has not admitted this mode.
        with pytest.raises(DataflowError, match='business windows|driver workspace'):
            bind_operator_checkpoint_spec(execution._graph, original,
                unit_limits={occ: value['limits'] for occ, value in spec['units'].items()},
                driver_workspace_bytes=original.control_layout['operation_bytes'] + 1)


def test_verification_shares_serial_operation_peak_without_borrowing_control_or_workers():
    from types import SimpleNamespace
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from demiflow.execution.scheduler.driver_control import control_base_capacity
    bounds = make_bounds()
    graph = SimpleNamespace(nodes=(SimpleNamespace(kernel=SimpleNamespace(
        configuration={'driver_workspace_bytes': 128 << 10})),))
    old = PublicationReservation(graph, (), bounds)
    new = PublicationReservation(graph, (), bounds, operator_workspace_bytes=512 << 10)
    assert old.operation_bytes == 128 << 10 and new.operation_bytes == 512 << 10
    assert new.base == control_base_capacity(bounds) + (512 << 10)
    assert new.maximum == old.maximum + (384 << 10)
    with pytest.raises(DataflowError, match='composition'):
        PublicationReservation(graph, (), bounds, declared=old.maximum, operator_workspace_bytes=512 << 10)


@pytest.mark.parametrize('remote_inputs', [0, 1])
def test_replay_page_uses_its_producers_authenticated_range_limit(remote_inputs):
    from demiflow.execution.contracts.operator_replay_index import SCHEMA, decode_replay_page
    from demiflow.execution.contracts.record_codec import raw_workspace
    from demiflow.execution.contracts.recovery_contract import document
    from test_operator_checkpoint_contract import manifest
    bounds = replace(make_bounds(), max_resident_bytes=128 << 20, max_state_bytes=8 << 20)
    args = dict(bounds=bounds, input_streams=1, input_ranges=8, pending_inputs=2,
        output_streams=1, output_rows=64, output_ranges=6, output_segments=2,
        row_bytes=16384, row_codec_bytes=65536, image_bytes=4096,
        image_workspace_bytes=16384, work_wire_bytes=4096, remote_inputs=remote_inputs)
    old = operator_unit_memory(**args)
    current = operator_unit_memory(**args, bounded_replay_ranges=True)
    if remote_inputs:
        assert current == old  # A downstream ceiling cannot shrink upstream pages.
    else:
        assert current['restore_workspace_bytes'] < old['restore_workspace_bytes']
    intervals = 64 if remote_inputs else 6
    width = 64 // intervals
    coverage = [[i*(width+1), i*(width+1)+width] for i in range(intervals)]
    output = manifest(output=coverage)['outputs'][0]
    descriptor = output['segments'][0]
    descriptor['material']['key'] = '\U0010ffff' * 1024
    ordinals = [i for start, end in coverage for i in range(start, end)][:8]
    page = dict(schema=SCHEMA, stream=output['stream'], children=[], entries=[
        dict(descriptor=deepcopy(descriptor), missing=[[i, i+1]]) for i in ordinals])
    decode_replay_page(page, bounds=bounds)
    assert 6 * raw_workspace(document(page), typed=False) <= current['restore_workspace_bytes']
