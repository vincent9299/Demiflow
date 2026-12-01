"""Candidate chunk windows use full source units and compose original owners."""
from dataclasses import replace
import json

from demiflow import data
from demiflow.execution.contracts.chunk_bounds import chunk_metadata_bounds, chunk_capture_metadata_bounds
from demiflow.execution.contracts.dataflow import ChunkPolicy
from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_chunk_domain_id
from demiflow.execution.contracts.record_codec import metadata_bytes
from demiflow.execution.worker.checkpoint_budget import (
    checkpoint_work_windows, work_snapshot_bounds, chunk_snapshot_overhead,
)
from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
from test_chunk_contract import chunk, work, done, frontier, policy
from test_checkpoint_work_window import prepared, identity_row
from test_runtime_v3_x import make_bounds


def test_actual_v6_objects_fit_owner_composed_grammar_and_memory_bound():
    b = make_bounds()
    p = policy(max_pending_chunks=2)
    proof = chunk_metadata_bounds(p, source_cursor_bytes=4096, transfer_bytes=8192,
        input_refs=1, channels=1, buffers=1, effects=0, sinks=1, bounds=b)
    assert proof
    one, two = done(chunk(0)), done(chunk(1))
    value = frontier(completed={one.work_id: one, two.work_id: two})
    for obj, key in [(chunk(), 'work_chunk'), (work(), 'partition_work'),
                     (one, 'work_completion'), (value, 'chunk_frontier')]:
        raw = encode_wire(obj, type_name=type(obj).__name__, bounds=b)
        assert len(raw) <= proof[key]
        assert metadata_bytes(json.loads(raw)) <= proof['resident_bytes']
    assert chunk_metadata_bounds(p, source_cursor_bytes=4096, transfer_bytes=2*1024**2,
        input_refs=1, channels=1, buffers=1, effects=0, sinks=1, bounds=b) is None
    assert chunk_metadata_bounds(p, source_cursor_bytes=0, transfer_bytes=8192,
        input_refs=1, channels=1, buffers=1, effects=0, sinks=1, bounds=b) is None
    assert chunk_metadata_bounds(p, source_cursor_bytes=4096, transfer_bytes=8192,
        input_refs=1, channels=1, buffers=1, effects=0, sinks=1,
        bounds=replace(b, max_control_bytes=1024)) is None


def candidate(execution, rows=2):
    g, p = execution._graph, execution._physical
    occurrences = tuple(node.occurrence_id for node in g.nodes)
    splits = tuple(split.split_id for split in p.splits)
    mode, = {item.mode for item in p.exchanges}
    return ChunkPolicy('demiflow.chunk-policy.v1',
        compute_chunk_domain_id(g.action_id, p.plan_revision, occurrences, splits),
        occurrences, splits, rows, p.bounds.max_resident_bytes, 2, mode,
        p.bounds.max_resident_bytes, 0 if mode == 'memory_incremental' else p.bounds.max_spill_bytes,
        p.bounds.max_control_bytes, p.bounds.max_control_bytes, p.bounds.max_control_bytes)


def test_sealed_candidate_uses_complete_chunk_not_checkpoint_trigger_or_live_grant(tmp_path):
    with prepared(tmp_path, data.range(16).map(identity_row),
                  limits={'memory_bytes': 1024**3, 'max_scratch_bytes': 512*1024**2, 'max_row_bytes': 128},
                  options={'max_active_workers': 3, 'default_partitions': 1}) as execution:
        g, p = execution._graph, execution._physical
        cp = candidate(execution)
        args = dict(exchanges=p.exchanges, splits=p.splits, policy=p.policy, bounds=p.bounds, chunk_policy=cp)
        windows = checkpoint_work_windows(g, p.stages, **args)
        assert windows and all(value.admission_units == 2 for value in windows.values())
        changed = dict(args, policy=replace(p.policy, checkpoint_rows=999))
        assert checkpoint_work_windows(g, p.stages, **changed) == windows
        assert checkpoint_work_windows(g, p.stages, **dict(args, chunk_policy=replace(cp, max_rows=65))) is None
        assert work_snapshot_bounds(g, p.stages, **args)
        overhead = chunk_snapshot_overhead(g, p.stages, sources=p.sources, **args)
        assert overhead, (p.bounds, cp)
        assert overhead.material_bytes > 0 and overhead.frontier_bytes > 0
        assert overhead.memory.capture_bytes > 0 and overhead.memory.save_bytes > 0
        storage = checkpoint_storage_bound(g, p.stages, sources=p.sources, **args)
        assert storage is not None and overhead.material_bytes < storage < p.bounds.max_spill_bytes, overhead
        # Missing source format evidence or a smaller original run cannot be
        # repaired by guessing, clipping a full chunk or borrowing live quota.
        assert checkpoint_storage_bound(g, p.stages, **args) is None
        assert checkpoint_storage_bound(g, p.stages, sources=p.sources,
            **dict(args, bounds=replace(p.bounds, max_spill_bytes=4096))) is None
        assert not p.chunk_policies  # The prepared original plan is still whole.


def test_complete_expansion_reaches_downstream_stage_units(tmp_path):
    def expand(row):
        yield row
        yield row
    with prepared(tmp_path, data.range(4).flat_map(expand),
                  limits={'max_output_rows': 32, 'max_row_bytes': 128}) as execution:
        p, g = execution._physical, execution._graph
        cp = candidate(execution)
        args = dict(exchanges=p.exchanges, splits=p.splits, policy=p.policy, bounds=p.bounds, chunk_policy=cp)
        windows = checkpoint_work_windows(g, p.stages, **args)
        assert windows
        terminal = next(node.occurrence_id for node in g.nodes if node.kind == 'terminal')
        stage = next(stage for stage in p.stages if terminal in stage.occurrences)
        assert windows[stage.stage_id].admission_units == 64  # 2 source calls x all 32 possible outputs.
        assert checkpoint_work_windows(g, p.stages, **dict(args, chunk_policy=replace(cp, max_rows=3))) is None


def test_actual_global_context_and_local_capture_fit_distinct_unit_and_coordinator_proofs():
    from test_chunk_cut_contract import cut
    from test_chunk_local_boundary import local
    from demiflow.execution.contracts.local_boundary import encode_local_boundary
    b = make_bounds()
    metadata = chunk_metadata_bounds(policy(max_pending_chunks=2), source_cursor_bytes=4096,
        transfer_bytes=8192, input_refs=1, channels=1, buffers=0, effects=0, sinks=1, bounds=b)
    bound = chunk_capture_metadata_bounds(metadata, work_units=3, source_units=1,
        window=2, input_refs=1, bounds=b)
    assert bound
    first, second = work(), work(chunk(1))
    completions = {w.work_id: done(w.chunk, allocation_id='allocation', boot_id='boot',
        assignment_epoch=index + 1) for index, w in enumerate((first, second))}
    f = frontier(completed=completions)
    request = cut(first, second, chunk_frontiers={f.domain_id: f}, handoff_completions=completions)
    raw = encode_wire(request, type_name='CutRequest', bounds=b)
    assert len(raw) <= bound['global_cut_bytes']
    assert metadata_bytes(json.loads(raw)) <= bound['global_cut_memory']
    saved = encode_local_boundary(local(), bounds=b)
    assert len(saved) <= bound['local_bytes']
    assert metadata_bytes(json.loads(saved)) <= bound['local_memory']
    assert bound['unit_capture_memory'] > bound['global_cut_memory']
    assert bound['coordinator_memory'] > bound['unit_capture_memory']
    assert chunk_capture_metadata_bounds(metadata, work_units=3, source_units=1,
        window=2, input_refs=1, bounds=replace(b, max_control_bytes=bound['global_cut_bytes'] - 1)) is None
    assert chunk_capture_metadata_bounds(metadata, work_units=3, source_units=1,
        window=2, input_refs=1, bounds=replace(b, max_state_bytes=bound['all_local_bytes'] - 1)) is None
