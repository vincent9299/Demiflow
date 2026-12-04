"""Mandatory completion formats use the real member and codec owner proofs."""
from dataclasses import replace

import pytest

from demiflow.execution.compiler_support.capabilities import whole_completion_bound
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import validate_whole_completion_bounds, validate_physical_dataflow
from test_module_04_finite_residency import whole


def source_work(graph, physical):
    stage = next(stage for stage in physical.stages if graph.sources[0] in stage.occurrences)
    partition = stage.partitions[0]
    splits = tuple(split.split_id for i, split in enumerate(physical.splits)
                   if i % len(stage.partitions) == 0)
    work = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(
        graph.action_id, physical.plan_revision, stage.stage_id, partition),
        stage.stage_id, partition, splits, ())
    return stage, work


def test_real_completion_proof_keeps_original_work_and_fits_sealed_plan():
    graph, _, physical, _, _ = whole()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    assert 0 < proof.encoded_bytes < proof.decoded_resident_bytes < proof.peak_bytes
    assert proof.peak_bytes <= stage.work_buffer_bytes
    original = compute_physical_digest(physical)
    validate_whole_completion_bounds(graph, physical)
    validate_physical_dataflow(graph, physical, progress_bound=False)
    assert compute_physical_digest(physical) == original
    with pytest.raises(DataflowError, match='original work source membership'):
        whole_completion_bound(graph, physical, stage=stage, work=replace(work, source_split_ids=()))


def test_missing_member_proof_is_not_zero_or_a_global_maximum():
    graph, _, physical, _, _ = whole()
    snapshot, = physical.sources
    changed = replace(physical, sources=(replace(snapshot, kind='materialized'),))
    with pytest.raises(DataflowError, match='no complete original member/format proof'):
        validate_whole_completion_bounds(graph, changed)


def test_chunk_source_still_proves_its_original_whole_reader_completion(monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.compiler_support import capabilities
    graph, _, physical, _, _ = whole()
    # Only the membership classifier is under test; this passive view grants
    # no chunk capability and is never submitted as a PhysicalDataflow.
    view = SimpleNamespace(**vars(physical))
    view.chunk_policies = {'domain': SimpleNamespace(occurrences=tuple(n.occurrence_id for n in graph.nodes))}
    seen = []
    query = capabilities.whole_completion_bound
    def observe(graph, physical, *, stage, work):
        seen.append((stage, work))
        return query(graph, physical, stage=stage, work=work)
    monkeypatch.setattr(capabilities, 'whole_completion_bound', observe)
    validate_whole_completion_bounds(graph, view)
    assert seen and all(graph.sources[0] in stage.occurrences and work.chunk is None for stage, work in seen)
    assert {split for _, work in seen for split in work.source_split_ids} == {s.split_id for s in physical.splits}


def test_original_tight_runtime_control_refuses_before_any_worker_business(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_module_04_runtime_fixtures import prepared
    def forbidden(*args, **kwargs):
        pytest.fail('Unproved completion reached Worker business admission')
    monkeypatch.setattr(DataflowWorkerExecutor, 'start_work', forbidden)
    with pytest.raises(DataflowError, match='Whole completion exceeds'):
        with prepared(tmp_path, data.range(8).select_columns(['id']),
                limits={'max_row_bytes': 128, 'memory_bytes': 1024**3,
                        'max_scratch_bytes': 512 * 1024**2,
                        'max_control_bytes': 1024**2, 'max_state_bytes': 1024**2}):
            pytest.fail('Tight original control was admitted')


@pytest.mark.parametrize('capacity', ['control', 'work', 'encoded'])
def test_original_capacity_cannot_borrow_publication_or_checkpoint_memory(capacity):
    graph, _, physical, _, _ = whole()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    changed = physical
    if capacity == 'work':
        changed = replace(physical, stages=tuple(replace(value, work_buffer_bytes=proof.peak_bytes - 1,
            resident_bytes=value.instance_resident_bytes + proof.peak_bytes - 1)
            if value.stage_id == stage.stage_id else value for value in physical.stages))
    else:
        bounds = replace(physical.bounds, **({'max_control_bytes': proof.peak_bytes - 1}
            if capacity == 'control' else {'max_state_bytes': proof.encoded_bytes - 1}))
        from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
        reservation = PublicationReservation(graph, physical.stages, bounds)
        changed = replace(physical, bounds=bounds,
            residency=replace(physical.residency, control_reserved_bytes=reservation.maximum))
    with pytest.raises(DataflowError, match='Whole completion exceeds'):
        validate_whole_completion_bounds(graph, changed)
