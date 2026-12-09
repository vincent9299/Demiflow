"""Memory source permission is logical; retained parents and reliable saving are separate."""
from dataclasses import replace

from demiflow import data
from demiflow.execution.worker.checkpoint_budget import chunk_snapshot_overhead, checkpoint_row_format_bound
from contextlib import contextmanager
import pytest


def identity_row(row):
    return row


@contextmanager
def prepared(tmp_path, dataset, *, limits, options):
    # These queries describe legacy chunk windows and their global capture.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    with pytest.MonkeyPatch.context() as patch:
        select_legacy_checkpoint(patch)
        with _prepared(tmp_path, dataset, limits=limits, options=options) as value:
            yield value


@contextmanager
def _prepared(tmp_path, dataset, *, limits, options):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request, declare_action_v3
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import make_driver_services, admitted_worker_host
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    class PreparationOnly(Exception):
        pass
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2,
                'max_state_bytes': 32*1024**2, 'max_control_bytes': 64*1024**2,
                'max_batch_bytes': 4096, **limits}) as run:
            arguments = {'max_rows': 100, 'max_bytes': 1048576}
            declaration = declare_action_v3(dataset._source, dataset._plan,
                kind='take_all', arguments=arguments, sink_declaration=None)
            with run.action(declaration):
                request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                    kind='take_all', arguments=arguments)
                policy, bounds = resolve_runtime_policy({'fusion': False, **options}, run.limits, provider='local')
                services = make_driver_services(request.action, policy=policy, bounds=bounds,
                    deployment=admitted_worker_host(request).control)
                execution = DataflowExecution(request, services=services)
                try:
                    execution.prepare()
                    yield execution
                finally:
                    execution.close()
                raise PreparationOnly()
from demiflow.execution.contracts.dataflow import ChunkPolicy
from demiflow.execution.contracts.dataflow_codec import compute_chunk_domain_id


def candidate(execution, *, rows):
    g, p = execution._graph, execution._physical
    occurrences = tuple(node.occurrence_id for node in g.nodes)
    splits = tuple(split.split_id for split in p.splits)
    mode, = {item.mode for item in p.exchanges}
    from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds
    snapshots = {source.source_id: source for source in p.sources}
    metadata = [source_chunk_metadata_bounds(snapshots[split.source_id], split, bounds=p.bounds) for split in p.splits]
    return ChunkPolicy('demiflow.chunk-policy.v1',
        compute_chunk_domain_id(g.action_id, p.plan_revision, occurrences, splits),
        occurrences, splits, rows, p.bounds.max_resident_bytes, 2, mode,
        p.bounds.max_resident_bytes, 0 if mode == 'memory_incremental' else p.bounds.max_spill_bytes,
        p.bounds.max_control_bytes, max(value[0] for value in metadata), max(value[1] for value in metadata))


def test_memory_input_permission_does_not_grant_away_reliable_capture(tmp_path):
    with prepared(tmp_path, data.range(8).map(identity_row),
            limits={'memory_bytes': 1024**3, 'max_scratch_bytes': 512*1024**2, 'max_row_bytes': 128},
            options={'max_active_workers': 3, 'default_partitions': 1}) as execution:
        g, p = execution._graph, execution._physical
        cp = candidate(execution, rows=2)
        assert cp.handoff_mode == 'memory_incremental'
        logical = cp.max_rows * p.bounds.max_row_bytes
        args = dict(exchanges=p.exchanges, sources=p.sources, splits=p.splits,
                    policy=p.policy, bounds=p.bounds)
        original = chunk_snapshot_overhead(g, p.stages, chunk_policy=cp, **args)
        narrow = chunk_snapshot_overhead(g, p.stages, chunk_policy=replace(cp, max_input_bytes=logical), **args)
        assert narrow is not None and narrow == original
        assert narrow.input_bytes == logical
        assert narrow.chunk_resident_bytes > logical
        assert narrow.material_bytes > logical
        assert all(value.capture_bytes > logical and value.save_bytes > logical
                   for _, value in narrow.stage_capture_memory)
        assert chunk_snapshot_overhead(g, p.stages,
            chunk_policy=replace(cp, max_input_bytes=logical-1), **args) is None
        assert chunk_snapshot_overhead(g, p.stages, chunk_policy=cp,
            **dict(args, bounds=replace(p.bounds, max_spill_bytes=4096))) is None
        from demiflow.execution.worker.checkpoint_budget import source_frame_storage_bound
        frame = source_frame_storage_bound(source_record_metadata_bytes=cp.source_record_metadata_bytes, bounds=p.bounds)
        durable = replace(cp, handoff_mode='durable_incremental', max_chunk_spill_bytes=p.bounds.max_spill_bytes)
        durable_args = dict(args, exchanges=tuple(replace(spec, mode='durable_incremental') for spec in p.exchanges))
        proof = chunk_snapshot_overhead(g, p.stages, chunk_policy=durable, **durable_args)
        assert proof is not None and proof.input_bytes == cp.max_rows * frame
        assert proof.chunk_spill_bytes > proof.input_bytes and proof.material_bytes == 0
        assert chunk_snapshot_overhead(g, p.stages, chunk_policy=replace(durable, max_input_bytes=logical), **durable_args) is None


def test_original_one_mib_completion_control_refuses_before_business(tmp_path, monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='Original control reservation cannot hold') as failure:
        with prepared(tmp_path, data.range(8).map(identity_row), limits={
                'memory_bytes': 1024**3, 'max_scratch_bytes': 512*1024**2,
                'max_row_bytes': 128, 'max_state_bytes': 1024**2, 'max_control_bytes': 1024**2},
                options={'max_active_workers': 3, 'default_partitions': 1}):
            pytest.fail('An unadmitted completion reached the prepared plan')
    assert failure.value.code == 'RESOURCE_INFEASIBLE'
