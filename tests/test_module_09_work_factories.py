"""Passive physical preparation creates no work's kernel/reader factories."""
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_runtime_v3_b import worker_env, _start


def test_actual_work_service_prepares_once_after_binding_and_reuses_verified_programs(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make('transform', load=False)
        worker = item.worker
        original = worker._prepare_factories
        prepared = []
        def prepare(*args):
            prepared.append((worker._services.work, worker._services.assignment_epoch,
                             threading.current_thread(), worker._services.programs))
            return original(*args)
        monkeypatch.setattr(worker, '_prepare_factories', prepare)
        worker.load(item.assignment)
        programs = worker._instance_services.programs
        assert not prepared
        assert worker._node_specs == worker._kernel_specs == worker._snapshot_by_source == {}
        assert not worker._kernels and not worker._readers
        _start(worker)
        assert prepared == [(item.work, item.epoch, worker._work_start_thread, programs)]
        assert prepared[0][3] is programs and worker._services.programs is programs
        assert set(worker._node_specs) == set(item.stage.occurrences)
        assert set(worker._kernel_specs) == set(item.stage.occurrences)
        _start(worker)
        assert len(prepared) == 1


def test_factories_select_current_stage_from_the_verified_physical_allowlist(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        original = item.worker
        work = item.execution._initial_work(item.stage, item.stage.partitions[0])
        worker = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
        worker._state, worker._work_binding = 'starting', (work, 1)
        worker._instance_services = original._instance_services
        worker._services = NS(work=work, assignment_epoch=1, constants=original._instance_services.constants)
        worker._work_source_splits = tuple(split for split in item.assignment.source_splits
                                          if split.split_id in work.source_split_ids)
        # All objects come from the same real sealed plan. This tests09's
        # selection, not permission to broaden a physical lease.
        assignment = NS(stages=original._physical.stages,
            model_bindings=item.assignment.model_bindings,
            inputs=original._physical.exchanges, outputs=original._physical.exchanges)
        worker._prepare_factories(assignment, original._graph, original._physical)
        assert worker._node_specs.keys() == set(item.stage.occurrences)
        assert set(worker._snapshot_by_source) == {split.source_id for split in worker._work_source_splits}
        edges = {edge.edge_id: edge for edge in original._graph.edges}
        assert all(edges[spec.edge_id].consumer in item.stage.occurrences for spec in worker._input_specs)
        assert all(edges[spec.edge_id].producer in item.stage.occurrences for spec in worker._output_specs)


@pytest.mark.parametrize('state,binding', [('loaded', True), ('starting', False)])
def test_no_factory_projection_before_current_work_admission(state, binding):
    worker = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    work = NS(stage_id='stage')
    worker._services = NS(work=work, assignment_epoch=1)
    worker._state = state
    worker._work_binding = (work, 1) if binding else None
    with pytest.raises(DataflowError, match='starting work'):
        worker._prepare_factories(None, None, None)
