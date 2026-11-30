"""One sealed SDK graph drives both passive limits and Worker admission."""
from contextlib import contextmanager
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.worker.checkpoint_budget import checkpoint_work_windows


def identity_row(row):
    return row


@contextmanager
def prepared(tmp_path, dataset):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import make_driver_services
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_real_seams import PreparationOnly
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2,
                'max_scratch_bytes': 64 * 1024**2, 'max_state_bytes': 1024**2,
                'max_control_bytes': 1024**2, 'max_row_bytes': 4096, 'max_batch_bytes': 4096}) as run:
            request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                kind='take_all', arguments={'max_rows': 100, 'max_bytes': 1048576})
            policy, bounds = resolve_runtime_policy({'fusion': False, 'max_active_workers': 8},
                run.limits, provider='local')
            services = make_driver_services(request.action, policy=policy, bounds=bounds)
            execution = DataflowExecution(request, services=services)
            try:
                execution.prepare()
                yield execution
            finally:
                execution.close()
            raise PreparationOnly()


def query(execution, **changes):
    p = execution._physical
    args = dict(exchanges=p.exchanges, splits=p.splits, policy=p.policy, bounds=p.bounds)
    args.update(changes)
    return checkpoint_work_windows(execution._graph, p.stages, **args)


def test_real_unfused_scalar_plan_has_independent_business_and_ingress(tmp_path):
    with prepared(tmp_path, data.range(16).map(identity_row)) as execution:
        p = execution._physical
        assert len(p.stages) > 1
        windows = query(execution)
        assert windows is not None and set(windows) == {stage.stage_id for stage in p.stages}
        assert all(window.admission_units == 4 for window in windows.values())
        terminals = {n.occurrence_id for n in execution._graph.nodes if n.kind == 'terminal'}
        for stage in p.stages:
            window = windows[stage.stage_id]
            assert set(window.entries)
            for entry in window.entries.values():
                assert entry.input_rows == 1
                for output in entry.outputs:
                    assert output.rows == output.deliveries == 1
                    assert output.payload_bytes == p.bounds.max_row_bytes
            if set(stage.occurrences) & terminals:
                assert all(not entry.outputs for entry in window.entries.values())
            for ingress in window.ingress.values():
                assert ingress.rows == 8  # Old ACK + current upstream window; never reset by ACK.
                assert ingress.body_bytes > ingress.payload_bytes
                assert ingress.descriptor_limit == ingress.rows
        # A resource grant is not a source of a larger hard window.
        altered = tuple(replace(stage, resident_bytes=stage.resident_bytes * 2) for stage in p.stages)
        assert checkpoint_work_windows(execution._graph, altered, exchanges=p.exchanges,
            splits=p.splits, policy=p.policy, bounds=p.bounds) == windows


def test_unknown_whole_generator_is_not_admitted_as_one_scalar_row(tmp_path):
    def expand(row):
        yield row
        yield row
    with prepared(tmp_path, data.range(4).flat_map(expand)) as execution:
        assert query(execution) is None
