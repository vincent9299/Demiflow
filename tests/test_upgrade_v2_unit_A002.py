"""A002 · validate_run_plan whole-graph preflight via unified capability."""
import pytest

from demiflow.data.native_options import NativeOptions
from demiflow.data.plan import (
    CallableSpec, FilterOp, LogicalPlan, MapBatchesOp, MapOp,
    MapStreamOptions,
)
from demiflow.planning.dataflow_compile import validate_run_plan
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def _spec(fn=None):
    return CallableSpec.create(fn or (lambda row: row))


def _plan(*ops):
    return LogicalPlan(tuple(ops))


def _stream_map(**kwargs):
    return MapOp(_spec(), stream_options=MapStreamOptions(concurrency=2, **kwargs))


def test_streaming_map_plan_passes():
    assert validate_run_plan(_plan(_stream_map(execution="thread"))) is None
    assert validate_run_plan(_plan(_stream_map(execution="inline"))) is None


def test_async_map_plan_passes():
    assert validate_run_plan(_plan(MapOp(_spec(), stream_options=MapStreamOptions()))) is None


def test_synchronous_prefix_before_stream_passes():
    plan = _plan(MapOp(_spec()), FilterOp(_spec()), _stream_map())
    assert validate_run_plan(plan) is None


def test_ordinary_map_and_empty_source_plan_are_legal():
    assert validate_run_plan(_plan(MapOp(_spec()))) is None
    assert validate_run_plan(_plan()) is None


def test_registered_batch_after_stream_passes_and_unknown_kind_is_rejected():
    assert validate_run_plan(_plan(_stream_map(), MapBatchesOp(_spec()))) is None
    class UnknownOperation:
        pass
    with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
        validate_run_plan(_plan(_stream_map(), UnknownOperation()))


def test_stream_resource_options_pass_but_ray_data_pool_options_are_rejected():
    plan = _plan(MapOp(_spec(), native_options=NativeOptions(backend="ray"),
                       stream_options=MapStreamOptions()))
    assert validate_run_plan(plan) is None
    invalid = _plan(MapOp(_spec(), native_options=NativeOptions(backend='ray',
        compute_kind='actor_pool'), stream_options=MapStreamOptions()))
    with pytest.raises(ValueError, match="backend_options"):
        validate_run_plan(invalid)


def test_worker_scope_requires_callable_class():
    with pytest.raises(TypeError, match="callable class"):
        validate_run_plan(_plan(_stream_map(callable_scope="worker")))


def test_stream_map_accepts_async_callable():
    async def fn(row):
        return row

    plan = _plan(MapOp(_spec(fn), stream_options=MapStreamOptions(row_result="mapping")))
    assert validate_run_plan(plan) is None


def test_composition_limit_enforced():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    plan = _plan(*[_stream_map() for _ in range(bounds.max_nodes)])
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED.*node budget'):
        validate_run_plan(plan)


def test_run_preflight_does_not_open_source_or_prepare_lazy_write(tmp_path):
    from demiflow import data
    from demiflow.lance.model import LanceWriteSpec

    def forbidden():
        raise AssertionError('declaration preflight opened a source')
        yield

    target = tmp_path / 'unopened.lance'
    dataset = data.from_iter(forbidden).write(LanceWriteSpec(str(target), mode='create'), mode='create')
    assert validate_run_plan(dataset._plan, source=dataset._source) is None
    assert not target.exists()


def test_shared_inputs_count_once_but_all_edges_and_longest_path_are_bounded(monkeypatch):
    from dataclasses import replace
    from demiflow import data
    from demiflow.planning import dataflow_policy

    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    current = replace(bounds, max_nodes=2, max_edges=2, max_depth=2)
    monkeypatch.setattr(dataflow_policy, 'resolve_runtime_policy', lambda *a, **k: (policy, current))
    leaf = data.from_items([{'k': 1}])
    shared = leaf.union(leaf)
    assert validate_run_plan(shared._plan, source=shared._source) is None
    current = replace(bounds, max_edges=1)
    with pytest.raises(DataflowError, match='edge budget'):
        validate_run_plan(shared._plan, source=shared._source)
    # The short branch can be visited first; it cannot hide a longer path
    # through the same shared leaf.
    current = replace(bounds, max_depth=2)
    nested = shared.map(lambda row: row).union(leaf)
    with pytest.raises(DataflowError, match='depth budget'):
        validate_run_plan(nested._plan, source=nested._source)


def test_linear_operations_count_toward_edges_and_depth(monkeypatch):
    from dataclasses import replace
    from demiflow.planning import dataflow_policy

    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    current = replace(bounds, max_edges=1)
    monkeypatch.setattr(dataflow_policy, 'resolve_runtime_policy', lambda *a, **k: (policy, current))
    plan = _plan(MapOp(_spec()), FilterOp(_spec()))
    with pytest.raises(DataflowError, match='edge budget'):
        validate_run_plan(plan)
    current = replace(bounds, max_depth=2)
    with pytest.raises(DataflowError, match='depth budget'):
        validate_run_plan(plan)
