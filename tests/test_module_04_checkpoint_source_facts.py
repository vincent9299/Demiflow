"""Compiler capture queries keep the original sealed source format evidence."""
import pytest

from demiflow import data
from demiflow.execution.compiler_support.capabilities import checkpoint_capture_memory
from test_module_04_runtime_fixtures import prepared


@pytest.fixture(autouse=True)
def original_cut_protocol(monkeypatch):
    # These queries prove the original common-cut capture/storage format.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


def test_native_capture_uses_original_snapshots_after_source_is_gone(tmp_path):
    import pyarrow.csv as pacsv

    path = tmp_path / 'rows.csv'
    path.write_text('x\n1\n2\n3\n')
    dataset = data.read_csv(str(path), read_options=pacsv.ReadOptions(block_size=4096)).select_columns(['x'])
    with prepared(tmp_path, dataset, limits={'memory_bytes': 8 * 1024**3,
            'max_batch_bytes': 8 * 1024**2, 'max_row_bytes': 256,
            'max_scratch_bytes': 512 * 1024**2},
            options={'max_active_workers': 3, 'default_partitions': 1}) as ex:
        physical = ex._physical
        path.unlink()  # Only the sealed source facts may be used by this query.
        args = dict(bounds=physical.bounds, splits=physical.splits, stages=physical.stages,
                    exchanges=physical.exchanges, policy=physical.policy)
        for stage in physical.stages:
            memory = checkpoint_capture_memory(ex._graph, stage, sources=physical.sources, **args)
            assert memory is not None and memory.additional_bytes > 0
            assert checkpoint_capture_memory(ex._graph, stage, sources=(), **args) is None


def test_public_compile_and_final_validation_forward_same_snapshots(tmp_path, monkeypatch):
    import inspect
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.checkpoint import coordinator
    from demiflow.planning.dataflow_place import validate_physical_dataflow

    observed = []
    for module, name in ((checkpoint_budget, 'work_snapshot_bounds'),
                         (coordinator, 'checkpoint_storage_bound')):
        original = getattr(module, name)
        def record(*args, _name=name, _original=original, **kwargs):
            # 13's own work_snapshot_bounds caller is a separate owner change.
            if inspect.currentframe().f_back.f_code.co_filename.endswith('/compiler_support/capabilities.py'):
                assert kwargs.get('sources')
                observed.append((_name, kwargs['sources'], kwargs['splits']))
            return _original(*args, **kwargs)
        monkeypatch.setattr(module, name, record)
    with prepared(tmp_path, data.range(8).select_columns(['id']),
            limits={'max_row_bytes': 128, 'max_scratch_bytes': 512 * 1024**2,
                    'memory_bytes': 1024**3}, options={'default_partitions': 1}) as ex:
        validate_physical_dataflow(ex._graph, ex._physical)
        assert {name for name, _, _ in observed} == {'work_snapshot_bounds', 'checkpoint_storage_bound'}
        assert all(sources == ex._physical.sources and splits == ex._physical.splits
                   for _, sources, splits in observed)
