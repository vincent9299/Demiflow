"""Domain-owned sort runs and readers close on completion, failure and cancellation."""
from collections import defaultdict
from types import SimpleNamespace

import pyarrow as pa
import pytest

from demiflow.execution.kernels import lance_keys, relational_region
from demiflow.execution.kernels.join_spool import bind_spool
from demiflow.operators.relational_region import RegionSpool
from test_module_12_followthrough import _output_store
from test_runtime_v3_k import rec, rid, spec, rows_of


def group_services(run, store, *, check_stop):
    """Component's explicit work/spill identity; actual grant admission is separate."""
    from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
    work = SimpleNamespace(work_id=rid('original-work'))
    scope = make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',
        run_id=run.ref.run_id, action_id=store._journal._action.action_id,
        plan_id=rid('component-plan'), plan_revision=1, allocation_id='allocation', boot_id='boot',
        work_id=work.work_id, assignment_epoch=1, stage_id='stage', occurrence_id=rid('occ-groups'),
        kernel_spill_bytes=store._bounds.max_spill_bytes), bounds=store._bounds)
    return SimpleNamespace(store=store, bounds=store._bounds, assignment=None,
        check_stop=check_stop, work=work, kernel_spill_scope=scope)


def observe_runs(store, monkeypatch):
    created, released = [], []
    put, release = store.put, store.release
    def write(*args, **kwargs):
        ref = put(*args, **kwargs)
        if ref.media_type == 'application/x-demiflow-record-v1':
            created.append(ref)
        return ref
    def drop(ref, **kwargs):
        released.append(ref)
        return release(ref, **kwargs)
    monkeypatch.setattr(store, 'put', write)
    monkeypatch.setattr(store, 'release', drop)
    return created, released


@pytest.mark.parametrize('finish', ['complete', 'close', 'failure'])
def test_region_group_sort_releases_its_original_runs(tmp_path, monkeypatch, finish):
    rows = [{'a': None, 'b': 1, 'value': i} for i in range(3)]
    with _output_store(tmp_path) as (run, store, _):
        stopped = False
        def check():
            if stopped:
                raise TimeoutError('original work cancelled')
            run.check_stop()
        svc = group_services(run, store, check_stop=check)
        created, released = observe_runs(store, monkeypatch)
        runtime = object.__new__(relational_region.RelationalRegionRuntime)
        runtime.services, runtime.counters = svc, defaultdict(int)
        runtime.plan = SimpleNamespace(region_id='original-region',
            group_batch_bytes=lambda bounds: bounds.max_resident_bytes)
        policy = spec('groups', {'on': ['a', 'b'], 'max_rows': 1})
        with store.scratch(max_bytes=svc.bounds.max_spill_bytes,
                           max_io_bytes=svc.bounds.max_row_bytes) as file:
            arena = bind_spool(file, svc, spool_type=RegionSpool, configurations=[],
                counters=runtime.counters, hydrate_record=lambda r: (dict(r.inline), r.schema_ref),
                reference_id=lambda index, sequence: rid((index, sequence)))
            chains, _ = arena.partition_input((rec(row, sequence=i) for i, row in enumerate(rows)), ('a', 'b'))
            output = runtime._ordered_groups(arena, chains, policy)
            try:
                first = next(output)
                assert rows_of([first]) == [{'a': None, 'b': 1, 'items': [rows[0]],
                                             'group_index': 0, 'group_last': False}]
                if finish == 'complete':
                    rest = rows_of(list(output))
                    assert [row['items'][0] for row in rest] == rows[1:]
                    assert [row['group_last'] for row in rest] == [False, True]
                elif finish == 'failure':
                    stopped = True
                    with pytest.raises(TimeoutError, match='original work cancelled'):
                        list(output)
            finally:
                output.close()
            assert created and set(created) <= set(released)
        store.close()


@pytest.mark.parametrize('finish', ['complete', 'close', 'failure'])
def test_exclusion_closes_hydration_and_releases_sort_runs(tmp_path, monkeypatch, finish):
    from demiflow.execution.sources import source_readers
    rows = [{'k': str(i), 'value': i} for i in range(4)]
    live, calls = [0], []
    class Payload:
        schema = pa.schema([('k', pa.string()), ('value', pa.int64())])
        def __init__(self, policy, services):
            pass
        def validate_position(self, position):
            assert position['row_id'] == position['index']
        def scan_order(self, position):
            return position['index']
        def hydration_rows(self, *, bulk):
            return 2
        def read_rows(self, ids, *, bulk):
            calls.append(tuple(ids))
            live[0] += 1
            try:
                for index in ids:
                    if finish == 'failure' and index == 2:
                        raise OSError('original payload read failed')
                    yield dict(rows[index])
            finally:
                live[0] -= 1
    monkeypatch.setattr(source_readers, 'PinnedKeyPayload', Payload)
    with _output_store(tmp_path) as (run, store, _):
        svc = SimpleNamespace(store=store, bounds=store._bounds, assignment=None, check_stop=run.check_stop)
        created, released = observe_runs(store, monkeypatch)
        left = (rec(row, sequence=i, position={'index': i, 'row_id': i}) for i, row in enumerate(rows))
        right = iter([rec({'k': '1'})])
        output = lance_keys.exclude_keys(left, right, spec=spec('exclude_keys', {'on': ['k']}), services=svc)
        try:
            first = next(output)
            assert rows_of([first]) == [rows[0]] and live == [1]
            if finish == 'complete':
                assert rows_of(list(output)) == rows[2:]
            elif finish == 'failure':
                with pytest.raises(OSError, match='original payload read failed'):
                    list(output)
        finally:
            output.close()
        assert calls and live == [0]
        assert created and set(created) <= set(released)
        store.close()
