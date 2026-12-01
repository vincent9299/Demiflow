from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from types import SimpleNamespace
import weakref

import pyarrow as pa
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.operators.key_exclusion import BatchKeySelection


def _scan(dtype, count, batch_rows, chunk_bound):
    return SimpleNamespace(dtype=dtype, count=count, batch_rows=batch_rows, chunk_bound=chunk_bound)


def _selection(window=128 << 10):
    return BatchKeySelection(dtype=pa.int64(), max_resident_bytes=window)


def _keys(values, ids=None):
    arrays = [values if isinstance(values, pa.Array) else pa.array(values, type=pa.int64())]
    if ids is None:
        return pa.record_batch(arrays, names=['key'])
    return pa.record_batch([*arrays, pa.array(ids, type=pa.uint64())], names=['key', '_rowid'])


def _survivors(selection, *, skip=0, batch_size=2, check_stop=lambda: None):
    batches = selection.survivors(check_stop=check_stop, skip=skip, batch_size=batch_size)
    return [row for batch in batches for row in batch.to_pylist()]


def test_fixed_key_admission_requires_matching_integer_types_and_room():
    signed = _scan(pa.int64(), 12, 4, 3)
    smaller = _scan(pa.int32(), 12, 4, 3)
    strings = _scan(pa.string(), 12, 4, 3)
    invalid = _scan(pa.int64(), 13, 4, 3)
    assert BatchKeySelection.admits(signed, signed, max_resident_bytes=16 << 10)
    assert not BatchKeySelection.admits(signed, signed, max_resident_bytes=1 << 10)
    assert not BatchKeySelection.admits(signed, smaller, max_resident_bytes=16 << 10)
    assert not BatchKeySelection.admits(strings, strings, max_resident_bytes=16 << 10)
    assert not BatchKeySelection.admits(invalid, signed, max_resident_bytes=16 << 10)


@pytest.mark.parametrize('skip', [0, 2, 5])
def test_survivors_preserve_null_duplicates_order_and_confirmed_prefix(skip):
    selection = _selection()
    selection.append('lkeys', 7, 4, _keys([4, None, 9, -1], [44, 45, 46, 47]))
    selection.append('lkeys', 9, 0, _keys([9, 6, 6, 17], [81, 82, 83, 84]))
    selection.append('rkeys', 3, 0, _keys([9, None]))
    selection.append('rkeys', 4, 11, _keys([-1, 9]))
    expected = [
        (7, 4, 44), (7, 5, 45), (9, 1, 82), (9, 2, 83), (9, 3, 84),
    ]
    assert _survivors(selection, skip=skip, batch_size=1) == [
        dict(fragment_id=f, row_offset=o, row_id=i) for f, o, i in expected[skip:]
    ]


def test_empty_sides_consume_confirmed_prefix_only_over_surviving_rows():
    empty_left = _selection()
    empty_left.append('rkeys', 0, 0, _keys([None, 2]))
    assert _survivors(empty_left) == []

    empty_right = _selection()
    empty_right.append('lkeys', 2, 6, _keys([None, 2], [33, 34]))
    empty_right.append('rkeys', 5, 0, _keys([]))
    assert _survivors(empty_right, skip=1) == [dict(fragment_id=2, row_offset=7, row_id=34)]

    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        _survivors(_selection(), skip=1)


def test_retained_parent_buffer_grant_is_checked_before_append():
    selection = _selection(window=4096)
    parents = pa.array(range(4096), type=pa.int64())
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        selection.append('lkeys', 1, 0, _keys(parents.slice(0, 1), [9]))

    # Neither the rejected key nor its position becomes part of the selection.
    selection.append('lkeys', 3, 0, _keys([5], [17]))
    assert _survivors(selection) == [dict(fragment_id=3, row_offset=0, row_id=17)]


def test_slices_share_the_parent_buffer_charge():
    selection = _selection(window=70_000)
    parent = pa.array(range(8192), type=pa.int64())
    for offset in range(2):
        selection.append('lkeys', 1, offset, _keys(parent.slice(offset, 1), [19 + offset]))
    assert [row['row_id'] for row in _survivors(selection)] == [19, 20]


@pytest.mark.parametrize(('side', 'fragment', 'offset', 'batch'), [
    ('wrong', 0, 0, _keys([2])),
    ([], 0, 0, _keys([2])),
    ('lkeys', 0, 0, [2]),
    ('lkeys', 0, 0, _keys([2])),
    ('lkeys', 0, 0, _keys([2], [None])),
    ('lkeys', 0, (1 << 64) - 1, _keys([2, 3], [1, 2])),
    ('rkeys', 0, 0, _keys(pa.array([2], type=pa.int32()))),
])
def test_invalid_position_or_key_batch_fails_before_adoption(side, fragment, offset, batch):
    selection = _selection()
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        selection.append(side, fragment, offset, batch)
    assert not selection._buffers and selection._retained_bytes == 0
    assert _survivors(selection) == []


@pytest.mark.parametrize(('skip', 'batch_size'), [(True, 1), (-1, 1), (0, 0), (0, False)])
def test_invalid_selection_range(skip, batch_size):
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        _survivors(_selection(), skip=skip, batch_size=batch_size)


def test_selection_propagates_cancel_before_issuing_another_output_batch():
    selection = _selection()
    selection.append('lkeys', 1, 1, _keys([3, 4], [41, 42]))
    checks = 0

    class Stopped(Exception):
        pass

    def check_stop():
        nonlocal checks
        checks += 1
        if checks == 4:
            raise Stopped()

    stream = selection.survivors(check_stop=check_stop, skip=0, batch_size=1)
    assert next(stream).to_pylist() == [dict(fragment_id=1, row_offset=1, row_id=41)]
    with pytest.raises(Stopped):
        next(stream)


def test_completed_projection_releases_its_buffers_and_position_before_next_fragment():
    selection = _selection()
    selection.append('lkeys', 0, 0, _keys([3], [41]))
    selection.append('lkeys', 7, 4, _keys([4], [42]))
    first_key = weakref.ref(selection.columns['lkeys'][0])
    first_position = weakref.ref(selection.left_positions[0][2])
    second_key = weakref.ref(selection.columns['lkeys'][1])

    stream = selection.survivors(check_stop=lambda: None, skip=0, batch_size=1)
    try:
        first = next(stream)
        assert first.column('row_id').to_pylist() == [41]
        assert not selection._buffers
        assert next(stream).column('row_id').to_pylist() == [42]
        assert selection.left_positions[0] is None
        assert first_key() is None and first_position() is None
        assert first.column('row_id').to_pylist() == [41]
    finally:
        stream.close()
    assert not selection.columns and not selection.left_positions
    assert second_key() is None


def test_public_fixed_lance_exclusion_needs_no_datafusion(tmp_path, monkeypatch):
    import sys

    import lance

    from demiflow import data
    from demiflow.execution.contracts.relational_region import KEY_BATCH_ARROW_SUFFIX
    from demiflow.execution.hosts import datafusion as retired_host
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    from demiflow.operators import relational
    from runtime_v3_support import assert_tree_binding

    assert_tree_binding()
    monkeypatch.setitem(sys.modules, 'datafusion', None)

    def reject_sql(*args, **kwargs):
        pytest.fail('fixed-key exclusion attempted to use the SQL process')

    monkeypatch.setattr(retired_host, '_start_sql_worker', reject_sql)
    membership = relational.key_membership
    probes = []

    def contains(column, right):
        probes.append((column.type, len(column)))
        return membership(column, right)

    monkeypatch.setattr(relational, 'key_membership', contains)
    hydrated_ids = []
    hydrate = lance.LanceDataset._take_rows

    def read_rows(dataset, ids, *, columns, **options):
        hydrated_ids.extend(ids)
        return hydrate(dataset, ids, columns=columns, **options)

    monkeypatch.setattr(lance.LanceDataset, '_take_rows', read_rows)
    left = str(tmp_path / 'left.lance')
    right = str(tmp_path / 'right.lance')
    raw = [{'k': k, 'position': i} for i, k in enumerate([4, None, 9, -1, 9, 6, 6, 17])]
    lance.write_dataset(pa.Table.from_pylist(raw), left, max_rows_per_file=3, max_rows_per_group=3)
    lance.write_dataset(pa.table({'k': [9, None, -1, 9]}), right)
    # A later version must not affect the original left or right input.
    lance.write_dataset(pa.table({'k': [6]}), right, mode='append')
    expected = [row for row in raw if row['k'] not in (9, -1)]

    memory = 64 << 20
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': memory, 'max_row_bytes': 65536, 'max_batch_bytes': 2 << 20,
    }) as run, _local_execution(workers=2, partitions=1, worker_mode='thread', memory_bytes=memory):
        dataset = data.read_lance(left, version=1).exclude_keys(data.read_lance(right, version=1), on='k')
        assert list(dataset.iter_rows()) == expected
        physical = load_sealed_plan(run.directory, 'action-1', version='v3')['physical']

    assert len(physical.stages) == 1 and physical.stages[0].stage_id.endswith(KEY_BATCH_ARROW_SUFFIX)
    assert probes and all(dtype == pa.int64() for dtype, _ in probes)
    assert sum(rows for _, rows in probes) == len(raw)
    assert len(set(hydrated_ids)) == len(hydrated_ids) == len(expected)
