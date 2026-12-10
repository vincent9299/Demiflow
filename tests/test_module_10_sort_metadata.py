"""Original sort metadata is measured across build/merge and failure cleanup."""
from dataclasses import replace
from datetime import date
from decimal import Decimal
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import metadata_bytes
from demiflow.execution.kernels import ordering
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_c import bounds, make
from test_runtime_v3_shuffle_seed import _record


def services(store, *, resident=65536):
    return SimpleNamespace(store=store, assignment=None, check_stop=lambda: None,
        bounds=bounds(max_resident_bytes=resident, max_row_bytes=8192,
                      max_batch_bytes=16384, max_spill_bytes=8*1024**2, max_open_files=12))


def specification():
    return make('KernelSpec', kind='SortOp', configuration={
        'keys': ['k'], 'occurrence_id': 'a'*64, 'descending': False})


def records(count):
    rows = [{'k': i % 7, 'value': (date(2026, 11, 16), b'bytes', Decimal('1.2'),
                                  frozenset({i}), -0.0)} for i in reversed(range(count))]
    return rows, (_record(row, i, max_bytes=8192) for i, row in enumerate(rows))


@pytest.mark.parametrize('count,resident', [(12,65536), (40,262144), (1000,1048576)])
def test_actual_store_sort_uses_original_metadata_window_and_preserves_typed_members(tmp_path, monkeypatch, count, resident):
    rows, inputs = records(count)
    with store_fixture(tmp_path, ceiling=8*1024**2) as (_, store, _):
        svc, spec = services(store, resident=resident), specification()
        _, metadata, window = ordering.sort_windows(svc)
        written, released, active = [], [], [0]
        io = [0]
        put, release, read = store.put, store.release, store.read

        def observed_put(*args, **kwargs):
            ref = put(*args, **kwargs)
            written.append(ref)
            return ref

        def observed_release(ref, **kwargs):
            release(ref, **kwargs)
            released.append(ref)

        def observed_read(*args, **kwargs):
            active[0] += 1
            reader = read(*args, **kwargs)
            try:
                for chunk in reader:
                    io[0] += len(chunk)
                    yield chunk
            finally:
                reader.close()
                active[0] -= 1

        monkeypatch.setattr(store, 'put', observed_put)
        monkeypatch.setattr(store, 'release', observed_release)
        monkeypatch.setattr(store, 'read', observed_read)
        runs = ordering.build_sort_runs(inputs, spec=spec, services=svc, window=window)
        try:
            assert len(runs) > 1
            assert 2 * metadata_bytes(runs) <= metadata
            assert len(written) == len(runs)  # No repeated merging while building.
            result = list(ordering.merge_sort_runs(runs, spec=spec, services=svc, window=window))
            assert [dict(item.inline) for item in result] == sorted(rows, key=lambda row: row['k'])
            assert sorted(item.sequence for item in result) == list(range(count))
            assert io[0] <= 4 * sum(ref.size_bytes for ref in runs)
        finally:
            ordering._release_runs(runs, svc)
        assert active == [0]
        assert set(written) <= set(released)
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_genuinely_exhausted_metadata_releases_the_just_published_unadopted_run(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        svc, spec = services(store), specification()
        _, _, window = ordering.sort_windows(svc)
        window = replace(window, run_metadata_bytes=512)
        written, released = [], []
        put, release = store.put, store.release

        def observed_put(*args, **kwargs):
            ref = put(*args, **kwargs)
            written.append(ref)
            return ref

        def observed_release(ref, **kwargs):
            release(ref, **kwargs)
            released.append(ref)

        monkeypatch.setattr(store, 'put', observed_put)
        monkeypatch.setattr(store, 'release', observed_release)
        with pytest.raises(DataflowError, match='references exceed the metadata window'):
            ordering.build_sort_runs(records(12)[1], spec=spec, services=svc, window=window)
        assert len(written) == 1 and released == written


def test_merge_counts_original_runs_with_new_output_and_releases_only_new_runs_on_failure(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        svc, spec = services(store), specification()
        _, _, window = ordering.sort_windows(svc)
        runs = ordering.build_sort_runs(records(12)[1], spec=spec, services=svc, window=window)
        put, release = store.put, store.release
        written, released = [], []

        def observed_put(*args, **kwargs):
            ref = put(*args, **kwargs)
            written.append(ref)
            return ref

        def observed_release(ref, **kwargs):
            release(ref, **kwargs)
            released.append(ref)

        monkeypatch.setattr(store, 'put', observed_put)
        monkeypatch.setattr(store, 'release', observed_release)
        # Admit the original refs/list slots, then require real accounting of
        # the newly published intermediate before another merge step.
        limit = metadata_bytes((runs, runs, [])) + 192
        limited = replace(window, merge_fan_in=2, run_metadata_bytes=limit)
        try:
            with pytest.raises(DataflowError, match='merge references exceed'):
                list(ordering.merge_sort_runs(runs, spec=spec, services=svc, window=limited))
            assert written and released == written
            assert not any(ref in released for ref in runs)
            assert all(store.inspect(ref) for ref in runs)
        finally:
            ordering._release_runs(runs, svc)
        assert not list((store.root / store.store_id / 'staging').iterdir())
