"""Single-compilation reuse of source-owned scalar format proofs."""
from contextvars import Context
from dataclasses import replace

import pytest

from demiflow.execution.compiler_support.capabilities import compilation_proofs
from demiflow.execution.contracts.dataflow import Bounds, SourceSnapshot, SourceSplit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources import chunk_metadata as source
from runtime_v3_support import DEFAULT_BOUNDS


def _inputs(partition=0):
    snapshot = SourceSnapshot('a' * 64, 'range', {'count': 10}, True, 'seek', None)
    locator = dict(partition=partition, start=partition, end=partition + 1)
    split = SourceSplit(identity([snapshot.source_id, locator]), snapshot.source_id,
                        locator, {'next': partition}, None, 'local')
    return snapshot, split, Bounds(**DEFAULT_BOUNDS)


def _facts(snapshot, split, bounds):
    return tuple(query(snapshot, split, bounds=bounds) for query in (
        source.source_chunk_metadata_bounds, source.source_control_node_bound,
        source.source_control_memory_bound, source.source_record_memory_bound))


@pytest.fixture
def calls(monkeypatch):
    templates = source._source_templates
    seen = []

    def counted(snapshot, split):
        seen.append(split.split_id)
        return templates(snapshot, split)

    monkeypatch.setattr(source, '_source_templates', counted)
    return seen


def test_compilation_reuses_only_original_source_split_and_bounds(calls):
    snapshot, split, bounds = _inputs()
    full = _facts(snapshot, split, bounds)
    assert all(full)
    with compilation_proofs():
        for case in ((replace(snapshot, kind='unknown'), split, bounds),
                     (snapshot, split, replace(bounds, max_resident_bytes=128)),
                     (snapshot, replace(split, start_cursor={'index': 0}), bounds)):
            assert _facts(snapshot, split, bounds) == full
            expected = Context().run(_facts, *case)
            before = len(calls)
            assert _facts(*case) == expected != full
            assert len(calls) > before
            after = len(calls)
            assert _facts(*case) == expected and len(calls) == after
        assert len(source._compilation_sources.get()) == 1
        bad = replace(split, start_cursor={'next': False})
        for _ in range(2):
            with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
                source.source_chunk_metadata_bounds(snapshot, bad, bounds=bounds)
        assert _facts(snapshot, split, bounds) == full


def test_cursor_memory_is_independent_when_record_metadata_is_too_large():
    snapshot, split, bounds = _inputs()
    snapshot = replace(snapshot, kind='materialized')
    split = replace(split, start_cursor={'index': 0})
    expected = _facts(snapshot, split, bounds)
    assert expected[2] is not None
    assert expected == (None, None, expected[2], None)
    with compilation_proofs():
        assert _facts(snapshot, split, bounds) == _facts(snapshot, split, bounds) == expected


def test_scopes_are_isolated_and_release_entries_on_error(calls):
    snapshot, split, bounds = _inputs()

    def query():
        return source.source_chunk_metadata_bounds(snapshot, split, bounds=bounds)

    with compilation_proofs():
        outer = source._compilation_sources.get()
        result = query()
        assert result and query() == result and len(calls) == 1
        with pytest.raises(RuntimeError):
            with compilation_proofs():
                inner = source._compilation_sources.get()
                assert query() == result and len(calls) == 2
                raise RuntimeError('cancelled')
        assert not inner and query() == result and len(calls) == 2
        assert Context().run(query) == result and len(calls) == 3
    assert not outer and source._compilation_sources.get() is None
    with compilation_proofs():
        assert query() == result and len(calls) == 4
    assert query() == result and len(calls) == 5


def test_excess_splits_use_uncached_proofs(monkeypatch, calls):
    monkeypatch.setattr(source, '_MAX_CACHED_SPLITS', 1)
    first, extra = _inputs(), _inputs(1)
    expected = _facts(*extra)
    with compilation_proofs():
        _facts(*first)
        for _ in range(2):
            before = len(calls)
            assert _facts(*extra) == expected and len(calls) > before
        assert tuple(source._compilation_sources.get()) == (first[1].split_id,)
