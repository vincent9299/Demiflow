"""M05-K13-6 / R2 / R3 contract tests (decision #source-bounds, 2026-12-04).

05 consumes three 14 ports frozen by the decision:
  SegmentForest.metadata_facts(*, bounds) -> {revision, root_count, metadata_bytes}
  segment_traversal_workspace_bound(*, max_depth, bounds) -> int
  range_segments(..., workspace_bytes=) traversal within the caller's window
14 has not committed them yet, so this file injects TEST-ONLY contract
doubles at those public boundaries and exercises 05's real code. Passing here
is module evidence only; it is not the real 14 combination.
"""
import json
from dataclasses import replace
from types import MappingProxyType, SimpleNamespace as NS

import pytest

from demiflow.data.sources import ItemsSource
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
from demiflow.execution.sources import literal_source
from demiflow.execution.sources.literal_source import literal_reference
from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits, open_source_reader
from demiflow.execution.storage import segments
from test_runtime_v3_s import FakeStore, make_bounds, source_policy

_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


class Contract14Double:
    """Test-only doubles of the three frozen 14 ports; never production code."""
    def __init__(self, *, unit=8192):
        self.unit = unit
        self.facts_calls = 0
        self.bounds_calls = []
        self.traversals = []

    # SegmentForest.metadata_facts(*, bounds)
    def metadata_facts(self_double):
        def facts(forest, *, bounds):
            if bounds != forest.bounds:
                raise DataflowError('INVALID_CONTRACT', 'Forest facts require original bounds')
            self_double.facts_calls += 1
            forest._double_revision = getattr(forest, '_double_revision', 0)
            return MappingProxyType(dict(revision=forest._double_revision, root_count=len(forest.roots),
                                         metadata_bytes=metadata_bytes(forest.roots)))
        return facts

    # segment_traversal_workspace_bound(*, max_depth, bounds)
    def traversal_bound(self, *, max_depth, bounds):
        if type(max_depth) is not int or not 0 <= max_depth <= bounds.max_depth:
            raise DataflowError('INVALID_CONTRACT', 'Traversal depth exceeds original bound')
        self.bounds_calls.append(max_depth)
        return self.unit * (max_depth + 2)

    # range_segments(..., workspace_bytes=): DFS bounded by the caller window.
    def range_segments(self, store, root, bounds, *, start, end, frame_call=None, on_retained=None,
                       workspace_bytes=None):
        maximum = min(bounds.max_control_bytes, bounds.max_resident_bytes)
        if type(workspace_bytes) is not int or not 0 < workspace_bytes <= maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Traversal workspace exceeds original control/resident window')
        self.traversals.append(dict(workspace=workspace_bytes, state=bounds.max_state_bytes))
        call = frame_call or (lambda function, *args, **kwargs: function(*args, **kwargs))
        stack = [(root, None, 0)]
        try:
            while stack:
                ref, expected, offset = stack.pop()
                if expected is not None and (offset >= end or offset + expected['rows'] <= start):
                    continue
                if ref.media_type != segments.SEGMENTS_MEDIA:
                    yield ref, offset, expected['rows']
                    continue
                raw = b''.join(store.read(ref, max_bytes=bounds.max_control_bytes))
                node = json.loads(raw)
                held = metadata_bytes(stack) + 4 * len(raw)
                if held > workspace_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'terminal traversal metadata exceeds its original window')
                call(admit_workspace, held, bounds)
                if on_retained is not None:
                    on_retained(held)
                position = offset + node['rows']
                for child in reversed(node['children']):
                    position -= child['rows']
                    stack.append((ArtifactRef(**child['ref']), child, position))
        finally:
            if on_retained is not None:
                on_retained(0)

    def install(self, monkeypatch):
        monkeypatch.setattr(segments.SegmentForest, 'metadata_facts', self.metadata_facts(), raising=False)
        monkeypatch.setattr(segments, 'segment_traversal_workspace_bound', self.traversal_bound, raising=False)
        monkeypatch.setattr(literal_source, 'range_segments', self.range_segments)
        return self


def example(count=270):
    return tuple({'i': i, 'payload': bytes([i % 251]) * 280,
                  'typed': (b'\x00\xff', [i, -0.0, 0.0], None)} for i in range(count))


class ChunkedStore(FakeStore):
    """FakeStore with the 16 ArtifactStore.read chunk_bytes keyword."""
    def read(self, ref, *, max_bytes, chunk_bytes=None):
        data = b''.join(super().read(ref, max_bytes=max_bytes))
        step = chunk_bytes or max(1, len(data))
        for index in range(0, len(data), step):
            yield data[index:index + step]
        if not data:
            yield b''


def _literal(bounds, count=270):
    store = ChunkedStore()
    source = ItemsSource(example(count))
    reference = literal_reference(source, bounds)
    assert reference is not None  # large enough to stage literal segments
    snapshot = snapshot_source(source, action=NS(action_id='literal-contract'), store=store, bounds=bounds,
                               policy=replace(source_policy(), store_id=store.store_id))
    assert snapshot.manifest_ref is not None
    from demiflow.execution.contracts.dataflow import LoadedProgram
    from demiflow.execution.contracts.recovery_contract import identity
    services = NS(store=store, bounds=bounds, assignment=NS(stages=()), check_stop=lambda: None,
                  programs={snapshot.source_id: LoadedProgram('source', reference, identity(['program']))},
                  host_source_domains=('literal-domain',), host_store_domains=(store.store_id,))
    return source, snapshot, services


def _read_all(reader):
    rows = []
    while True:
        poll = reader.next_record()
        if poll.status == 'eoi':
            return rows
        rows.append(thaw_record_value(poll.record.inline))


def test_4kib_state_split_seek_traverses_in_caller_window_and_meters_forest_facts(monkeypatch):
    double = Contract14Double().install(monkeypatch)
    bounds = make_bounds(max_state_bytes=4096, max_row_bytes=8192, max_batch_bytes=16384, max_pending_events=11)
    source, snapshot, services = _literal(bounds)
    assert double.facts_calls > 0  # staging sized its forest through metadata_facts
    splits = plan_source_splits(snapshot, source, target_partitions=3, bounds=bounds,
                                required_domain='literal-domain')
    actual = []
    for split in splits:
        reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                    register_opening=register_opening)
        first = reader.next_record().record
        actual.append(thaw_record_value(first.inline))
        reader.acknowledge_output()
        cursor = reader.snapshot()
        reader.close()
        resumed = open_source_reader(snapshot, split, cursor=cursor, services=services,
                                     register_opening=register_opening)
        actual.extend(_read_all(resumed))
        resumed.close()
    assert actual == list(source.items)
    # Every traversal used the caller window (not max_state_bytes=4096).
    assert double.traversals and all(t['workspace'] > t['state'] for t in double.traversals)
    depth = min(bounds.max_depth, len(source.items).bit_length() + 1)
    assert set(double.bounds_calls) == {depth}
    assert all(t['workspace'] == double.unit * (depth + 2) for t in double.traversals)


def test_window_is_admitted_in_the_original_frame_before_any_traversal(monkeypatch):
    double = Contract14Double().install(monkeypatch)
    bounds = make_bounds(max_state_bytes=4096, max_row_bytes=8192, max_batch_bytes=16384)
    source, snapshot, services = _literal(bounds)
    split = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds,
                               required_domain='literal-domain')[0]
    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                register_opening=register_opening)
    window = double.unit * (min(bounds.max_depth, len(source.items).bit_length() + 1) + 2)
    seen = []
    def frame(function, *args, **kwargs):
        if function is admit_workspace and args and args[0] == window:
            seen.append(len(double.traversals))
            raise DataflowError('BUDGET_EXCEEDED', 'original frame refused the traversal window')
        return function(*args, **{k: v for k, v in kwargs.items() if not k.startswith('_frame')
                                  and k != 'source_growth'})
    reader.bind_frame_call(frame)
    with pytest.raises(DataflowError, match='refused the traversal window'):
        reader.next_record()
    assert seen == [0]  # refused before range_segments was ever started
    reader.close()


def test_a_deeper_tree_than_the_claimed_window_fails_closed(monkeypatch):
    double = Contract14Double(unit=1).install(monkeypatch)  # window far below one page
    bounds = make_bounds(max_state_bytes=4096, max_row_bytes=8192, max_batch_bytes=16384)
    source, snapshot, services = _literal(bounds)
    split = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds,
                               required_domain='literal-domain')[0]
    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                register_opening=register_opening)
    with pytest.raises(DataflowError) as caught:
        reader.next_record()
    assert caught.value.code == 'BUDGET_EXCEEDED' and 'traversal' in str(caught.value)
    reader.close()


def test_small_resident_window_is_rejected_not_widened(monkeypatch):
    double = Contract14Double(unit=1 << 20).install(monkeypatch)  # bound beyond control/resident
    bounds = make_bounds(max_state_bytes=4096, max_row_bytes=8192, max_batch_bytes=16384)
    source, snapshot, services = _literal(bounds)
    split = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds,
                               required_domain='literal-domain')[0]
    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                register_opening=register_opening)
    with pytest.raises(DataflowError) as caught:
        reader.next_record()
    assert caught.value.code == 'BUDGET_EXCEEDED'
    reader.close()


def test_empty_literal_needs_no_traversal(monkeypatch):
    double = Contract14Double().install(monkeypatch)
    bounds = make_bounds(max_state_bytes=4096)
    store = FakeStore()
    source = ItemsSource(())
    assert literal_reference(source, bounds) is None  # tiny: legacy zero-artifact path
    assert double.traversals == []


def test_sources_no_longer_read_forest_roots():
    import pathlib
    import demiflow.execution.sources as package
    for path in pathlib.Path(package.__file__).parent.glob('*.py'):
        assert 'forest.roots' not in path.read_text(), path.name


def test_chunk_capture_meters_persisted_forest_through_metadata_facts(tmp_path, monkeypatch):
    double = Contract14Double().install(monkeypatch)
    import test_chunk_source_reader as chunk_tests
    chunk_tests.test_nonempty_memory_capture_saves_actual_frames_and_restores_without_old_peer(tmp_path)
    assert double.facts_calls > 0
