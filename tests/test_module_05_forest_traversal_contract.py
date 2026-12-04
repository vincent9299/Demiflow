"""M05-K13-6 R2/R3 and M05 N1 (decisions #source-bounds, #bounded-workspace).

05 meters literal/chunk forests through 14 SegmentForest.metadata_facts and
reads literals through 14 range_segments, whose per-page parse/stack growth is
admitted in this reader's original frame (frame_call/on_retained). No future
worst-case page/depth total is pre-admitted, and max_state_bytes is not a
traversal heap limit. All tests use the real committed 14 provider.
"""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.data.sources import ItemsSource
from demiflow.execution.contracts.dataflow import LoadedProgram, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace
from demiflow.execution.contracts.recovery_contract import identity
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


class ChunkedStore(FakeStore):
    """FakeStore with the 16 ArtifactStore.read chunk_bytes keyword."""
    def read(self, ref, *, max_bytes, chunk_bytes=None, **_):
        data = b''.join(super().read(ref, max_bytes=max_bytes))
        step = chunk_bytes or max(1, len(data))
        for index in range(0, len(data), step):
            yield data[index:index + step]
        if not data:
            yield b''


def example(count):
    return tuple({'i': i, 'payload': bytes([i % 251]) * 280,
                  'typed': (b'\x00\xff', [i, -0.0, 0.0], None)} for i in range(count))


# The original small windows of the N1 positive cases.
SMALL = dict(max_resident_bytes=256 * 1024, max_control_bytes=4096, max_state_bytes=4096,
             max_row_bytes=8192, max_batch_bytes=16384)


def _literal(count, **limits):
    bounds = make_bounds(**{**SMALL, **limits})
    store = ChunkedStore()
    source = ItemsSource(example(count))
    reference = literal_reference(source, bounds)
    assert reference is not None
    snapshot = snapshot_source(source, action=NS(action_id='literal-n1'), store=store, bounds=bounds,
                               policy=replace(source_policy(), store_id=store.store_id))
    services = NS(store=store, bounds=bounds, assignment=NS(stages=()), check_stop=lambda: None,
                  programs={snapshot.source_id: LoadedProgram('source', reference, identity(['program']))},
                  host_source_domains=('literal-domain',), host_store_domains=(store.store_id,))
    return source, snapshot, services, bounds


def _read_all(reader):
    rows = []
    while True:
        poll = reader.next_record()
        if poll.status == 'eoi':
            return rows
        rows.append(thaw_record_value(poll.record.inline))


@pytest.mark.parametrize('count', [270, 40])
def test_n1_small_window_literal_read_succeeds(count):
    source, snapshot, services, bounds = _literal(count)
    split = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds,
                               required_domain='literal-domain')[0]
    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                register_opening=register_opening)
    try:
        assert _read_all(reader) == list(source.items)
    finally:
        reader.close()


@pytest.mark.parametrize('count', [270, 40])
def test_n1_small_window_split_seek_and_resume_succeed(count):
    source, snapshot, services, bounds = _literal(count)
    actual = []
    for split in plan_source_splits(snapshot, source, target_partitions=3, bounds=bounds,
                                    required_domain='literal-domain'):
        reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                    register_opening=register_opening)
        actual.append(thaw_record_value(reader.next_record().record.inline))
        reader.acknowledge_output()
        cursor = reader.snapshot()
        reader.close()
        resumed = open_source_reader(snapshot, split, cursor=cursor, services=services,
                                     register_opening=register_opening)
        actual.extend(_read_all(resumed))
        resumed.close()
    assert actual == list(source.items)


def test_traversal_beyond_the_remaining_frame_balance_is_rejected_and_released():
    source, snapshot, services, bounds = _literal(270)
    split = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds,
                               required_domain='literal-domain')[0]
    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                register_opening=register_opening)
    balance = 2048  # the original frame has almost nothing left for this owner
    def frame(function, *args, **kwargs):
        kwargs.pop('_frame_source_reader_growth', None)
        if function is admit_workspace and args and args[0] > balance:
            raise DataflowError('BUDGET_EXCEEDED', 'record frame codec workspace exceeds original resident budget')
        return function(*args, **kwargs)
    reader.bind_frame_call(frame)
    with pytest.raises(DataflowError) as caught:
        reader.next_record()
    assert caught.value.code == 'BUDGET_EXCEEDED'
    assert reader.read_sequence == 0 and reader.pending_record is None
    assert reader.retained_bytes == 0  # live index released after the refused page
    reader.close()


def test_state_bytes_are_not_a_traversal_heap_limit():
    # Even the smallest legal state window traverses inside the resident grant.
    source, snapshot, services, bounds = _literal(40, max_state_bytes=1)
    split = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds,
                               required_domain='literal-domain')[0]
    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                register_opening=register_opening)
    try:
        assert len(_read_all(reader)) == 40
    finally:
        reader.close()


def test_forests_are_metered_through_metadata_facts(monkeypatch, tmp_path):
    calls = []
    real = segments.SegmentForest.metadata_facts
    def spy(forest, *, bounds):
        calls.append(bounds)
        return real(forest, bounds=bounds)
    monkeypatch.setattr(segments.SegmentForest, 'metadata_facts', spy)
    _literal(270)  # literal staging sizes its manifest forest
    staged = len(calls)
    import test_chunk_source_reader as chunk_tests
    chunk_tests.test_nonempty_memory_capture_saves_actual_frames_and_restores_without_old_peer(tmp_path)
    assert staged > 0 and len(calls) > staged  # chunk capture persistence too


def test_sources_no_longer_read_forest_roots_or_preadmit_worst_case_windows():
    import pathlib
    import demiflow.execution.sources as package
    for path in pathlib.Path(package.__file__).parent.glob('*.py'):
        text = path.read_text()
        assert 'forest.roots' not in text, path.name
        assert 'segment_traversal_workspace_bound' not in text, path.name
