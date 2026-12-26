"""Actual source-use closure survives overlap, retries and failed admission."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import Record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import SourceWindowGrant
from demiflow.execution.worker.source_chunks import SourceWindowUse
from test_runtime_v3_x import make_bounds


def owner(**limits):
    return SourceWindowUse(bounds=make_bounds(max_row_bytes=128, **limits), admit=lambda size: None)


def row(size=11):
    return Record('a' * 64, {}, None, 1, size, 0)


def test_absence_and_duplicate_grants_never_reopen_stopped_source():
    use = owner()
    use.install(None)
    assert not use.can_read() and use.available() == (0, 0)
    grant = SourceWindowGrant('1', 3, 256)
    use.install(grant)
    use.accept(row())
    use.install(grant)
    assert use.available() == (2, 245)
    stopped = use.freeze(cut_id='first')
    use.install(grant)
    use.install(None)
    assert not use.can_read()
    assert use.freeze(cut_id='first') is stopped
    use.acknowledge('first')
    with pytest.raises(DataflowError, match='retired prefix'):
        use.install(grant)
    assert not use.can_read()


def test_overlapping_cuts_retire_exact_grants_once_and_leave_new_use_unchanged():
    use = owner()
    use.install(SourceWindowGrant('9', 3, 512))
    use.accept(row(13))
    first = use.freeze(cut_id='first')
    use.install(SourceWindowGrant('10', 4, 512))
    use.accept(row(17))
    second = use.freeze(cut_id='second')
    assert [value.grant.grant_id for value in second] == ['9', '10']
    assert second[0] is first[0]
    with pytest.raises(DataflowError, match='metadata bound'):
        use.install(SourceWindowGrant('11', 4, 512))
    use.acknowledge('first')
    use.install(SourceWindowGrant('11', 4, 512))
    use.accept(row(19))
    before = use.available()
    use.acknowledge('first')
    use.acknowledge('first')
    use.acknowledge('second')
    assert use.available() == before == (3, 493)
    assert [(value.grant.grant_id, value.consumed_rows, value.consumed_bytes)
            for value in use.freeze()] == [('11', 1, 19)]


def test_conflicting_or_overlapping_live_grant_does_not_change_current_use():
    use = owner()
    grant = SourceWindowGrant('1', 3, 256)
    use.install(grant)
    use.accept(row())
    for invalid in (replace(grant, bytes=512), SourceWindowGrant('2', 3, 256)):
        with pytest.raises(DataflowError, match='FENCED'):
            use.install(invalid)
    assert use.available() == (2, 245)
    use.freeze(cut_id='first')
    with pytest.raises(DataflowError, match='current original grant'):
        use.accept(row())


def test_failed_metadata_admission_preserves_current_grant_and_capture_identity():
    use = owner()
    grant = SourceWindowGrant('1', 3, 256)
    use.install(grant)
    use.accept(row())
    def reject(size):
        raise DataflowError('CAPACITY_PENDING', 'actual frame remains occupied')
    use._admit = reject
    with pytest.raises(DataflowError, match='actual frame'):
        use.freeze(cut_id='first')
    assert use.can_read() and not use._cuts
    use._admit = lambda size: None
    use.freeze(cut_id='first')
    use._admit = reject
    with pytest.raises(DataflowError, match='actual frame'):
        use.install(SourceWindowGrant('2', 3, 256))
    assert use._last == 1 and not use.can_read()
    assert tuple(use._uses) == ('1',)


def test_original_metadata_bound_applies_before_another_grant_is_adopted():
    use = owner(max_pending_events=1)
    use.install(SourceWindowGrant('1', 1, 128))
    use.freeze(cut_id='first')
    with pytest.raises(DataflowError, match='metadata bound'):
        use.install(SourceWindowGrant('2', 1, 128))
    assert use._last == 1 and not use.can_read()
    use.acknowledge('first')
    use.install(SourceWindowGrant('2', 1, 128))
    assert use.can_read()


def test_actual_chunk_accept_hook_charges_only_new_records_and_keeps_ready_replay_free():
    from test_chunk_source_reader import memory_source
    with memory_source(3, rows=2) as (reader, peer):
        use = SourceWindowUse(bounds=reader.services.bounds, admit=lambda size: None)
        status, _, _ = reader.next_chunk(max_records=2, deadline_ms=100,
            before_source_read=use.can_read, after_source_accept=use.accept)
        assert status == 'pending' and reader.reader._next_sequence == 0
        use.install(SourceWindowGrant('1', 2, 256))
        records = []
        def accepted(record):
            records.append(record)
            use.accept(record)
        status, chunk, _ = reader.next_chunk(max_records=2, deadline_ms=100,
            before_source_read=use.can_read, after_source_accept=accepted)
        assert status == 'chunk' and len(records) == 2
        frozen = use.freeze(cut_id='first')
        assert (frozen[0].consumed_rows, frozen[0].consumed_bytes) == (
            2, sum(record.encoded_bytes for record in records))
        reference = reader.ready_reference(chunk)
        status, repeated, _ = reader.next_chunk(max_records=2, deadline_ms=100,
            before_source_read=use.can_read, after_source_accept=accepted)
        assert status == 'pending' and repeated is None and len(records) == 2
        assert reader.ready_reference(chunk) == reference
        assert reader.reader._next_sequence == 2


def test_actual_record_above_smaller_hard_window_remains_reader_owned_before_ack():
    from test_chunk_source_reader import memory_source
    with memory_source(1, rows=2) as (reader, peer):
        use = SourceWindowUse(bounds=reader.services.bounds, admit=lambda size: None)
        use.install(SourceWindowGrant('1', 1, 1))
        with pytest.raises(DataflowError, match='Actual source record'):
            reader.next_chunk(max_records=2, deadline_ms=100,
                before_source_read=use.can_read, after_source_accept=use.accept)
        assert reader._rows and reader.reader._pending_record is not None
        assert use.available() == (1, 1)
        assert not reader._ready


@pytest.mark.parametrize('matches', [[], [1, 4], [1, 2, 3, 4]])
def test_actual_pinned_probe_charges_all_source_rows_once(tmp_path, matches, source_openings):
    """The real fast caller includes negatives and never charges hydration twice."""
    import pyarrow as pa
    lance = pytest.importorskip('lance')
    from demiflow.data.sources import LanceSource
    from demiflow.lance.model import LanceScanSpec
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from test_module_05_native_followthrough import fixture, collect, source

    path = tmp_path / 'original.lance'
    lance.write_dataset(pa.table({'k': [1, 2, 3, 4], 'payload': [9, 99999, None, -1]}), str(path))
    snapshot, split, services = fixture(LanceSource(LanceScanSpec(uri=str(path), batch_size=4)))
    ordinary = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=source_openings.append)
    try:
        records = collect(ordinary)
    finally:
        source_openings[0].close()
    expected_bytes = sum(record.encoded_bytes for record in records)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=source_openings.append)
    scan = reader.pinned_keys('k', positions=True)
    from test_module_09_native_source_handoff import runner_for
    import time
    runner = runner_for(reader, services, split)
    runner._source_window = SourceWindowUse(bounds=services.bounds, admit=lambda size: None)
    runner._source_window.install(SourceWindowGrant('1', 4, expected_bytes))
    runner._join_probe = (split.split_id, 'build-edge', 'join', scan)
    runner._join_probe_values = pa.array(matches, type=pa.int64())
    runner._source_quantum, runner._source_rows_since_cut = 4, 0
    runner._publication_overlap, runner._async_capture = True, False
    runner._track_input_progress = False
    runner._metrics = {snapshot.source_id: {'rows_output': 0}}
    runner._dirty_metrics = set()
    runner._note_input = lambda occurrence, count: None
    outputs = []
    def accept(occurrence, record):
        outputs.append(record)
        runner._metrics[occurrence]['rows_output'] += 1
        yield 1
    runner._output_steps = accept
    try:
        assert runner._advance_join_probe(snapshot.source_id, split.split_id,
            max_records=4, deadline=time.monotonic()+2)
        while runner._active_input_handoff is not None:
            runner._advance_input_handoff(max_records=4, deadline=time.monotonic()+2)
        assert [dict(record.inline) for record in outputs] == [
            dict(record.inline) for record in records if record.inline['k'] in matches]
        usage, = runner._source_window.freeze()
        assert (usage.consumed_rows, usage.consumed_bytes) == (4, expected_bytes)
        assert reader.read_sequence == 4
        assert runner._metrics[snapshot.source_id]['rows_output'] == 4
    finally:
        if runner._active_input_handoff is not None:
            runner._active_input_handoff.close()
        scan.close()
        source_openings[-1].close()


@pytest.fixture
def source_openings():
    owners = []
    yield owners
    for owner in reversed(owners):
        owner.close()


def test_proved_next_row_still_charges_actual_bytes_and_never_overdraws():
    bounds = make_bounds(max_row_bytes=128)
    grant = SourceWindowGrant('1', 4, 32)
    unknown = SourceWindowUse(bounds=bounds, admit=lambda size: None)
    known = SourceWindowUse(bounds=bounds, row_payload_bytes=12, admit=lambda size: None)
    for use in (known, unknown):
        use.install(grant)
        use.accept(row(11))
    assert not unknown.can_read() and known.can_read()
    known.accept(row(12))
    assert known.available() == (2, 9) and not known.can_read()
    with pytest.raises(DataflowError, match='exceeds'):
        known.accept(row(10))
    assert known.available() == (2, 9)
