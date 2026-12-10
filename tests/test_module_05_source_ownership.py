"""M09-M05-SOURCE-OPEN-OWNERSHIP-1/-2: source opening owner and retryable close."""
from types import SimpleNamespace as NS

import pytest

from demiflow.data.sources import RangeSource, IterableSource
from demiflow.execution.contracts.dataflow import ChunkPolicy
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources import snapshots as source
from demiflow.execution.sources import source_readers as sr
from demiflow.execution.sources import chunk_reader as cr
from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds
from test_runtime_v3_s import FakeStore, make_snapshot, make_services, first_split, drain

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


class OneShot:
    """A handle whose close fails once with ``error`` and then succeeds."""
    def __init__(self, log, name, error=None, failures=1):
        self.log, self.name = log, name
        self.errors = [error] * failures if error is not None else []

    def close(self):
        self.log.append(self.name)
        if self.errors:
            raise self.errors.pop()


def _range(count=3):
    plan = RangeSource(count)
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    return plan, snapshot, first_split(snapshot, plan), make_services(store, plan, snapshot.source_id)


# -- -2: stop reading vs cleanup complete -----------------------------------------

def test_close_helper_keeps_failed_handle_retries_only_it_and_closes_alias_once():
    log = []
    shared = OneShot(log, 'shared')
    failing = OneShot(log, 'failing', OSError('once'))
    holder = NS(a=shared, b=failing, c=shared, d=None)
    with pytest.raises(OSError):
        sr._close_source_handles(holder, ('a', 'b', 'c', 'd'))
    assert log == ['shared', 'failing']
    assert holder.a is None and holder.c is None and holder.b is failing
    sr._close_source_handles(holder, ('a', 'b', 'c', 'd'))
    assert log == ['shared', 'failing', 'failing'] and holder.b is None


def test_close_helper_failing_alias_stays_on_every_name():
    log = []
    failing = OneShot(log, 'x', ValueError('once'))
    holder = NS(a=failing, b=failing)
    with pytest.raises(ValueError):
        sr._close_source_handles(holder, ('a', 'b'))
    assert log == ['x'] and holder.a is failing and holder.b is failing
    sr._close_source_handles(holder, ('a', 'b'))
    assert log == ['x', 'x'] and holder.a is None and holder.b is None


def test_base_reader_close_stops_reads_and_retries_failed_teardown():
    plan, snapshot, split, services = _range()
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services,
                                       register_opening=register_opening)
    log = []
    handle = OneShot(log, 'rows', OSError('teardown'))
    reader._rows = handle
    with pytest.raises(OSError):
        reader.close()
    # Reading has stopped although cleanup is not finished.
    assert reader._stopped and not reader.cleanup_complete and reader._rows is handle
    with pytest.raises(DataflowError) as stopped:
        reader.next_record()
    assert stopped.value.code == 'CANCELLED'
    reader.close()
    assert log == ['rows', 'rows'] and reader.cleanup_complete and reader._rows is None
    reader.close()
    assert log == ['rows', 'rows']


def test_iterator_reader_failed_generator_close_stays_reachable_and_retries():
    log = []
    plan = IterableSource(lambda: iter([1, 2]))
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    services = make_services(store, plan, snapshot.source_id)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services,
                                       register_opening=register_opening)
    iterator = OneShot(log, 'iterator', RuntimeError('generator close'))
    reader._iterator = iterator
    with pytest.raises(RuntimeError):
        reader.close()
    assert reader._iterator is iterator and not reader._generator_closed and not reader.cleanup_complete
    reader.close()
    assert log == ['iterator', 'iterator'] and reader._iterator is None and reader._generator_closed
    assert reader.cleanup_complete


def test_sql_capture_handles_stay_on_reader_after_failed_cleanup():
    log = []
    reader = sr.SqlReader.__new__(sr.SqlReader)
    cursor = OneShot(log, 'cursor', OSError('cursor close'))
    connection = OneShot(log, 'connection')
    cursor.description = (('id',),)
    cursor.execute = lambda sql, params: None
    cursor.fetchone = lambda: None
    connection.cursor = lambda: cursor
    reader._connect = lambda: connection
    reader._plan = NS(sql='select 1', options={})
    reader._services = NS(check_stop=lambda: None)
    reader._spooled = reader._cursor = reader._connection = None
    with pytest.raises(OSError):
        list(reader._capture())
    assert log == ['cursor', 'connection']
    assert reader._capture_cursor is cursor and reader._capture_connection is None
    reader._teardown()
    assert log == ['cursor', 'connection', 'cursor'] and reader._capture_cursor is None


def test_pinned_key_scan_keeps_holding_until_its_scan_closed():
    scan = sr.PinnedKeyScan.__new__(sr.PinnedKeyScan)
    log = []
    scan._scan = OneShot(log, 'scan', OSError('scan close'))
    scan._pending, scan._admitted = object(), 5
    scan._previous_native_hold = 0
    released = []
    scan._current_hold = 'source-probe-1'
    scan._probe_components = {'source-probe-1': 11}  # the live probe parent component
    def remove(hold, uninstall=None):
        released.append(hold)
        if uninstall is not None:
            uninstall()
    scan.reader = NS(_native_source_hold=11, _native_pending=None, _hydration_bytes=0, _pinned_scan=scan,
                     _native_remove=remove)
    with pytest.raises(OSError):
        scan.close()
    assert scan._pending is not None and scan._admitted == 5 and scan.reader._native_source_hold == 11
    scan.close()
    assert scan._pending is None and scan.reader._native_source_hold == 0 and scan.reader._pinned_scan is None
    assert released == ['source-probe-1']  # the probe parent hold ends only after the scan closed


# -- -1: opening owner ------------------------------------------------------------

def test_register_opening_is_required_keyword_and_callable():
    plan, snapshot, split, services = _range()
    with pytest.raises(TypeError):
        source.open_source_reader(snapshot, split, cursor=None, services=services)
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=None)
    assert caught.value.code == 'INVALID_CONTRACT'


def test_registration_happens_once_before_any_side_effect(monkeypatch):
    plan, snapshot, split, services = _range()
    touched = []
    monkeypatch.setattr(source, 'verify_source_snapshot', lambda *a, **k: touched.append('verify'))
    monkeypatch.setattr(source, 'source_registry', lambda: touched.append('registry'), raising=False)
    def refuse(opening):
        assert opening.reader is None and opening.chunk_reader is None
        raise RuntimeError('registration refused')
    with pytest.raises(RuntimeError, match='registration refused'):
        source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=refuse)
    assert touched == []


def test_successful_open_installs_reader_on_the_registered_owner():
    plan, snapshot, split, services = _range(3)
    seen = []
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services,
                                       register_opening=seen.append)
    assert len(seen) == 1 and seen[0].reader is reader and seen[0].chunk_reader is None
    assert [row.inline['id'] for row in drain(reader)] == [0, 1, 2]
    seen[0].close()
    assert reader.cleanup_complete and seen[0].cleanup_complete


def test_open_failure_keeps_no_installed_reader_and_retries_failed_cleanup(monkeypatch):
    plan, snapshot, split, services = _range()
    seen, log = [], []
    original = sr.RangeReader._setup
    def failing_setup(self, split):
        original(self, split)
        # Fails in the reader's own setup cleanup and in the owner's first
        # close inside open_source_reader; the caller's retry then succeeds.
        self._rows = OneShot(log, 'rows', OSError('cleanup'), failures=2)
        raise DataflowError('SOURCE_CHANGED', 'setup failed')
    monkeypatch.setattr(sr.RangeReader, '_setup', failing_setup)
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=seen.append)
    assert caught.value.code == 'SOURCE_CHANGED'
    opening = seen[0]
    assert any('Source open cleanup failed' in note for note in caught.value.__notes__)
    assert opening.reader is None and not opening.cleanup_complete and opening._reader._rows is not None
    assert log == ['rows', 'rows']
    opening.close()  # the caller retries the same owner, nothing is reopened
    assert log == ['rows', 'rows', 'rows']
    assert opening.cleanup_complete and opening._reader.cleanup_complete


def _memory_chunk(count, monkeypatch=None, *, mode='memory_incremental'):
    from test_runtime_v3_x import make_bounds
    from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit
    from demiflow.execution.contracts.recovery_contract import identity
    bounds = make_bounds(max_row_bytes=128)
    sid = 'a' * 64
    snapshot = SourceSnapshot(sid, 'range', {'count': count}, True, 'seek', None)
    locator = dict(start=0, end=count)
    split = SourceSplit(identity([sid, locator]), sid, locator, {'next': 0}, None, 'local')
    cb, rb = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    policy = ChunkPolicy('demiflow.chunk-policy.v1', 'b' * 64, (sid,), (split.split_id,),
        2, bounds.max_resident_bytes, 2, mode, bounds.max_resident_bytes,
        0 if mode == 'memory_incremental' else bounds.max_resident_bytes,
        bounds.max_control_bytes, cb, rb)
    services = NS(store=NS(store_id='local-store'), bounds=bounds, assignment=None, work=None,
        assignment_epoch=1, check_stop=lambda: None, clock_ms=lambda: 0,
        programs={sid: NS(value=RangeSource(count))}, host_source_domains=('local',),
        host_store_domains=('local-store',))
    return snapshot, split, policy, services


def test_memory_chunk_open_installs_reader_and_wrapper():
    snapshot, split, policy, services = _memory_chunk(3)
    seen = []
    wrapper = source.open_source_reader(snapshot, split, cursor=None, services=services,
        chunk_policy=policy, put_peer=lambda *a, **k: None, register_opening=seen.append)
    opening = seen[0]
    assert opening.chunk_reader is wrapper and opening.reader is wrapper.reader
    opening.close()
    assert wrapper.cleanup_complete and wrapper.reader.cleanup_complete


def test_partial_wrapper_failure_is_closed_through_the_owner(monkeypatch):
    snapshot, split, policy, services = _memory_chunk(3)
    seen = []
    import sys
    original = cr.source_chunk_metadata_bounds
    def fail_inside_wrapper(*args, **kwargs):
        # Only the wrapper constructor's own proof fails, after it adopted itself.
        if sys._getframe(1).f_code is cr.SourceChunkReader.__init__.__code__:
            raise DataflowError('RESOURCE_INFEASIBLE', 'wrapper construction failed')
        return original(*args, **kwargs)
    monkeypatch.setattr(cr, 'source_chunk_metadata_bounds', fail_inside_wrapper)
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services,
            chunk_policy=policy, put_peer=lambda *a, **k: None, register_opening=seen.append)
    assert caught.value.code == 'RESOURCE_INFEASIBLE'
    opening = seen[0]
    assert opening.chunk_reader is None and opening._chunk is not None
    assert opening.cleanup_complete and opening._reader.cleanup_complete


def test_first_chunk_bind_failure_closes_view_and_retries(monkeypatch):
    snapshot, split, policy, services = _memory_chunk(3, mode='durable_incremental')
    from dataclasses import replace
    log, seen = [], []
    view_store = OneShot(log, 'view', OSError('view close'))
    monkeypatch.setattr(cr, 'validate_chunk_source_open', lambda *a, **k: None)
    monkeypatch.setattr(cr, 'source_chunk_view', lambda *a, **k: NS(store=view_store))
    def bind(self, view):
        raise DataflowError('FENCED', 'bind failed')
    monkeypatch.setattr(sr.RangeReader, 'bind_chunk_services', bind)
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services,
            chunk_policy=policy, register_opening=seen.append)
    assert caught.value.code == 'FENCED'
    assert any('Source open cleanup failed' in note for note in caught.value.__notes__)
    opening = seen[0]
    assert log == ['view'] and not opening.cleanup_complete
    opening.close()
    assert log == ['view', 'view'] and opening.cleanup_complete
    opening.close()
    assert log == ['view', 'view']
