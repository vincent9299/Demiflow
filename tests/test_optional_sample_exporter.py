"""Real optional SQLite export is bounded and independent of business exit."""
import sqlite3
from threading import Event
import time

import pytest

from demiflow.execution.journal.diagnostic_buffer import SAMPLE
from demiflow.execution.journal.run_telemetry import Telemetry, _document, latest, series


def exporter(tmp_path):
    return Telemetry(tmp_path, 1, sample_buffer_bytes=65536, action_id='action-1',
                     occurrences=('node-a', 'node-b'), probabilities=(('callback_timing', 1.),))


def submit(store, raw, **kw):
    fields = dict(action_id='action-1', allocation_id='allocation', boot_id='boot',
                  work_id='work', assignment_epoch=1, samples=raw)
    return store.submit_samples(**dict(fields, **kw))


def wait_for(check, seconds=4):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(.01)
    assert check()


def test_real_export_uses_original_samples_without_resource_minute_rows(tmp_path, monkeypatch):
    written = Event()
    original_write = Telemetry.write
    def committed(store, sample):
        result = original_write(store, sample)
        written.set()
        return result
    monkeypatch.setattr(Telemetry, 'write', committed)
    store = exporter(tmp_path)
    try:
        assert submit(store, SAMPLE.pack(1, 1, 10, 1, 0, 1) + SAMPLE.pack(1, 1, 20, 1, 1, 1))
        # Observe the actual commit before reading; a competing SQLite read
        # may legitimately disable this optional zero-wait exporter.
        assert written.wait(4)
        assert latest(tmp_path)['availability'] == 'available'
        value = latest(tmp_path)['sample']
        assert value['kind'] == 'engine_sample' and value['occurrence_id'] == 'node-b'
        assert (value['count'], value['total_ns'], value['min_ns'], value['max_ns'], value['error_count']) == (2, 30, 10, 20, 1)
        assert value['coverage'] == 'partial' and value['probability'] == 1
        assert value['p50_ns'] == value['p95_ns'] == 250000000
        assert value['overflow_count'] == 0
        with sqlite3.connect(tmp_path / 'telemetry.sqlite') as db:
            assert db.execute('SELECT count(*) FROM minutes').fetchone()[0] == 0
        assert not (tmp_path / 'run.sqlite').exists()
        assert store._exporter._used <= store._exporter.capacity_bytes
    finally:
        store.close()
    wait_for(lambda: store.samples_released)
    assert store._exporter._used == 0


def test_bad_or_unauthenticated_optional_samples_are_rejected(tmp_path):
    store = exporter(tmp_path)
    try:
        raw = SAMPLE.pack(0, 1, 10, 1, 0, 1)
        assert not submit(store, raw, action_id='another')
        assert not submit(store, raw, assignment_epoch=2)
        assert not submit(store, raw + b'x')
        assert not submit(store, SAMPLE.pack(2, 1, 10, 1, 0, 1))
        assert not submit(store, SAMPLE.pack(0, 2, 10, 1, 0, 1))
        store._exporter._lock.acquire()
        try:
            assert not submit(store, raw)
        finally:
            store._exporter._lock.release()
    finally:
        store.close()
    wait_for(lambda: store.samples_released)


def test_close_does_not_wait_or_refund_live_export_buffers(tmp_path, monkeypatch):
    entered, release = Event(), Event()
    original = Telemetry.write
    def blocked(store, sample):
        entered.set()
        assert release.wait(5)
        return original(store, sample)
    monkeypatch.setattr(Telemetry, 'write', blocked)
    store = exporter(tmp_path)
    try:
        assert submit(store, SAMPLE.pack(0, 1, 10, 1, 0, 1))
        assert entered.wait(4)
        start = time.monotonic()
        store.close()
        assert time.monotonic() - start < .1
        assert not store.samples_released and store._exporter._used > 0
        assert not submit(store, SAMPLE.pack(0, 1, 10, 1, 0, 1))
    finally:
        release.set()
        store.close()
    wait_for(lambda: store.samples_released)
    assert store._exporter._used == 0


def test_actual_locked_database_disables_export_without_retry_or_business_wait(tmp_path):
    first = Telemetry(tmp_path, 1)
    first.close()
    lock = sqlite3.connect(tmp_path / 'telemetry.sqlite')
    lock.execute('BEGIN EXCLUSIVE')
    store = exporter(tmp_path)
    try:
        wait_for(lambda: store.samples_released)
        assert store._exporter.unavailable
        assert not submit(store, SAMPLE.pack(0, 1, 10, 1, 0, 1))
    finally:
        lock.rollback()
        lock.close()
        store.close()


def test_engine_sample_cannot_claim_full_coverage_or_minute_resolution(tmp_path):
    import json
    sample = dict(kind='engine_sample', sequence=1, attempt=1, epoch='0' * 32, time=1,
        action_id='a', occurrence_id='o', category='callback_timing', count=1, total_ns=1,
        min_ns=1, max_ns=1, error_count=0, probability=1, coverage='partial',
        p50_ns=250000000, p95_ns=250000000, overflow_count=0)
    assert _document(json.dumps(sample)) == sample
    with pytest.raises(ValueError):
        _document(json.dumps(sample), minute=True)
    with pytest.raises(ValueError):
        _document(json.dumps(dict(sample, coverage='complete')))


def test_background_cache_is_charged_and_does_not_inherit_resource_sampler_cache(tmp_path, monkeypatch):
    observed = []
    original = Telemetry.write

    def inspect(store, sample):
        observed.append(tuple(store.db.execute('PRAGMA ' + option).fetchone()[0]
                              for option in ('cache_size', 'mmap_size', 'temp_store')))
        return original(store, sample)

    monkeypatch.setattr(Telemetry, 'write', inspect)
    store = exporter(tmp_path)
    try:
        assert store._exporter.FIXED_BYTES >= store._exporter.SQLITE_BYTES + 16384
        assert submit(store, SAMPLE.pack(0, 1, 10, 1, 0, 1))
        wait_for(lambda: bool(observed))
        assert observed == [(-8, 0, 1)]
    finally:
        store.close()
    wait_for(lambda: store.samples_released)


def test_owner_can_be_registered_before_thread_start_and_close_never_waits_for_lock(tmp_path):
    store = Telemetry(tmp_path, 1, sample_buffer_bytes=65536, action_id='action-1',
        occurrences=('node-a',), probabilities=(('callback_timing', 1.),), start_samples=False)
    assert not store._exporter.thread.is_alive()
    assert not store.samples_released and not (tmp_path / 'telemetry.sqlite').exists()
    store._exporter._lock.acquire()
    try:
        began = time.monotonic()
        store.close()
        assert time.monotonic() - began < .1
        assert not store.samples_released
    finally:
        store._exporter._lock.release()
    assert store.samples_released and store._exporter._used == 0
    with pytest.raises(ValueError, match='after close'):
        store.start_samples()


def test_failed_thread_start_releases_only_the_never_started_owner(tmp_path, monkeypatch):
    store = Telemetry(tmp_path, 1, sample_buffer_bytes=65536, action_id='action-1',
        occurrences=('node-a',), probabilities=(('callback_timing', 1.),), start_samples=False)

    def unavailable():
        raise RuntimeError('thread startup unavailable')

    monkeypatch.setattr(store._exporter.thread, 'start', unavailable)
    with pytest.raises(RuntimeError, match='startup unavailable'):
        store.start_samples()
    assert store.samples_released and store._exporter._used == 0
    assert not (tmp_path / 'telemetry.sqlite').exists()
