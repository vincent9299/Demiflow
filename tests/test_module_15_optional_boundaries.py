"""Optional SQL has its own bounds and cannot overwrite original documents."""
from contextlib import contextmanager
from types import SimpleNamespace
import sqlite3

import pytest

from demiflow.execution.journal import run_records, run_telemetry
from demiflow.execution.contracts.dataflow_errors import DataflowError


@pytest.fixture
def records():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE materials(material_key TEXT PRIMARY KEY, input_json, value_json, complete)')
    @contextmanager
    def connection(*, write):
        with db:
            yield db
    declaration = SimpleNamespace(declaration_id='original', max_record_bytes=1024, max_records=2, storage_bytes=2048)
    yield db, connection, declaration
    db.close()


def test_duplicate_optional_offer_never_fetches_existing_wide_value(records):
    db, connection, declaration = records
    db.execute('INSERT INTO materials VALUES ("original:key", "{}", ?, 1)', ('x' * 2000000,))
    def bounded(cursor, row):
        assert all(type(value) not in (bytes, str) or len(value) <= 1024 for value in row)
        return row
    db.row_factory = bounded
    assert not run_records.store_record(connection, declaration, 'key', '{}', '{}', failed=False)
    assert db.execute('SELECT length(value_json) FROM materials').fetchone() == (2000000,)


@pytest.mark.parametrize('raw', [None, sqlite3.Binary(b'{}')])
def test_corrupt_optional_field_is_not_an_ordinary_cache_miss(records, raw):
    db, connection, declaration = records
    db.execute('INSERT INTO materials VALUES ("original:key", ?, "{}", 1)', (raw,))
    with pytest.raises(DataflowError, match='original storage fields'):
        run_records.read_record(connection, declaration, 'key')


def test_optional_replay_and_capacity_leave_original_record_intact(records):
    db, connection, declaration = records
    assert run_records.store_record(connection, declaration, 'key', '{}', '{"v":1}', failed=False)
    assert run_records.store_record(connection, declaration, 'key', '{}', '{"v":1}', failed=False)
    assert not run_records.store_record(connection, declaration, 'key', '{}', '{"v":2}', failed=False)
    assert run_records.read_record(connection, declaration, 'key') == ('{}', '{"v":1}')
    assert run_records.store_record(connection, declaration, 'failed', '{}', '{}', failed=True)
    assert run_records.read_record(connection, declaration, 'failed') is None
    assert not run_records.store_record(connection, declaration, 'third', '{}', '{}', failed=False)


def test_optional_store_ceiling_uses_actual_sqlite_page_size(tmp_path):
    path = tmp_path / 'telemetry.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('PRAGMA page_size=65536')
        db.execute('CREATE TABLE original(value)')
    db = run_telemetry.connect(path, write=True)
    try:
        assert db.execute('PRAGMA page_size').fetchone()[0] * db.execute('PRAGMA max_page_count').fetchone()[0] <= run_telemetry.MAX_BYTES
    finally:
        db.close()


def test_latency_above_one_day_uses_finite_overflow_bucket():
    histogram = run_telemetry.LatencySummary()
    histogram.observe(1e308)
    value = histogram.summary()
    assert value['overflow_count'] == 1 and value['p95_upper_s'] is None
@pytest.mark.parametrize('line', [
    '[' * 2000 + '0' + ']' * 2000,
    '{"event":[],"logger":"demiflow"}',
    '{"event":"demiflow.dataset.action_progress","logger":"demiflow","rows":' + '1' * 5000 + '}',
])
def test_damaged_optional_log_does_not_raise_into_the_observer(line):
    from demiflow.execution.journal.observation import parse_pipeline_log_observation
    assert parse_pipeline_log_observation(line, elapsed_ms=0) is None


def test_log_overflow_count_is_unavailable_without_losing_original_event():
    import json
    from demiflow.execution.journal.observation import parse_pipeline_log_observation
    value = parse_pipeline_log_observation(json.dumps(dict(event='demiflow.dataset.action_progress',
        logger='demiflow', rows=10**400, batches=0)), elapsed_ms=1)
    assert value.rows is None and value.batches == 0
