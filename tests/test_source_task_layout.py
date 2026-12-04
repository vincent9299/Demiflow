"""Original task declarations bind exact partitions, bounded conversion and exit."""
from dataclasses import replace
from functools import partial
from types import SimpleNamespace as NS

import pyarrow as pa
import pytest

from demiflow.data.datasource import Datasource, ReadTask
from demiflow.data.sources import DatasourceSource, IterableSource
from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceCursor, CONTROL_INT_MAX
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources.snapshots import plan_source_splits, open_source_reader
from demiflow.execution.sources.source_readers import TaskReader, IteratorReader, SqlReader, _block_rows
from test_runtime_v3_c import bounds

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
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


def task_rows(rows, trace):
    with open(trace, 'a') as stream:
        stream.write('open\n')
    try:
        yield list(rows)
    finally:
        with open(trace, 'a') as stream:
            stream.write('close\n')


class SplitSource(Datasource):
    def __init__(self, trace, *, revision=1, limit=None, start=0, rows=None):
        self.trace, self.revision, self.limit, self.start = trace, revision, limit, start
        self.rows = rows

    def snapshot_identity(self):
        return {'revision': self.revision}

    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        return [ReadTask(partial(task_rows, self.rows if self.rows is not None else
                         ({'partition': index, 'row': 0}, {'partition': index, 'row': 1}), self.trace),
                         per_task_row_limit=self.limit, start_position=self.start)
                for index in range(parallelism)]


def setup(tmp_path, **kwargs):
    source = DatasourceSource(SplitSource(str(tmp_path / 'calls'), **kwargs))
    snapshot = SourceSnapshot('a' * 64, 'datasource',
        {'kind': 'task', 'declaration': source.datasource.snapshot_identity()}, True, 'seek', None)
    b = bounds(max_row_bytes=8192, max_batch_bytes=16384, max_control_bytes=65536,
               max_partitions=4, max_resident_bytes=2**20)
    splits = plan_source_splits(snapshot, source, target_partitions=2, bounds=b, required_domain='test-source-domain')
    services = NS(bounds=b, store=NS(store_id='test-store', allocation_scope_id=None),
                  programs={snapshot.source_id:NS(value=source)}, assignment=None, check_stop=lambda: None,
                  host_source_domains=('test-source-domain',), host_store_domains=('test-store',))
    return source, snapshot, splits, services


def test_original_parallel_task_and_start_position_resume(tmp_path):
    source, snapshot, splits, services = setup(tmp_path, start=10)
    split = splits[1]
    assert split.locator['planning_parallelism'] == 2 and split.locator['task_count'] == 2
    reader = open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    first = reader.next_record().record
    assert dict(first.inline) == {'partition': 1, 'row': 0}
    assert first.source_position['index'] == 10
    reader.close()
    cursor = SourceCursor(split.split_id, {'index': 11}, 1, False, None, ())
    resumed = open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
    assert dict(resumed.next_record().record.inline) == {'partition': 1, 'row': 1}
    assert resumed.next_record().status == 'eoi'
    resumed.close()
    assert (tmp_path/'calls').read_text().splitlines() == ['open', 'close', 'open', 'close']


@pytest.mark.parametrize('change', ['task_layout', 'snapshot', 'past_eof'])
def test_changed_task_binding_and_short_resume_reject_before_unrelated_task(tmp_path, change):
    source, snapshot, splits, services = setup(tmp_path)
    cursor = None
    if change == 'task_layout':
        source.datasource.rows = ({'changed': 7},)
    elif change == 'snapshot':
        source.datasource.revision = 2
    else:
        cursor = SourceCursor(splits[1].split_id, {'index': 3}, 3, False, None, ())
    with pytest.raises(DataflowError, match='SOURCE_CHANGED'):
        open_source_reader(snapshot, splits[1], cursor=cursor, services=services, register_opening=register_opening)
    if change == 'past_eof':
        assert (tmp_path/'calls').read_text().splitlines() == ['open', 'close']
    else:
        assert not (tmp_path/'calls').exists()


def test_task_limit_and_early_close_release_original_generator_once(tmp_path):
    _, snapshot, splits, services = setup(tmp_path, limit=1)
    reader = open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    assert reader.next_record().status == 'record'
    assert reader.next_record().status == 'eoi'
    reader.close(); reader.close()
    assert (tmp_path/'calls').read_text().splitlines() == ['open', 'close']
    assert reader._pending_record is None and not reader._replay_pending
    assert not reader._pending and reader._schemas._input == reader._schemas._output == (None,None)
    with pytest.raises(DataflowError, match='CANCELLED'):
        reader.open(splits[0], None)


@pytest.mark.parametrize('kind', ['task', 'iterator'])
def test_none_is_invalid_and_counter_ceiling_precedes_user_pull(tmp_path, kind):
    _, snapshot, splits, services = setup(tmp_path, rows=(None, {'later':1}))
    if kind == 'task':
        reader = open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    else:
        plan = IterableSource(lambda: iter((None, {'later':1})))
        snapshot = SourceSnapshot('a'*64, 'iterable', {}, False, 'attempt_only', None)
        services.programs[snapshot.source_id] = NS(value=plan)
        split = plan_source_splits(snapshot, plan, target_partitions=1, bounds=services.bounds, required_domain='test-source-domain')[0]
        reader = open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    try:
        with pytest.raises(DataflowError, match='null row'):
            reader.next_record()
        assert not reader._eoi and reader._next_sequence == 0
    finally:
        reader.close()
    called=[]
    class NeverRead:
        def __next__(self):
            called.append(True)
            raise AssertionError('user read after exhausted control counter')
    reader._index = CONTROL_INT_MAX
    reader._rows = reader._iterator = NeverRead()
    with pytest.raises(DataflowError, match='control integer bound'):
        reader._advance()
    assert not called


@pytest.mark.parametrize('block', [pa.table({'x': list(range(6))}), [{'x':i} for i in range(6)], {'x':list(range(6))}])
def test_block_limits_precede_conversion_and_preserve_rows(block):
    with pytest.raises(DataflowError, match='row bound'):
        list(_block_rows(block, max_rows=5, max_bytes=4096))
    assert list(_block_rows(block, max_rows=6, max_bytes=4096)) == [{'x':i} for i in range(6)]
    with pytest.raises(DataflowError, match='byte'):
        list(_block_rows(block, max_rows=6, max_bytes=48))


def test_arrow_slice_cannot_hide_its_large_parent_buffer():
    batch = pa.table({'body': [b'x' * 8192, b'y']}).slice(1,1)
    assert batch.nbytes < 100
    with pytest.raises(DataflowError, match='backing'):
        list(_block_rows(batch, max_rows=1, max_bytes=4096))


def test_independent_source_handles_close_after_first_failure(tmp_path):
    _, snapshot, _, services = setup(tmp_path)
    reader = SqlReader(snapshot, services=services)
    seen=[]
    class Handle:
        def __init__(self, name, fail=False): self.name, self.fail = name, fail
        def close(self):
            seen.append(self.name)
            fail, self.fail = self.fail, False  # fails once, succeeds on retry
            if fail: raise RuntimeError(self.name)
    spool, cursor = Handle('spool', True), Handle('cursor', True)
    reader._spooled, reader._cursor = spool, cursor
    reader._connection = Handle('connection')
    with pytest.raises(RuntimeError, match='spool') as failure:
        reader.close()
    assert seen == ['spool','cursor','connection']
    assert failure.value.__notes__ == ['Additional source close failed: RuntimeError']
    # M09-M05-SOURCE-OPEN-OWNERSHIP-2: failed handles stay reachable; the
    # retried close repeats only them, the closed connection is not reclosed.
    assert reader._spooled is spool and reader._cursor is cursor and reader._connection is None
    assert not reader.cleanup_complete
    reader.close()
    assert seen == ['spool','cursor','connection','spool','cursor']
    assert reader._spooled is reader._cursor is reader._connection is None and reader.cleanup_complete
