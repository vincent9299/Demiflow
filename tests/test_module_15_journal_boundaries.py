"""Original journal boundary failures stay bounded and preserve reliable facts."""
import errno
import json
import os
import sqlite3
from dataclasses import replace

import pytest

from demiflow.execution.journal import run_reader
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.run_reader import RunReadError, RunReader, read_run


@pytest.mark.parametrize('invoke', [
    lambda r: r.tables(-1), lambda r: r.tables(True),
    lambda r: r.observation_summaries(1, -1),
    lambda r: list(r.observation_rows(1, limit=-1)),
    lambda r: list(r.observation_rows(True, limit=1)),
    lambda r: list(r.observation_rows(1, limit=1, after=('a', 'b'))),
    lambda r: list(r.observation_rows(1, limit=1, after=('a', 'b', True))),
    lambda r: list(r.observation_rows(1, limit=1, node_id='x' * 65)),
    lambda r: list(r.control_events(None)),
    lambda r: list(r.control_events(1, after=True)),
    lambda r: list(r.control_events(1, limit=-1)),
])
def test_invalid_read_page_never_reaches_sql(invoke):
    with sqlite3.connect(':memory:') as db:
        queries = []
        db.set_trace_callback(queries.append)
        with pytest.raises(RunReadError) as rejected:
            invoke(RunReader(db))
        assert rejected.value.code == 'invalid_request'
        assert queries == []


def test_control_event_byte_limit_and_original_text(tmp_path):
    text = json.dumps({'message': '界' * 40960}, ensure_ascii=False)
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.execute('CREATE TABLE control_events(attempt,sequence,document)')
        db.executemany('INSERT INTO control_events VALUES (1,?,?)', [(1, '{"ok":true}'), (2, text)])
    with read_run(tmp_path) as reader:
        assert list(reader.control_events(1, limit=1)) == [(1, '{"ok":true}')]
        with pytest.raises(RunReadError, match='byte budget'):
            list(reader.control_events(1, after=1))


@pytest.mark.parametrize('extra', [0, 1])
def test_manifest_identity_path_is_bounded_in_utf8(tmp_path, extra):
    root = '界' * 1365 + 'x' * (1 + extra)
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.execute('CREATE TABLE manifest(document)')
        db.execute('INSERT INTO manifest VALUES (?)', (json.dumps(dict(root=root, run_id='run', digest='d'*65, format='v1'), ensure_ascii=False),))
    with read_run(tmp_path) as reader:
        if extra:
            with pytest.raises(RunReadError, match='run identity'):
                reader.manifest_identity()
        else:
            assert reader.manifest_identity() == dict(root=root, run_id='run', digest=None, format='v1')


def test_duplicate_output_fact_cannot_replace_latest_with_older(tmp_path):
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.execute('CREATE TABLE action_events(attempt,sequence,action_id,kind,document)')
        db.executemany("INSERT INTO action_events VALUES (1,?,'a','receipt',?)",
                       [(1, '{"ref":"old"}'), (2, '{"ref":"new"}')])
    with read_run(tmp_path) as reader:
        with pytest.raises(RunReadError, match='Ambiguous'):
            reader.output_facts(1, 'a')


def test_storage_close_drains_all_owned_fds_and_does_not_retry(tmp_path, monkeypatch):
    (tmp_path / 'run.sqlite').touch()
    borrowed = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        observation = run_reader._StorageObservation(None, borrowed, None)
        owned = {observation._main_fd, observation._watch_fd, *observation._fds}
        original_close, closed = os.close, []
        def close(fd):
            closed.append(fd)
            original_close(fd)
            if len(closed) == 1:
                raise OSError(errno.EIO, 'injected close failure')
        monkeypatch.setattr(os, 'close', close)
        with pytest.raises(OSError, match='injected'):
            observation.close()
        assert set(closed) == owned
        observation.close()
        assert len(closed) == len(owned)
        os.fstat(borrowed)
        for fd in owned:
            with pytest.raises(OSError) as error:
                os.fstat(fd)
            assert error.value.errno == errno.EBADF
    finally:
        original_close(borrowed)


def test_storage_cleanup_preserves_original_reader_error(tmp_path, monkeypatch):
    (tmp_path / 'run.sqlite').touch()
    original_close = run_reader._StorageObservation.close
    def close(self):
        original_close(self)
        raise OSError('cleanup failed')
    monkeypatch.setattr(run_reader._StorageObservation, 'close', close)
    with pytest.raises(ValueError, match='primary') as error:
        with run_reader.observe_storage(tmp_path):
            raise ValueError('primary')
    assert any('cleanup failed' in note for note in error.value.__notes__)


def test_execution_status_rejects_multibyte_oversize(tmp_path):
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.execute('CREATE TABLE execution_state(document)')
        db.execute('INSERT INTO execution_state VALUES (?)', (json.dumps({'status': '界'*22000}, ensure_ascii=False),))
    with pytest.raises(ValueError, match='execution state'):
        RunJournal(tmp_path).execution_status()


def test_inspect_is_readonly_and_keeps_historical_fields(tmp_path):
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.executescript("""CREATE TABLE manifest(document);
            CREATE TABLE completion(document);
            CREATE TABLE stages(name,fingerprint,dataset_ref);
            CREATE TABLE resets(id,actor,reason,time,old_manifest);
            INSERT INTO manifest VALUES ('{"old":true}');
            INSERT INTO stages VALUES ('stage','fingerprint','{"ref":"old"}');
            INSERT INTO resets VALUES (1,'actor','reason',1.5,'{"before":true}');""")
    before = (tmp_path / 'run.sqlite').read_bytes()
    view = RunJournal(tmp_path).inspect()
    assert view['stages']['stage']['dataset_ref'] == {'ref': 'old'}
    assert view['resets'][0]['old_manifest'] == '{"before":true}'
    assert (tmp_path / 'run.sqlite').read_bytes() == before
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.executemany("INSERT INTO stages VALUES (?,'f','{}')", [(str(i),) for i in range(10000)])
    with pytest.raises(ValueError, match='inspection exceeds budget'):
        RunJournal(tmp_path).inspect()


def test_recovery_restriction_requires_original_work_occurrence(tmp_path):
    from types import SimpleNamespace
    from test_module_13_native_fixture import _bound_worker
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with _bound_worker(tmp_path, configure=lambda service: setattr(service, '_recovery_policy', SimpleNamespace(required_recovery='attempt_only'))) as (_, service, _, _, view, _):
        key = service._action.action_id + '-state-recovery-restriction'
        with pytest.raises(DataflowError) as error:
            view.restrict_recovery('someone-else')
        assert error.value.code == 'FENCED'
        assert service._journal.source_binding(key) is None
        view.restrict_recovery('occurrence')
        assert service._journal.source_binding(key)['recovery'] == 'attempt_only'


def test_bound_window_cannot_change_after_worker_admission(tmp_path):
    from test_module_13_native_fixture import _bound_worker
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with _bound_worker(tmp_path, configure=lambda service: service.bind_bounds(replace(service._bounds, max_pending_events=2))) as (_, service, _, _, _, _):
        assert service._queue.maxsize == 2
        service.bind_bounds(service._bounds)
        with pytest.raises(DataflowError, match='precede'):
            service.bind_bounds(replace(service._bounds, max_pending_events=3))
        with service._journal._connection() as db:
            assert service._check_grant(db=db) is None
        original = service._action.context.attempt
        service._action.context.attempt = original + 1
        try:
            with pytest.raises(DataflowError) as error:
                service._check_grant()
            assert error.value.code == 'FENCED'
        finally:
            service._action.context.attempt = original


def test_fixed_batch_membership_unions_every_physical_stage():
    from types import SimpleNamespace as Value
    from demiflow.execution.journal.dataflow_authority import bind_batch_contracts
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    service = Value()
    node = Value(occurrence_id='node', kernel=Value(kind='embedding', configuration={'max_batch': 512}))
    graph = Value(nodes=(node,))
    physical = Value(stages=(Value(occurrences=('node',), partitions=('a', 'b')),
                             Value(occurrences=('node',), partitions=('b', 'c'))))
    bind_batch_contracts(service, graph, physical)
    assert service._batch_nodes == {'node': {'max_batch': 512, 'partitions': ('a', 'b', 'c')}}
    for configuration in ({}, {'max_batch': True}, {'max_batch': '512'},
                          {'max_batch': 0}, {'max_batch': 512, 'batch_size': 128}):
        node.kernel.configuration = configuration
        with pytest.raises(DataflowError, match='sealed positive'):
            bind_batch_contracts(service, graph, physical)
        assert service._batch_nodes['node']['max_batch'] == 512


@pytest.mark.parametrize('storage', ['file', 'sqlite'])
def test_failure_without_timing_preserves_uncertain_request(tmp_path, storage):
    from demiflow.operator_llm.journal import PromptJournal, UncertainPromptCall
    from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal
    from demiflow.execution.journal.request_history import HistoryPosition
    from demiflow.execution.journal.request_history_read import read_attempt_component
    request = {'input': 'request'}
    journal = PromptJournal(tmp_path / 'calls') if storage == 'file' else SQLitePromptJournal(tmp_path / 'calls.sqlite')
    try:
        assert journal.reserve(request)
        result = journal.failed(request, RuntimeError('original error'))
        if storage == 'file':
            record = json.loads(journal.paths(request)['transport_error'].read_text())
        else:
            with sqlite3.connect(tmp_path / 'calls.sqlite') as db:
                ref = result['request_ref']
                record = json.loads(read_attempt_component(db, HistoryPosition(ref['journal_path'], ref['request_id'], ref.get('attempt', 1)), 'error', max_bytes=8192))
        assert record == {'type': 'RuntimeError', 'detail': 'original error'}
        with pytest.raises(UncertainPromptCall):
            journal.lookup(request)
    finally:
        if storage == 'sqlite':
            journal.close()


@pytest.mark.parametrize('schema', ['unknown', 'demiflow.write.v1'])
def test_scope_reader_rejects_unknown_schema_and_multibyte_oversize(tmp_path, schema):
    from demiflow.execution.journal.dataflow_stage_facts import stream_scope
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.execute('CREATE TABLE runtime_commit_scopes(scope_id,parent_action_id,declaration)')
        db.execute('INSERT INTO runtime_commit_scopes VALUES (?,?,?)',
                   ('scope', 'action', json.dumps({'schema': schema, 'text': '界' * 22000 if schema != 'unknown' else ''}, ensure_ascii=False)))
    with pytest.raises(DataflowError) as error:
        stream_scope(RunJournal(tmp_path), 'action', 'scope')
    assert error.value.code == ('INCOMPATIBLE_HISTORY' if schema == 'unknown' else 'CORRUPT_ARTIFACT')


@pytest.mark.parametrize('observation', ['not-json', '{"sequence":1,"state":"succeeded"}'])
def test_optional_diagnostic_failure_does_not_hide_original_control_facts(tmp_path, observation):
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.executescript("""CREATE TABLE manifest(document);
            CREATE TABLE execution_state(document);
            CREATE TABLE action_events(attempt,sequence,action_id,kind,document);
            CREATE TABLE completion(attempt,document);
            CREATE TABLE node_observations(attempt,action_id,node_id,occurrence,document);
            INSERT INTO manifest VALUES ('{}');
            INSERT INTO execution_state VALUES ('{"attempt":1,"revision":2,"status":"succeeded"}');
            INSERT INTO completion VALUES (1,'{"finished":true}');""")
        db.execute('INSERT INTO node_observations VALUES (1,?,?,0,?)', ('action', 'node', observation))
    before = (tmp_path / 'run.sqlite').read_bytes()
    with read_run(tmp_path) as reader:
        result = reader.execution_view()
        assert result['state']['status'] == 'succeeded'
        assert result['completion'] == {'finished': True}
        assert result['revision'] == 2
        assert result['observation_diagnostics']['availability'] == ('unavailable' if observation == 'not-json' else 'available')
        assert bool(result['observations']) is (observation != 'not-json')
    assert (tmp_path / 'run.sqlite').read_bytes() == before
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.execute("UPDATE completion SET document='not-json'")
    with read_run(tmp_path) as reader:
        with pytest.raises(ValueError):
            reader.execution_view()


def test_single_ref_release_cannot_silently_change_closure_ownership(tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with store_fixture(tmp_path) as (run, store, _):
        ref = store.put(iter([b'original bytes']), max_bytes=32, media_type='application/octet-stream')
        store.retain_closure(ref, owner='complete-owner')
        with pytest.raises(RecoveryContractError, match='release_artifact_closure'):
            store.release(ref, owner='complete-owner')
        assert run.journal.artifact_owners(ref, limit=8)[0] == ('complete-owner',)
        store.release_closure(ref, owner='complete-owner')
        assert run.journal.artifact_owners(ref, limit=8)[0] == ()
