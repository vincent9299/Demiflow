"""A named policy cannot claim control of an opaque connector's IO."""
from test_runtime_v3_s import source_policy
from dataclasses import replace
import sqlite3
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.data.datasource import Datasource, ReadTask
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.program_identity import source_identity, describe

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


class OpaqueDatasource(Datasource):
    controlled_attempts = True  # A business flag is never platform evidence.
    def snapshot_identity(self):
        raise AssertionError('snapshot before request capability validation')
    def get_read_tasks(self, *args, **kwargs):
        raise AssertionError('open before request capability validation')


def forbidden_connection():
    raise AssertionError('SQL connection before request capability validation')


def declared(name, path, policy):
    if name == 'read_sql':
        return data.read_sql('select 1', forbidden_connection, request_policy=policy)
    if name == 'read_datasource':
        return data.read_datasource(OpaqueDatasource(), request_policy=policy)
    return getattr(data, name)(str(path), request_policy=policy)


READERS = ('read_parquet', 'read_json', 'read_csv', 'read_text', 'read_binary_files',
           'read_images', 'read_sql', 'read_datasource', 'read_lance')


@pytest.mark.parametrize('name', READERS)
def test_policy_is_explicit_and_rejected_before_identity_snapshot_or_open(tmp_path, monkeypatch, name):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.sources import snapshots
    def unopened(*args, **kwargs):
        raise AssertionError('source snapshot started before capability admission')
    monkeypatch.setattr(snapshots, 'snapshot_source', unopened)
    monkeypatch.setattr(dataflow, 'snapshot_source', unopened)
    dataset = declared(name, tmp_path / 'missing', 'limited')
    assert dataset._source.request_policy == 'limited'
    assert 'request_policy' not in getattr(dataset._source, 'options', {})
    with pytest.raises(DataflowError, match='controlled_attempts'):
        dataset.schema()
    with pytest.raises(DataflowError, match='controlled_attempts'):
        source_identity(dataset._source)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread', resource_root=tmp_path)):
        with pytest.raises(DataflowError, match='controlled_attempts') as failure:
            dataset.take_all(max_rows=1, max_bytes=65536)
    assert failure.value.code == 'UNSUPPORTED_CAPABILITY'
    assert not (tmp_path / 'missing').exists()


@pytest.mark.parametrize('policy', ['', {}, 'with space', 'x' * 129])
def test_malformed_policy_does_not_become_an_arrow_option(tmp_path, policy):
    with pytest.raises(ValueError, match='request_policy'):
        data.read_parquet(str(tmp_path / 'missing'), request_policy=policy)


def test_direct_source_snapshot_and_reader_recheck_original_policy(tmp_path):
    from demiflow.execution.sources.snapshots import snapshot_source, open_source_reader, verify_source_snapshot
    source = data.read_datasource(OpaqueDatasource(), request_policy='limited')._source
    with pytest.raises(DataflowError, match='controlled_attempts'):
        snapshot_source(source, action=None, store=None, bounds=None, policy=source_policy())
    snapshot = SimpleNamespace(source_id='0' * 64, kind='datasource', replay='attempt_only',
                               immutable_identity={'request_policy': 'limited'})
    with pytest.raises(DataflowError, match='controlled_attempts'):
        verify_source_snapshot(snapshot, None, store=None, bounds=None)
    with pytest.raises(DataflowError, match='controlled_attempts'):
        open_source_reader(snapshot, None, cursor=None, services=None, register_opening=register_opening)
    snapshot.immutable_identity = {}
    services = SimpleNamespace(programs={snapshot.source_id: SimpleNamespace(value=source)})
    with pytest.raises(DataflowError, match='controlled_attempts'):
        open_source_reader(snapshot, None, cursor=None, services=services, register_opening=register_opening)


@pytest.mark.parametrize('name', ('read_json', 'read_sql', 'read_lance'))
def test_none_preserves_original_source_identity_fields(tmp_path, name):
    source = declared(name, tmp_path / 'source', None)._source
    original = describe(source)
    original['fields'].pop('request_policy')
    expected = {'source': original} if name == 'read_json' else original
    assert source_identity(source) == expected
    assert source_identity(source) == source_identity(replace(source, request_policy=None))


@pytest.mark.parametrize('name', ('read_json', 'read_csv', 'read_text', 'read_parquet', 'read_lance', 'read_sql'))
def test_none_keeps_actual_connector_reads(tmp_path, name):
    import pyarrow as pa
    import pyarrow.parquet as pq
    path = tmp_path / 'source'
    expected = [{'id': 1}]
    if name == 'read_json':
        path.write_text('{"id":1}\n')
    elif name == 'read_csv':
        path.write_text('id\n1\n')
        expected = [{'id': '1'}]  # Original CSV default keeps textual fields.
    elif name == 'read_text':
        path.write_text('one\n')
        expected = [{'text': 'one'}]
    elif name == 'read_parquet':
        pq.write_table(pa.table({'id': [1]}), path)
    elif name == 'read_lance':
        import lance
        lance.write_dataset(pa.table({'id': [1]}), str(path))
    else:
        with sqlite3.connect(path) as db:
            db.execute('create table rows(id integer)')
            db.execute('insert into rows values(1)')
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(worker_mode='thread', resource_root=tmp_path)):
        if name == 'read_sql':
            dataset = data.read_sql('select id from rows', lambda: sqlite3.connect(path), request_policy=None)
            # This connector needs its deployment's explicit access binding;
            # a connection factory itself is never host reachability proof.
            from demiflow.execution.hosts.capacity import local_capacity_domain
            from demiflow.execution.contracts.recovery_contract import identity
            from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
            from demiflow.planning.dataflow_compile import capture_graph
            from test_runtime_v3_s import make_bounds
            graph = capture_graph(CompileAction(kind='run', source=dataset._source, plan=dataset._plan,
                                                arguments={}, action_id='action-1'),
                                  bounds=make_bounds(), inputs=CompileInputs()).graph
            source_id, = graph.sources
            domain, hosts = 'sqlite-test-deployment', ['local']
            access = local_capacity_domain(str((tmp_path / 'capacity').resolve()), source_access_bindings={
                source_id: {'domain_id': domain, 'host_ids': hosts,
                            'binding_digest': identity([source_id, domain, hosts])}})
        else:
            dataset = getattr(data, name)(str(path), request_policy=None)
            access = nullcontext()
        with access:
            assert dataset.take_all(max_rows=1, max_bytes=65536) == expected


def test_sql_factory_does_not_grant_deployment_access(tmp_path):
    with pytest.raises(DataflowError, match='deployment access binding') as failure:
        with RunContext.start(tmp_path / 'run',
                execution=ExecutionConfig(worker_mode='thread', resource_root=tmp_path)):
            dataset = data.read_sql('select 1', forbidden_connection, request_policy=None)
            dataset.take_all(max_rows=1, max_bytes=65536)
    assert failure.value.code == 'UNSUPPORTED_CAPABILITY'


def test_key_only_lance_projection_keeps_original_request_requirement(tmp_path):
    from demiflow.execution.compiler_support.dataflow_native import narrow_to_keys
    source = data.read_lance(str(tmp_path / 'missing'), version=1,
                             columns=['id', 'payload'], request_policy='limited')
    narrowed = narrow_to_keys(source._source, ('id',))
    assert narrowed.request_policy == 'limited'
    result = source.exclude_keys(data.range(1), on='id')
    with pytest.raises(DataflowError, match='controlled_attempts'):
        result.schema()
    assert not (tmp_path / 'missing').exists()
