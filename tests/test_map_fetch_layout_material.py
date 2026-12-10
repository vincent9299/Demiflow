"""Public ordinary fetch layouts and authenticated existing material reuse."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace
import hashlib
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, HttpSource
from demiflow.collect.fetch_declaration import FetchDeclaration
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.objects import ObjectRef
from test_raw_fetch import BODY, origin_server
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_native_rpc_replay import interrupted_run


def policy():
    return FetchPolicy(max_object_bytes=128 * 1024, max_attempts=1,
                       http=HttpSource(allow_private=True))


async def select_material(row):
    return {**row, 'existing': row['result']['raw_ref']}


async def move_material_to_another_domain(row):
    ref = row['result']['raw_ref']
    return {**row, 'existing': {**ref, 'uri': ref['uri'].replace('/objects/', '/other-domain/')}}


def test_declared_maximum_and_layout_are_sealed_and_change_original_passive_budgets():
    declaration = FetchDeclaration('request', 'result', policy(), 1, max_bytes=1024)
    bounds = SimpleNamespace(max_spill_bytes=8192)
    first = declaration.budget_projection(bounds)
    larger = replace(declaration, max_bytes=2048)
    binary = replace(declaration, layout='bytes')
    assert first['max_object_bytes'] == 1024
    assert replace(declaration, max_bytes=16384).budget_projection(bounds)['max_object_bytes'] == 8192
    assert len({item.budget_projection(bounds)['declaration_digest']
                for item in (declaration, larger, binary)}) == 3
    assert binary.appended_bytes_bound() > declaration.appended_bytes_bound() + 1024
    assert binary.reserved_bytes(2) >= declaration.reserved_bytes(2) + 4096


@pytest.mark.parametrize('path,declared', [('/file', False), ('/unframed', False), ('/file', True)])
def test_public_max_bytes_caps_headers_unframed_body_and_expected_length(tmp_path, path, declared):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run') as run:
        request = {'uri': url + path, **({'expected_size': len(BODY)} if declared else {})}
        with _local_execution(workers=1, partitions=1, worker_mode='thread'):
            rows = data.from_items([{'request': request}]).map_fetch(
                policy=policy(), max_bytes=1024, concurrency=1).take_all(max_rows=1, max_bytes=1024**2)
        assert rows[0]['result']['status'] == 'error'
        assert rows[0]['result']['reason'] == 'object_too_large'
        assert rows[0]['result']['raw_ref'] is None
        assert calls == ({} if declared else {path: 1})
        assert run.journal.budget_consumed('requests') == (0 if declared else 1)
        assert run.journal.budget_consumed('raw_disk_bytes') == 0


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('path,body', [('/file', BODY), ('/empty', b'')], ids=['file', 'empty'])
def test_public_bytes_output_survives_worker_exit(tmp_path, mode, path, body):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run') as run:
        with _local_execution(workers=1, partitions=1, worker_mode=mode):
            rows = data.from_items([{'request': {'uri': url + path,
                'expected_sha256': hashlib.sha256(body).hexdigest()}}]).map_fetch(
                    policy=policy(), layout='bytes', max_bytes=128*1024,
                    concurrency=1).take_all(max_rows=1, max_bytes=2*1024**2)
        result = rows[0]['result']
        assert result['status'] == 'ok' and result['raw_ref'] is None
        assert result['body'] == body and result['size_bytes'] == len(body)
        assert calls == {path: 1} and run.journal.budget_consumed('requests') == 1
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'


@pytest.mark.parametrize('layout', ['reference', 'bytes'])
@pytest.mark.parametrize('exchange', [False, True], ids=['fused', 'exchange'])
def test_actual_input_material_reuses_verified_bytes_without_a_second_http_attempt(tmp_path, layout, exchange):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run') as run:
        with _local_execution(workers=2, partitions=1, worker_mode='process'):
            source = (data.from_items([{'request': url + '/file'}])
                      .map_fetch(policy=policy(), concurrency=1)
                      .map(select_material, concurrency=1))
            if exchange:
                source = source.repartition(2)
            rows = (source.map_fetch(request='existing', output='copy', policy=policy(),
                               layout=layout, concurrency=1)
                    .take_all(max_rows=1, max_bytes=2*1024**2))
        copied = rows[0]['copy']
        assert copied['status'] == 'ok' and copied['attempts'] == copied['http_requests'] == 0
        assert calls == {'/file': 1} and run.journal.budget_consumed('requests') == 1
        assert (copied['body'] if layout == 'bytes'
                else ObjectRef(**copied['raw_ref']).read(max_bytes=len(BODY))) == BODY


def test_existing_material_is_still_subject_to_max_bytes(tmp_path):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run'):
        with _local_execution(workers=1, partitions=1, worker_mode='thread'):
            rows = (data.from_items([{'request': url + '/file'}])
                    .map_fetch(policy=policy(), concurrency=1).map(select_material, concurrency=1)
                    .map_fetch(request='existing', output='copy', policy=policy(), max_bytes=1024,
                               concurrency=1).take_all(max_rows=1, max_bytes=2*1024**2))
        assert rows[0]['copy']['reason'] == 'object_too_large' and calls == {'/file': 1}


def test_wrong_http_digest_never_exposes_a_partial_bytes_body(tmp_path):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run'):
        with _local_execution(workers=1, partitions=1, worker_mode='thread'):
            rows = data.from_items([{'request': {'uri': url + '/file', 'expected_sha256': '0'*64}}]).map_fetch(
                policy=policy(), layout='bytes', concurrency=1).take_all(max_rows=1, max_bytes=2*1024**2)
        assert rows[0]['result']['reason'] == 'sha256_mismatch'
        assert 'body' not in rows[0]['result'] and rows[0]['result']['raw_ref'] is None
        assert calls == {'/file': 1}


def test_plain_object_reference_is_not_an_authenticated_material_or_http_fallback(tmp_path):
    with origin_server() as (url, calls), interrupted_run(tmp_path / 'run'):
        with _local_execution(workers=1, partitions=1, worker_mode='thread'):
            with pytest.raises(DataflowError, match='not an authenticated input material'):
                data.from_items([{'request': {'uri': url + '/file',
                    'sha256': hashlib.sha256(BODY).hexdigest()}}]).map_fetch(
                        policy=policy(), concurrency=1).take_all(max_rows=1, max_bytes=1024**2)
        assert calls == {}


def test_real_sidecar_does_not_authorize_same_digest_in_a_different_domain(tmp_path):
    with origin_server() as (url, calls), interrupted_run(tmp_path / 'run'):
        with _local_execution(workers=1, partitions=1, worker_mode='thread'):
            with pytest.raises(DataflowError, match='not an authenticated input material'):
                (data.from_items([{'request': url + '/file'}]).map_fetch(policy=policy(), concurrency=1)
                 .map(move_material_to_another_domain, concurrency=1)
                 .map_fetch(request='existing', output='copy', policy=policy(), concurrency=1)
                 .take_all(max_rows=1, max_bytes=2*1024**2))
        assert calls == {'/file': 1}


@pytest.mark.parametrize('constraint', ['row', 'resident'])
def test_bytes_rejects_original_row_or_ram_limit_before_allocating_or_reading(tmp_path, monkeypatch, constraint):
    with store_fixture(tmp_path) as (_, store, port):
        body = b'a' * 1000
        ref = store.put(iter([body]), max_bytes=len(body), media_type='application/octet-stream')
        call = FetchCall(FetchDeclaration('request', 'result', policy(), 1, layout='bytes'))
        limits = {'max_row_bytes': 1200} if constraint == 'row' else {'max_resident_bytes': 2000}
        call.store, call.bounds, call.check_stop = store, replace(port._bounds, **limits), lambda: None

        def no_read(*args):
            pytest.fail('bytes output was read before its encoded row could fit')

        monkeypatch.setattr(store, 'read_into', no_read)
        with pytest.raises(DataflowError, match='encoded output row bound|workspace exceeds original resident budget'):
            call._read_body(ref, {'result': {'body': b''}})


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_materialized_input_retains_authenticated_dependencies(tmp_path, mode):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run') as run:
        with _local_execution(workers=1, partitions=1, worker_mode=mode):
            saved = data.from_items([{'request': url + '/file'}]).map_fetch(
                policy=policy(), concurrency=1).materialize()
            rows = (saved.map(select_material, concurrency=1)
                    .map_fetch(request='existing', output='copy', policy=policy(), concurrency=1)
                    .take_all(max_rows=1, max_bytes=2*1024**2))
            assert rows[0]['copy']['attempts'] == rows[0]['copy']['http_requests'] == 0
            assert ObjectRef(**rows[0]['copy']['raw_ref']).read(max_bytes=len(BODY)) == BODY
            assert calls == {'/file': 1} and run.journal.budget_consumed('requests') == 1
            saved.release()


class UntrustedMaterializedHandle:
    row_count = 1
    recovery_reference = {"fixture": "ordinary-user-handle"}
    def rows(self):
        return iter([{'id': 7}])
    def typed_rows(self):
        return iter([({'id': 7}, None)])
    def material_rows(self):
        raise AssertionError('A user handle must not supply authenticated dependencies')
    def num_blocks(self):
        return 1


def test_user_materialized_handle_cannot_opt_into_trusted_dependencies(tmp_path):
    from demiflow.data.dataset import Dataset
    from demiflow.data.sources import MaterializedSource
    with RunContext.start(tmp_path / 'run'), _local_execution(
            workers=1, partitions=1, worker_mode='thread'):
        seed = data.from_items([])
        dataset = Dataset(MaterializedSource(UntrustedMaterializedHandle(), row_count=1),
                          seed._plan, seed._executor)
        assert dataset.take_all(max_rows=1, max_bytes=4096) == [{'id': 7}]
