"""Content-v2 receipts follow actual verified bytes and their original owner."""
import hashlib
from datetime import datetime

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, HttpSource
from demiflow.collect.fetch_declaration import FetchDeclaration
from demiflow.collect.fetch_flow import fetch_facts
from demiflow.collect.raw_contract import validate_result
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext
from test_raw_fetch import origin_server, BODY


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_original_shared_quota_survives_fetch_start_redirect_and_retry(tmp_path, monkeypatch, worker_mode):
    from dataclasses import replace
    import time
    from demiflow.execution.contracts.request_shares import QuotaRule, QuotaLimit, RateLimit
    from test_map_fetch_request_shares import _execution, _origin, _policy

    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'ordinary-test-credential')
    attempts = []

    def handle(handler):
        attempts.append((handler.path, time.monotonic(), handler.headers.get('authorization')))
        if handler.path == '/redirect':
            handler.send_response(302)
            handler.send_header('Location', '/download')
        else:
            handler.send_response(503 if len(attempts) == 2 else 200)
        handler.send_header('Content-Length', '4' if len(attempts) == 4 else '0')
        handler.end_headers()
        if len(attempts) == 4:
            handler.wfile.write(b'data')

    interval = .25
    with _origin(handle) as url:
        execution = _execution(url, worker_mode=worker_mode)
        policy = execution.request_policies['shared']
        policy = replace(policy, quotas={**policy.quotas, 'target-starts': QuotaRule(
            {'target': 'target'}, QuotaLimit(rate=RateLimit(1, interval)))})
        execution = replace(execution, request_policies={'shared': policy})
        with RunContext.start(tmp_path / 'run', execution=execution) as run:
            rows = data.from_items([{'request': url + '/redirect'}]).map_fetch(
                policy=_policy(max_attempts=2, redirects=1, backoff_initial_s=.001),
                concurrency=1, request_policy='shared').take_all(max_rows=1, max_bytes=65536)
            result = rows[0]['result']
            assert result['status'] == 'ok' and result['terminal']
            assert result['attempts'] == 2 and result['http_requests'] == 4
            assert result['size_bytes'] == 4
            assert [path for path, _, _ in attempts] == ['/redirect', '/download'] * 2
            assert {auth for _, _, auth in attempts} == {'Bearer ordinary-test-credential'}
            assert attempts[-1][1] - attempts[0][1] >= 3 * interval - .12
            assert run.journal.budget_consumed('requests') == 4
            assert run.journal.budget_consumed('raw_wire_bytes') == 4


@pytest.mark.parametrize('layout', ['reference', 'bytes'])
def test_actual_http_success_and_failure_have_closed_verified_receipts(tmp_path, layout):
    digest = hashlib.sha256(BODY).hexdigest()
    policy = FetchPolicy(max_attempts=1, max_object_bytes=131072, http=HttpSource(allow_private=True))
    declaration = FetchDeclaration('request', 'result', policy, 1, layout=layout)
    assert declaration.result_protocol == fetch_facts(declaration)['arguments']['result_protocol'] == 'content-v2'
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run'), local_execution(worker_mode='thread'):
        requests = [dict(uri=url + '/file', expected_size=len(BODY), expected_sha256=digest),
                    dict(uri=url + '/missing', expected_sha256=digest)]
        rows = data.from_items([{'request': value} for value in requests]).map_fetch(
            policy=policy, layout=layout, max_bytes=131072, concurrency=1).take_all(max_rows=2, max_bytes=1024**2)
        good, bad = (row['result'] for row in rows)
        assert calls['/file'] == calls['/missing'] == 1
        for result in (good, bad):
            assert result['terminal'] is True
            assert datetime.fromisoformat(result['retrieved_at']).utcoffset() is not None
            assert 'acquisition_ref' not in result
            assert result['attempts'] == result['http_requests'] == 1
        assert good['status'] == 'ok' and good['size_bytes'] == len(BODY)
        assert good['checks'] == dict(expected_size=len(BODY), expected_sha256=digest,
                                      size_verified=True, sha256_verified=True)
        assert bad['status'] == 'error' and bad['reason'] == 'not_found'
        assert bad['raw_ref'] is bad['size_bytes'] is bad['storage_domain'] is None
        assert not bad['checks']['size_verified'] and not bad['checks']['sha256_verified']
        if layout == 'bytes':
            assert good['body'] == BODY and good['raw_ref'] is good['storage_domain'] is None
            assert bad['body'] is None
        else:
            assert good['raw_ref']['sha256'] == digest
            assert set(good['storage_domain']) == {'kind', 'store_id'}
            assert good['storage_domain']['kind'] == 'run_artifact'


def test_protocol_and_layout_are_explicit_and_metadata_never_absorbs_body():
    from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from types import SimpleNamespace
    body = b'x' * 65536
    digest = hashlib.sha256(body).hexdigest()
    actor = FetchCall(FetchDeclaration('request', 'result', FetchPolicy(), 1, layout='bytes'))
    actor.store = SimpleNamespace(object_uri=lambda ref: 'file:///original/' + ref.digest)
    ref = ArtifactRef(digest, len(body), 'run-store', digest, 'application/octet-stream')
    result = actor._receipt(status='ok', size_bytes=len(body), source={'uri': 'https://example.test/data',
        '_sha256': 'private'}, checks=actor._checks({'expected_sha256': digest}, verified=True))
    result['body'] = body
    packed = actor._pack_result({}, result, ref=ref)
    assert packed.value['result']['body'] is body and not packed.material_refs
    assert '_sha256' not in result['source']
    fact = dict(uri=actor.store.object_uri(ref), sha256=digest, bytes=len(body), store_id=ref.store_id)
    with pytest.raises(ValueError, match='protocol'):
        validate_result(result, fact, protocol='guessed')
    with pytest.raises(ValueError, match='schema'):
        validate_result({**result, 'acquisition_ref': {}}, fact, protocol='content-v2', layout='bytes')
    with pytest.raises(ValueError, match='hash'):
        validate_result({**result, 'body': b'y' * len(body)}, fact, protocol='content-v2', layout='bytes')
    with pytest.raises(ValueError, match='size_bytes'):
        validate_result({**result, 'size_bytes': True}, fact, protocol='content-v2', layout='bytes')
    with pytest.raises(ValueError, match='schema'):
        validate_result(result, fact, protocol='content-v1')


def test_confirmed_historical_content_v1_uses_its_original_read_only_contract(tmp_path):
    digest = hashlib.sha256(b'old').hexdigest()
    domain = {'physical_root': str(tmp_path)}
    old = dict(status='ok', terminal=True, raw_ref=dict(uri=(tmp_path / digest[:2] / digest).as_uri(),
        sha256=digest), size_bytes=3, partial_bytes=0, reason=None, detail=None,
        source={'uri': 'https://example.test/old'}, checks={}, attempts=1, http_requests=1,
        retrieved_at='2026-01-01T00:00:00Z', acquisition_ref={'commit_id': 'old', 'scope_id': 'scope'},
        storage_domain=domain)
    assert validate_result(old, {'sha256': digest, 'bytes': 3}, domain, protocol='content-v1') is old
    assert not tuple(tmp_path.iterdir())


@pytest.mark.asyncio
@pytest.mark.parametrize('layout', ['reference', 'bytes'])
async def test_actual_original_artifact_reader_preserves_verified_content_and_authority(tmp_path, layout):
    from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.objects import ObjectRef
    from test_module_12_followthrough import _output_store
    with _output_store(tmp_path) as (run, store, port):
        ref = store.put(iter((BODY,)), max_bytes=len(BODY), media_type='application/octet-stream')
        original = ObjectRef(store.object_uri(ref), ref.digest)
        declaration = FetchDeclaration('request', 'result', FetchPolicy(max_object_bytes=131072),
                                       1, layout=layout, max_bytes=131072)
        actor = FetchCall(declaration)
        actor.store, actor.bounds, actor.check_stop = store, store._bounds, run.check_stop
        actor.projection = declaration.budget_projection(actor.bounds)
        await actor.astart()
        try:
            packed = await actor._existing({'request': original.to_dict()}, original, (ref,))
            result = packed.value['result']
            assert result['status'] == 'ok' and result['checks']['sha256_verified']
            assert result['attempts'] == result['http_requests'] == 0
            assert packed.material_refs == ((ref,) if layout == 'reference' else ())
            if layout == 'bytes':
                assert result['body'] == BODY
            else:
                assert result['raw_ref'] == original.to_dict()
            with pytest.raises(DataflowError, match='authenticated input material'):
                await actor._existing({'request': original.to_dict()}, original, ())
        finally:
            await actor.aclose()
            store.close()
