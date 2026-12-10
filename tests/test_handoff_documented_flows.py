"""Execute public handoff examples with local files and a local HTTP server."""
import hashlib

from demiflow import RequestClient, data
from demiflow.collect import FetchPolicy, LocalSource
from demiflow.execution import (ExecutionConfig, QuotaLimit, RateLimit,
    RequestPolicyDeclaration, RequestResourceDeclaration)


async def fetch(row, *, client):
    response = await client.request('GET', row['url'], timeout_s=10)
    response.raise_for_status()
    return {**row, 'body': response.text}


def test_documented_request_policy_executes_through_public_run(tmp_path):
    from test_request_client_resource import server
    with server() as (origin, calls):
        execution = ExecutionConfig(worker_mode='thread', workers=4, partitions=1,
            request_policies={'web': RequestPolicyDeclaration()},
            request_resources={'site': RequestResourceDeclaration(
                kind='target', quota_identity='example-site', origins=(origin,),
                limit=QuotaLimit(concurrency=2, rate=RateLimit(starts=20, period_s=1)))})
        client = RequestClient('web')
        target = str(tmp_path / 'pages.lance')
        result = (data.from_items([{'url': origin + '/ok'}])
            .map(fetch, fn_kwargs={'client': client}, request_policy='web', concurrency=1)
            .write_lance(target, mode='create')
            .run(directory=tmp_path / 'run', execution=execution))
        assert result.write_receipts and len(calls) == 1
        assert data.read_lance(target).take_all(max_rows=1, max_bytes=65536) == [
            {'url': origin + '/ok', 'body': 'xx'}]
        assert client._runtime is None


def test_documented_image_reference_reads_original_bytes(tmp_path):
    root = tmp_path / 'assets' / 'images'
    root.mkdir(parents=True)
    payload = b'original-encoded-image-bytes'
    path = root / 'actual-file-name.png'
    path.write_bytes(payload)
    images = data.from_items([{'image': {
        'uri': path.as_uri(), 'sha256': hashlib.sha256(payload).hexdigest()}}])
    with_bytes = images.map_fetch(
        request='image', output='image_bytes', layout='bytes', max_bytes=1024 * 1024,
        policy=FetchPolicy(max_object_bytes=1024 * 1024,
                           local=LocalSource(root=str(root), path_layout='path')))
    rows = with_bytes.take_all(max_rows=8, max_bytes=16 * 1024**2)
    assert rows[0]['image_bytes']['status'] == 'ok'
    assert rows[0]['image_bytes']['body'] == payload
    assert rows[0]['image_bytes']['http_requests'] == 0


def test_documented_join_and_lazy_aggregation_preserve_rows(caplog):
    import logging
    caplog.set_level(logging.WARNING, logger='demiflow.planning.memory')
    users = data.from_items([{'uid': 1, 'name': 'Ann'}, {'uid': 2, 'name': 'Bo'},
                             {'uid': 3, 'name': 'Cy'}])
    orders = data.from_items([{'uid': 1, 'amount': 30}, {'uid': 1, 'amount': 12},
                              {'uid': 3, 'amount': 7}])
    rows = users.join(orders, on='uid').take_all(max_rows=3, max_bytes=65536)
    assert sorted((r['uid'], r['name'], r['amount']) for r in rows) == [
        (1, 'Ann', 12), (1, 'Ann', 30), (3, 'Cy', 7)]
    totals = orders.aggregate(data.Count(), data.Sum('amount'), data.Mean('amount'))
    assert isinstance(totals, data.Dataset)
    assert totals.take_all(max_rows=1, max_bytes=65536) == [
        {'count()': 3, 'sum(amount)': 49, 'mean(amount)': 49 / 3}]
    notices = [r.getMessage() for r in caplog.records if 'measured memory' in r.getMessage()]
    assert all('not an execution failure' in message for message in notices)


def test_documented_lance_merge_overwrite_and_old_versions(tmp_path):
    import pyarrow as pa
    uri = str(tmp_path / 'items.lance')
    data.from_items([{'id': 1, 'title': 'a'}]).write_lance(uri, mode='create').run()
    data.from_items([{'id': 1, 'title': 'updated a'}]).write_lance(
        uri, mode='merge', on='id').run()
    data.from_items([{'id': 1, 'new': 'value'}]).write_lance(
        uri, mode='overwrite', expected_version=2,
        schema=pa.schema([('id', pa.int64()), ('new', pa.string())])).run()
    assert data.read_lance(uri, version=2).take_all(max_rows=1, max_bytes=65536) == [
        {'id': 1, 'title': 'updated a'}]
    assert data.read_lance(uri).take_all(max_rows=1, max_bytes=65536) == [
        {'id': 1, 'title': None, 'new': 'value'}]
