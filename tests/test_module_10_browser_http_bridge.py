"""Real Chromium/curl response bridge; host isolation is tested separately."""
import gzip
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest
from demiflow.collect import SearchConfig
from demiflow.collect.native_search import NativeSearchSession


@pytest.fixture
def bridge_site():
    calls = []
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_GET(self): self.reply()
        def do_POST(self): self.reply()
        def reply(self):
            path = urlsplit(self.path).path
            body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
            calls.append((path, self.command, self.headers.get('Cookie'), body))
            status, headers = 200, []
            if path == '/root':
                raw = b'''<html><body><script>
                fetch('/redirect',{method:'POST',body:'request-body'}).then(r=>r.json()).then(x=>{
                document.body.innerHTML='<a href="https://example.org/result"><h3>'+x.title+'</h3></a>'})
                </script></body></html>'''
                headers += [('Set-Cookie','first=one; Path=/'),('Set-Cookie','second=two; Path=/')]
            elif path == '/redirect':
                status, raw = 307, b''
                headers += [('Location', '/final')]
            elif path == '/final':
                raw = gzip.compress(b'{"title":"Real decoded response"}')
                headers += [('Content-Encoding','gzip'),('Content-Type','application/json')]
            elif path == '/cache':
                raw = b'''<html><body><script>fetch('/cached').then(r=>r.text()).then(()=>fetch('/cached'))
                .then(r=>r.text()).then(x=>document.body.innerHTML='<a href="https://example.org/result"><h3>'+x+'</h3></a>');
                </script></body></html>'''
            elif path == '/cached':
                raw = b'Cached response'
                headers += [('Cache-Control','public, max-age=600')]
            elif path == '/unsupported':
                raw = b'''<html><script>try{new WebSocket('ws://127.0.0.1:1/escape')}catch(e){}
                </script><a href="https://example.org/fake"><h3>Must not succeed</h3></a></html>'''
            else:
                raw = b'x'*8192
            self.send_response(status)
            for name, value in headers: self.send_header(name, value)
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}', calls
    finally:
        server.shutdown(); server.server_close(); thread.join()


def session(tmp_path, site, path, **options):
    config = SearchConfig(engines=({'name':'bridge','engine':'google','backend':'browser',
        'base_url':site[0]+path,'enable_http':True},), workers=1, request_concurrency=1, retries=0,
        timeout_s=12, language='en', host_interval_s=0, browser={'ready_timeout_s':2}, **options)
    return NativeSearchSession(cache_path=tmp_path/'search.sqlite', config=config)


@pytest.mark.asyncio
async def test_real_response_keeps_redirect_method_body_cookies_and_gzip(bridge_site, tmp_path):
    search = session(tmp_path, bridge_site, '/root')
    try:
        value = await search.search('real')
        assert value['status'] == 'ok', value
        assert value['candidates'][0]['title'] == 'Real decoded response'
        assert [entry[:2] for entry in bridge_site[1]] == [('/root','GET'),('/redirect','POST'),('/final','POST')]
        for _, _, cookies, body in bridge_site[1][1:]:
            assert set(cookies.split('; ')) == {'first=one','second=two'}
            assert body == b'request-body'
        metrics = json.loads(value['engine_receipts'][0]['browser_metrics_json'])
        assert metrics['requests'] == 3
        assert search.metrics['http_requests'] == 3
    finally:
        await search.aclose()


@pytest.mark.asyncio
async def test_unsupported_websocket_cannot_be_reported_as_normal_page(bridge_site, tmp_path):
    search = session(tmp_path, bridge_site, '/unsupported')
    try:
        value = await search.search('unsupported')
        assert value['status'] != 'ok'
        assert value['engine_receipts'][0]['status'] == 'unsupported_channel', value
        assert [entry[0] for entry in bridge_site[1]] == ['/unsupported']
    finally:
        await search.aclose()


@pytest.mark.asyncio
async def test_actual_sender_proxy_auth_has_no_implicit_retry_or_origin_secret(tmp_path, monkeypatch):
    import asyncio
    import base64
    from demiflow.collect import Secret
    observed, tasks = [], set()
    expected = b'Basic ' + base64.b64encode(b'fixture:password')
    async def proxy(reader, writer):
        task = asyncio.current_task(); tasks.add(task)
        try:
            head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 5)
            headers = dict(line.split(b': ',1) for line in head.split(b'\r\n')[1:] if b': ' in line)
            observed.append(headers)
            assert headers.get(b'Proxy-Authorization') == expected
            denied = b'q=denied' in head.split(b'\r\n')[0]
            body = b'' if denied else b'<a href="https://example.org/result"><h3>Proxy result</h3></a>'
            status = b'401 Unauthorized\r\nWWW-Authenticate: Basic realm="origin"' if denied else b'200 OK'
            writer.write(b'HTTP/1.1 '+status+b'\r\nContent-Length: '+str(len(body)).encode()+
                         b'\r\nConnection: close\r\n\r\n'+body)
            await writer.drain()
        finally:
            writer.close(); await writer.wait_closed(); tasks.discard(task)
    server = await asyncio.start_server(proxy, '127.0.0.1', 0)
    monkeypatch.setenv('M10_BROWSER_PROXY', f'http://fixture:password@127.0.0.1:{server.sockets[0].getsockname()[1]}')
    search = session(tmp_path, ('http://bridge.invalid', []), '/search', proxy=Secret('M10_BROWSER_PROXY'))
    try:
        assert (await search.search('allowed'))['status'] == 'ok'
        denied = await search.search('denied')
        assert denied['engine_receipts'][0]['status'] == 'authentication_error'
        assert len(observed) == search.metrics['http_requests'] == 2
        assert all(b'Authorization' not in headers for headers in observed)
    finally:
        await search.aclose(); server.close(); await server.wait_closed()
        if tasks: await asyncio.gather(*tasks)


@pytest.mark.asyncio
async def test_browser_local_cache_has_no_second_external_send(bridge_site, tmp_path):
    search = session(tmp_path, bridge_site, '/cache')
    try:
        value = await search.search('cache')
        assert value['status'] == 'ok', value
        assert [call[0] for call in bridge_site[1]] == ['/cache','/cached']
        assert search.metrics['http_requests'] == 2
    finally:
        await search.aclose()


def test_private_browser_cache_keeps_freshness_credentials_and_finite_holding(monkeypatch):
    from demiflow.collect.native_search.browser_cache import BrowserCache
    cache = BrowserCache(maximum=65536, entries=1)
    request = dict(method='GET',url='https://example.org/',headers={'Cookie':'a=1'},body=None)
    value = dict(responseCode=200,responseHeaders=[dict(name='Cache-Control',value='max-age=60')],
                 body='YWJj',bytes=3)
    key = cache.key(request)
    cache.put(key,value)
    assert cache.get(key)['body'] == 'YWJj'
    assert cache.get(cache.key({**request,'headers':{'Cookie':'a=2'}})) is None
    second = cache.key({**request,'url':'https://example.org/second'})
    cache.put(second,value)
    assert cache.get(key) is None and cache.size <= cache.maximum and len(cache.items) == 1
    cache.key({**request,'method':'POST'})
    assert cache.size == 0  # Unsafe writes invalidate the original private view.
    for policy in ('no-store','no-cache','max-age=0','max-age=60, max-age=120'):
        cache.put(key,{**value,'responseHeaders':[dict(name='Cache-Control',value=policy)]})
        assert cache.get(key) is None
    cache.put(key,value)
    import time
    now = time.monotonic()
    monkeypatch.setattr('demiflow.collect.native_search.browser_cache.time.monotonic',lambda:now+120)
    assert cache.get(key) is None and cache.size == 0
