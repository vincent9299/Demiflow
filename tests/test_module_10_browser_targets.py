"""Actual isolated08 renderer, separate original HTTP sender and server observations."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import asyncio
import json
import threading
import time
from urllib.parse import urlsplit

import pytest

from test_module_08_guarded_process import original as original_one_child


@pytest.fixture
def original(original_one_child):
    # The upstream fixture deliberately permits only one child. This scenario
    # has two original08 owners sharing the same finite fixture account.
    from contextlib import contextmanager
    original = original_one_child
    from demiflow.execution.hosts.guarded_process import requirements
    from test_module_10_managed_search import Effects
    # Exact original08 pipe inventory for the two children, declared before
    # either starts. This is a component account, not a compiler grant.
    cost = requirements(min(65536*16+1024*1024, Effects.protocol_limit))
    @contextmanager
    def files(count):
        assert original.counts['files'] + count <= 2 * cost.file_slots
        original.counts['files'] += count
        try: yield
        finally: original.counts['files'] -= count
    @contextmanager
    def memory(size, *, owner):
        assert owner.startswith('child-')
        assert original.counts['memory'] + size <= 2 * cost.resident_bytes
        original.counts['memory'] += size
        try: yield
        finally: original.counts['memory'] -= size
    original.control._file_slots = files
    original.control._control_memory = memory
    return original


@pytest.fixture
def browser_server():
    calls = []
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def log_message(self, *args): pass
        def do_GET(self):
            path = urlsplit(self.path).path
            calls.append(dict(path=path, time=time.monotonic()))
            code, location = 200, None
            if path == '/root':
                body = '''<html><body><script>
                let frameDone=false, xhrDone=false;
                function ready(){if(frameDone && xhrDone)
                  document.body.insertAdjacentHTML('beforeend','<a href="https://example.org/result"><h3>Result</h3></a>')}
                addEventListener('message',event=>{if(event.data==='frame-ready'){frameDone=true;ready()}});
                fetch('/xhr').then(r=>r.text()).then(()=>{xhrDone=true;ready()});
                </script><iframe src="http://a.localhost:PORT/frame"></iframe>
                <img src="/unsupported-image"></body></html>'''.replace('PORT',str(self.server.server_port))
            elif path == '/frame':
                body = '''<html><script>fetch('/background').then(r=>r.text())
                  .then(()=>parent.postMessage('frame-ready','*'));</script></html>'''
            elif path == '/background':
                body, code, location = '', 302, '/final'
            elif path == '/hang':
                time.sleep(3)
                body = '<a href="https://example.org/result"><h3>Result</h3></a>'
            else:
                body = 'complete'
            raw = body.encode()
            self.send_response(code)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Content-Type', 'text/html')
            if location: self.send_header('Location', location)
            self.end_headers()
            try: self.wfile.write(raw)
            except (BrokenPipeError, ConnectionResetError): pass
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    try:
        yield 'http://127.0.0.1:'+str(server.server_port), calls, {}
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_managed_browser_frame_background_redirect_and_no_permit_no_send(original, tmp_path, browser_server):
    # Chromium is an explicit test dependency. Missing binaries must fail this
    # acceptance check, not silently convert it into a skipped network proof.
    from test_module_10_child_sender import test_actual_child_consumes_redirect_rate_and_keeps_one_sender_on_rebind as scenario
    source = dict(name='browser-fixture',engine='google',backend='browser',enable_http=True,
        base_url=browser_server[0].replace('127.0.0.1','localhost')+'/root')
    def verified(result, commands):
        metrics = json.loads(result['engine_receipts'][0]['browser_metrics_json'])
        assert metrics['requests'] == 5 and metrics['blocked'] >= 1
        assert sorted(call['path'] for call in browser_server[1]) == sorted([
            '/root','/frame','/background','/final','/xhr'])
        assert commands
    scenario(original,tmp_path,({},),browser_server,'frame/background','ok',5,
        source_config=source,verify=verified,block_first=True,
        extra_origins=(browser_server[0].replace('127.0.0.1','a.localhost'),))


def test_managed_browser_cancel_keeps_quota_until_original_tree_exit(original, tmp_path, browser_server):
    from test_module_10_child_sender import test_actual_child_consumes_redirect_rate_and_keeps_one_sender_on_rebind as scenario
    from demiflow.execution.contracts.request_shares import RequestShareReturn
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    source = dict(name='browser-fixture',engine='google',backend='browser',enable_http=True,
        base_url=browser_server[0].replace('127.0.0.1','localhost')+'/hang')
    async def cancel(session, effects, authority, commands, bindings):
        unknown = []
        effects.unknown_http = unknown.append
        pending = asyncio.create_task(session.search('cancel'))
        async with asyncio.timeout(10):
            while not browser_server[1]:
                if pending.done(): await pending
                await asyncio.sleep(.01)
        process = session.workers[0].process
        assert process.returncode is None
        assert not any(isinstance(command,RequestShareReturn) for _,command,_ in commands)
        binding = next(value for value in bindings.values()
                       if value.sender_id == commands[-1][1].sender_id)
        with pytest.raises(DataflowError):
            authority.require_child_sender_drained(binding)
        def after_exit(attempt):
            assert process.returncode is not None
            assert original.counts == dict(files=0,memory=0)
            unknown.append(attempt)
        effects.unknown_http = after_exit
        pending.cancel()
        with pytest.raises(asyncio.CancelledError): await pending
        await session.aclose()
        assert process.returncode is not None
        assert len(unknown) == 1 and effects.finished == []
        assert original.counts == dict(files=0,memory=0)
        # Only the real08 tree-exited path in this same test transport retires
        # the sender. Cancellation did not manufacture an HTTP close receipt.
        with pytest.raises(DataflowError,match='no registered original owner birth'):
            authority.require_child_sender_drained(binding)
    scenario(original,tmp_path,({},),browser_server,'cancel','unused',1,
             source_config=source,exercise=cancel)


from test_module_10_browser_http_bridge import bridge_site


def test_isolated_browser_cookie_post_redirect_uses_same_original_sender(original, tmp_path, bridge_site):
    from test_module_10_child_sender import test_actual_child_consumes_redirect_rate_and_keeps_one_sender_on_rebind as scenario
    source = dict(name='browser-fixture',engine='google',backend='browser',enable_http=True,
                  base_url=bridge_site[0]+'/root')
    def verified(value, commands):
        assert value['candidates'][0]['title'] == 'Real decoded response'
        assert [call[:2] for call in bridge_site[1]] == [('/root','GET'),('/redirect','POST'),('/final','POST')]
        for _, _, cookies, body in bridge_site[1][1:]:
            assert set(cookies.split('; ')) == {'first=one','second=two'}
            assert body == b'request-body'
        assert len({command.sender_id for _, command, _ in commands}) == 1
    scenario(original,tmp_path,({},),(bridge_site[0],bridge_site[1],{}),'cookies','ok',3,
        source_config=source,verify=verified)
