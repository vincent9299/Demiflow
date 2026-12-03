"""CDP protocol consumer ordering; this fixture is not a Chromium network proof."""
import asyncio
from types import SimpleNamespace as NS
import time

import pytest
from demiflow.collect.native_search.browser import BrowserTransport, DEFAULTS
from demiflow.collect.native_search.worker_network import _State


@pytest.mark.asyncio
async def test_cdp_consumes_child_permit_at_continue_and_retires_after_network_end(monkeypatch):
    events = []
    loop = asyncio.get_running_loop()
    permit = object()
    class Child:
        def submit(self, coroutine):
            return asyncio.run_coroutine_threadsafe(coroutine, loop)
        async def prepare(self, identity, deadline):
            events.append('ready')
            await asyncio.sleep(0)
            return identity
        def try_start(self, selected):
            events.append('permit')
            return permit
        def local_closed(self, value):
            assert value is permit and events[-1] == 'network_end'
            events.append('closed')
        async def drained(self):
            events.append('returned')
    monkeypatch.setattr(_State, 'child_requests', Child())
    monkeypatch.setattr(_State, 'deadline', time.monotonic()+5)
    monkeypatch.setattr(_State, 'http_sequence', 0)
    class CDP:
        def __init__(self):
            self.callbacks = {}
            self.sent = asyncio.Event()
        def on(self, name, callback):
            self.callbacks[name] = callback
        async def send(self, name, value=None):
            if name == 'Page.getFrameTree': return {'frameTree':{'frame':{'id':'frame'}}}
            if name == 'Fetch.continueRequest':
                assert events[-1] == 'permit'
                events.append('transport')
                self.sent.set()
    cdp = CDP()
    class Page:
        url = 'https://example.test/'
        def on(self, *args): pass
        async def goto(self, *args, **kwargs):
            cdp.callbacks['Fetch.requestPaused'](dict(requestId='fetch',networkId='network',frameId='frame',
                resourceType='Document',request={'url':self.url,'method':'GET','headers':{}}))
            await asyncio.wait_for(cdp.sent.wait(),2)
            events.append('network_end')
            await cdp.callbacks['Network.loadingFinished']({'requestId':'network'})
            return NS(status=200)
        async def wait_for_function(self, *args, **kwargs): pass
        async def evaluate(self, *args): return '<html>result</html>'
        async def close(self): pass
    class Context:
        async def new_page(self): return Page()
        async def new_cdp_session(self, page): return cdp
    browser = object.__new__(BrowserTransport)
    browser.config = {'execution_session':'physical', 'execution_policy':{'credential_headers':[]},
        'max_redirects':2,'timeout_s':5,'max_bytes':4096}
    browser.options = dict(DEFAULTS)
    browser.context, browser.browser, browser.queries = Context(), NS(version='CDP fixture'), 0
    async def start(*args): pass
    browser.start = start
    messages = []
    browser.send = messages.append
    browser.receive = lambda: dict(event='http_grant',session='physical',attempt=1,
        identity={'policy_ref':'p'},route={'proxy':None,'credentials':{}})
    result = await browser._fetch(Page.url, None, 'en', ['example.test'], 'true')
    assert result['status_code'] == 200
    assert events == ['ready','permit','transport','network_end','closed','returned']
    assert [(m['event'],m['session'],m['attempt']) for m in messages] == [
        ('http_open','physical',1),('http_close','physical',1)]
