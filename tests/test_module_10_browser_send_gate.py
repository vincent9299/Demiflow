"""CDP bridge protocol; original sender and host isolation have real tests."""
import asyncio
from types import SimpleNamespace as NS

import pytest
from demiflow.collect.native_search.browser import BrowserTransport, BrowserFailure, DEFAULTS


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['fulfilled', 'wrong_reply', 'oversize', 'lost_reply'])
async def test_renderer_only_fulfills_an_original_bounded_sender_response(mode):
    messages, commands = [], []
    stopped = asyncio.Event()
    class CDP:
        def __init__(self): self.callbacks = {}
        def on(self, name, callback): self.callbacks[name] = callback
        async def send(self, name, value=None):
            commands.append((name, value))
            if name == 'Page.getFrameTree': return {'frameTree':{'frame':{'id':'frame'}}}
            assert name != 'Fetch.continueRequest', 'HTTP must never be delegated to the renderer network'
            if name == 'Fetch.fulfillRequest':
                assert value == dict(requestId='fetch', responseCode=302,
                    responseHeaders=[dict(name='Location',value='/next')], body='')
                stopped.set()
    cdp = CDP()
    class Page:
        url = 'https://example.test/'
        def on(self, *args): pass
        async def expose_binding(self, *args): pass
        async def goto(self, *args, **kwargs):
            cdp.callbacks['Fetch.requestPaused'](dict(requestId='fetch',networkId='network',frameId='frame',
                resourceType='Document',request={'url':self.url,'method':'GET','headers':{}}))
            await asyncio.wait_for(stopped.wait(), 2)
            if mode != 'fulfilled': raise RuntimeError('original page closed')
            return NS(status=302)
        async def wait_for_function(self, *args, **kwargs): pass
        async def evaluate(self, *args): return '<html>result</html>'
        async def close(self): stopped.set()
    class Context:
        async def new_page(self): return Page()
        async def new_cdp_session(self, page): return cdp
    browser = object.__new__(BrowserTransport)
    browser.config = dict(isolated_browser=True,max_redirects=2,timeout_s=5,max_bytes=4096)
    browser.options = dict(DEFAULTS)
    from demiflow.collect.native_search.browser_cache import BrowserCache
    browser.cache = BrowserCache(maximum=4096,entries=4)
    browser.context, browser.browser, browser.queries = Context(), NS(version='CDP fixture'), 0
    async def start(*args): pass
    browser.start = start
    browser.send = messages.append
    def receive():
        if mode == 'lost_reply': raise EOFError()
        return dict(event='browser_http_result',sequence=2 if mode == 'wrong_reply' else 1,
            value=dict(responseCode=302,responseHeaders=[dict(name='Location',value='/next')],
                       body='',bytes=4097 if mode == 'oversize' else 0))
    browser.receive = receive
    if mode != 'fulfilled':
        with pytest.raises(BrowserFailure, match='sender exchange'):
            await browser._fetch(Page.url,None,'en',['example.test'],'true')
        assert not any(name == 'Fetch.fulfillRequest' for name, _ in commands)
    else:
        value = await browser._fetch(Page.url,None,'en',['example.test'],'true')
        assert value['status_code'] == 302
    assert len(messages) == 1 and messages[0]['event'] == 'browser_http'
    assert not any(message['event'] in ('http_open','http_close') for message in messages)
