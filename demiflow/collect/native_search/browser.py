"""Bounded rendering with HTTP delivered by the original managed sender.

CDP never authorizes Chromium to send HTTP(S). The engine starts this renderer
inside 08's deny_external_v1 process tree; each intercepted hop is sent by a
separate original HTTP child and fulfilled with its real response.
"""
from __future__ import annotations

import asyncio
import math
import os
import re
import time
from urllib.parse import urlsplit


DEFAULTS = dict(max_requests=48, max_total_bytes=8*1024*1024,
                max_rss_bytes=1536*1024*1024, max_context_queries=24,
                proxy_connections_per_worker=8, ready_timeout_s=12.)


def browser_tmp_alias(worker_directory):
    from hashlib import sha256
    from pathlib import Path
    key = sha256(str(worker_directory).encode()).hexdigest()[:12]
    return Path('/tmp') / f'df-{key}'


def drop_browser_tmp_alias(worker_directory):
    from pathlib import Path
    alias = browser_tmp_alias(worker_directory)
    if alias.is_symlink() and alias.readlink() == Path(worker_directory):
        alias.unlink()


def browser_options(value):
    if not isinstance(value, dict) or set(value)-set(DEFAULTS):
        raise ValueError('Invalid browser options')
    result = {**DEFAULTS, **value}
    for key in DEFAULTS:
        v = result[key]
        if key == 'ready_timeout_s':
            if type(v) not in (int, float) or not math.isfinite(v) or not 0 < v <= 60:
                raise ValueError('Invalid browser ready_timeout_s')
        elif type(v) is not int or v < 1:
            raise ValueError('Invalid browser option: '+key)
    if (result['max_requests'] > 256 or result['max_context_queries'] > 1000
            or result['proxy_connections_per_worker'] > 32):
        raise ValueError('Browser request/context window exceeds supported bound')
    return result


class BrowserFailure(Exception):
    def __init__(self, status, reason, metrics=None):
        self.status, self.reason = status, reason
        self.metrics = metrics
        super().__init__(reason)


class BrowserTransport:
    def __init__(self, config, send, receive):
        self.config, self.send, self.receive = config, send, receive
        self.options = browser_options(config.get('browser', {}))
        from .browser_cache import BrowserCache
        self.cache = BrowserCache(maximum=self.options['max_total_bytes'], entries=self.options['max_requests'])
        self.loop = asyncio.new_event_loop()
        self.pw = self.browser = self.context = None
        self.queries = 0
        self.context_key = None
        self._tmp_alias = None

    def _drop_tmp_alias(self):
        alias, self._tmp_alias = self._tmp_alias, None
        if alias is not None:
            drop_browser_tmp_alias(self.config['worker_directory'])

    async def start(self, proxy, language):
        key = (proxy, language)
        if self.context is not None and (key != self.context_key or self.queries >= self.options['max_context_queries']):
            await self.context.close()
            self.context = None
            self.cache.clear()
        if self.pw is None:
            try:
                from playwright.async_api import async_playwright
            except ImportError:
                raise BrowserFailure('dependency_error', 'Install demiflow[search-browser] and its Chromium binary') from None
            # Chromium Unix sockets need short paths; the alias still targets
            # the worker-owned directory and is removed with this transport.
            alias = browser_tmp_alias(self.config['worker_directory'])
            alias.symlink_to(self.config['worker_directory'], target_is_directory=True)
            self._tmp_alias = alias
            old_tmp = os.environ.get('TMPDIR')
            os.environ['TMPDIR'] = str(alias)
            try:
                self.pw = await async_playwright().start()
            except BaseException:
                self._drop_tmp_alias()
                raise
            finally:
                if old_tmp is None: os.environ.pop('TMPDIR', None)
                else: os.environ['TMPDIR'] = old_tmp
            try:
                self.browser = await self.pw.chromium.launch(channel='chromium', headless=True,
                    downloads_path=self.config['worker_directory'],
                    ignore_default_args=['--disable-popup-blocking'],
                    args=['--disable-background-networking', '--disable-quic', '--disable-component-update',
                          '--disk-cache-size=16777216', '--media-cache-size=1048576'])
            except Exception:
                await self.pw.stop()
                self.pw = None
                self._drop_tmp_alias()
                raise BrowserFailure('dependency_error', 'Chromium could not start; verify browser installation and OS dependencies') from None
        if self.context is None:
            options = dict(service_workers='block', accept_downloads=False,
                           locale='en-US' if language == 'all' else language)
            self.context = await self.browser.new_context(**options)
            # Workers and websockets are unsupported search channels. The
            # original init-script policy is complemented by paused descendant
            # targets below; neither replaces the host's network isolation.
            await self.context.add_init_script("""for (const name of ['Worker','SharedWorker','WebSocket','RTCPeerConnection','webkitRTCPeerConnection','WebTransport']) {
                Object.defineProperty(globalThis,name,{value:class {constructor(){globalThis.__demiflowUnsupported?.(name);throw new DOMException('Disabled by search transport policy','NotSupportedError')}},configurable:false});
            }""")
            self.context_key, self.queries = key, 0

    def fetch(self, url, *, proxy, language, allowed_hosts, ready_script):
        return self.loop.run_until_complete(self._fetch(url, proxy, language, allowed_hosts, ready_script))

    def close(self):
        async def shutdown():
            async with asyncio.timeout(5):
                try:
                    if self.browser is not None: await self.browser.close()
                finally:
                    if self.pw is not None: await self.pw.stop()
        try:
            self.loop.run_until_complete(shutdown())
        finally:
            self.loop.close()
            self._drop_tmp_alias()

    async def _fetch(self, url, proxy, language, allowed_hosts, ready_script):
        from .browser_http import exchange
        from .browser_targets import BrowserTargets
        from demiflow.execution.contracts.recovery_contract import document
        import base64

        await self.start(proxy, language)
        self.queries += 1
        page = await self.context.new_page()
        tasks, failure, closing = set(), None, False
        lock = asyncio.Lock()
        sequence = redirects = intercepted = 0
        metrics = dict(requests=0, cache_hits=0, blocked=0, decoded_bytes=0, rss_peak_bytes=0,
                       context_query=self.queries, browser_version=self.browser.version)
        main_status = None

        def fail(status, reason):
            nonlocal failure
            if failure is None:
                failure = BrowserFailure(status, reason, metrics)

        await page.expose_binding('__demiflowUnsupported', lambda source, channel:
            fail('unsupported_channel', 'Search does not support '+channel))

        async def popup(value):
            fail('unsupported_channel', 'Search does not admit another browser page')
            await value.close()
        page.on('popup', popup)
        page.on('dialog', lambda value: value.dismiss())
        root = await self.context.new_cdp_session(page)
        main_frame = (await root.send('Page.getFrameTree'))['frameTree']['frame']['id']
        cdp = BrowserTargets(root, maximum=self.options['max_requests'], failed=fail)

        async def reject(request_id):
            try:
                await cdp.send('Fetch.failRequest', dict(requestId=request_id, errorReason='BlockedByClient'))
            except Exception:
                pass  # The original page/process close still has to finish.

        async def paused(event):
            nonlocal main_status, sequence, redirects, intercepted
            request_id, request = event['requestId'], event['request']
            parsed = urlsplit(request['url'])
            if parsed.scheme in ('blob', 'data', 'about'):
                # Local data carries no external request and consumes no permit.
                await cdp.send('Fetch.continueRequest', dict(requestId=request_id))
                return
            if (closing or failure or parsed.scheme not in ('http','https') or parsed.username
                    or not any(parsed.hostname == host or (parsed.hostname or '').endswith('.'+host)
                               for host in allowed_hosts)
                    or event.get('resourceType') not in {'Document','Script','XHR','Fetch','Stylesheet'}):
                metrics['blocked'] += 1
                await reject(request_id)
                return
            if intercepted >= self.options['max_requests']:
                fail('request_budget', 'Browser subrequest budget exceeded')
                await reject(request_id)
                return
            intercepted += 1
            async with lock:
                if closing or failure:
                    await reject(request_id)
                    return
                maximum = min(self.config['max_bytes'], self.options['max_total_bytes']-metrics['decoded_bytes'])
                if maximum <= 0:
                    fail('response_too_large', 'Browser response window exhausted')
                    await reject(request_id)
                    return
                body = None
                if request.get('hasPostData'):
                    entries = request.get('postDataEntries')
                    if entries is not None and all(set(entry) == {'bytes'} for entry in entries):
                        document(entries, self.config['max_bytes'])
                        body = base64.b64encode(b''.join(base64.b64decode(entry['bytes'], validate=True)
                                                       for entry in entries)).decode('ascii')
                    elif 'postData' in request and not request.get('postDataEntries'):
                        # CDP's textual body is exact UTF-8. Uploaded file
                        # entries without bytes cannot be reconstructed here.
                        document(request['postData'], self.config['max_bytes'])
                        body = base64.b64encode(request['postData'].encode()).decode('ascii')
                    else:
                        fail('unsupported_channel', 'Browser request body is not available in its original window')
                        await reject(request_id)
                        return
                value = dict(url=request['url'], method=request['method'],
                             headers=request.get('headers', {}), body=body, max_bytes=maximum)
                document(value, self.config['max_bytes'])
                key = self.cache.key(value)
                response = self.cache.get(key)
                if response is not None:
                    metrics['cache_hits'] += 1
                else:
                    if self.cache.requires_cached(value):
                        raise BrowserFailure('cache_miss', 'Browser requested a missing local-only response')
                    metrics['requests'] += 1
                    if self.config.get('isolated_browser'):
                        sequence += 1
                        self.send(dict(event='browser_http', sequence=sequence, request=value))
                        response = await asyncio.to_thread(self.receive)
                        if response.get('event') != 'browser_http_result' or response.get('sequence') != sequence:
                            raise RuntimeError('Browser hop lacks its original sender response')
                        if response.get('error') is not None:
                            raise BrowserFailure(**response['error'])
                        response = response['value']
                    else:
                        # Standalone search retains its ordinary worker. Managed
                        # engine callers always use the two-child isolated bridge.
                        response = await asyncio.to_thread(exchange, value, config=self.config)
                    self.cache.put(key, response)
                if type(response.get('bytes')) is not int or response['bytes'] < 0:
                    raise RuntimeError('Browser sender supplied an invalid response size')
                if response['bytes'] > maximum:
                    raise BrowserFailure('response_too_large', 'Browser response exceeds its remaining original window')
                metrics['decoded_bytes'] += response['bytes']
                code = response['responseCode']
                if code in (301,302,303,307,308):
                    redirects += 1
                    if redirects > self.config['max_redirects']:
                        fail('redirect_limit', 'Browser redirect budget exceeded')
                        await reject(request_id)
                        return
                if event.get('resourceType') == 'Document' and event.get('frameId') == main_frame:
                    main_status = code
                await cdp.send('Fetch.fulfillRequest', dict(requestId=request_id,
                    **{key: response[key] for key in ('responseCode','responseHeaders','body')}))
                if code in (401, 407):
                    fail('authentication_error', 'HTTP sender received an authentication challenge')

        def schedule(event):
            if len(tasks) >= self.options['max_requests'] + 8:
                fail('request_budget', 'Browser pending request window exceeded')
                return
            task = asyncio.create_task(paused(event))
            tasks.add(task)
            def done(value):
                tasks.discard(value)
                if not value.cancelled() and value.exception():
                    from .errors import classify
                    error = value.exception()
                    status = error.status if isinstance(error, BrowserFailure) else classify(error)
                    fail(status, 'Browser sender exchange did not complete')
            task.add_done_callback(done)

        async def authenticate(event):
            # Proxy authentication belongs to the actual HTTP sender, never
            # the disconnected renderer. No automatic origin credential retry.
            await cdp.send('Fetch.continueWithAuth', dict(requestId=event['requestId'],
                authChallengeResponse=dict(response='CancelAuth')))
            fail('authentication_error', 'Origin authentication requires a declared HTTP credential')

        async def guard():
            import psutil
            parent = psutil.Process(os.getpid())
            while True:
                try:
                    rss = sum(proc.memory_info().rss for proc in [parent, *parent.children(recursive=True)]
                              if proc.is_running())
                    metrics['rss_peak_bytes'] = max(metrics['rss_peak_bytes'], rss)
                    if rss > self.options['max_rss_bytes']:
                        fail('resource_limit', 'Browser process tree exceeded its original memory reservation')
                except psutil.NoSuchProcess:
                    pass
                if failure:
                    await page.close()
                    return
                await asyncio.sleep(.1)

        cdp.on('Fetch.requestPaused', schedule)
        cdp.on('Fetch.authRequired', authenticate)
        cdp.on('Network.webSocketCreated', lambda event:
               fail('unsupported_channel', 'WebSocket is outside the HTTP browser transport'))
        await cdp.send('Network.enable', dict(maxTotalBufferSize=1048576, maxResourceBufferSize=262144))
        await cdp.send('Fetch.enable', dict(handleAuthRequests=True,
            patterns=[dict(urlPattern='*', requestStage='Request')]))
        await cdp.start()
        watcher = asyncio.create_task(guard())
        try:
            navigation = await page.goto(url, wait_until='domcontentloaded', timeout=self.config['timeout_s']*1000)
            if main_status is None and navigation is not None:
                main_status = navigation.status
            if main_status is not None and main_status < 400:
                try:
                    await page.wait_for_function(ready_script, timeout=self.options['ready_timeout_s']*1000)
                except Exception:
                    if failure:
                        raise failure
            content = await page.evaluate("max => {const s=document.documentElement.outerHTML; return new TextEncoder().encode(s).length<=max ? s : null}", self.config['max_bytes'])
            if content is None:
                raise BrowserFailure('response_too_large', 'Rendered DOM exceeds byte budget', metrics)
            if failure:
                raise failure
            value = dict(html=content, url=page.url, status_code=main_status, metrics=metrics)
        except BrowserFailure:
            raise
        except Exception as error:
            if failure:
                raise failure
            code = re.search(r'net::[A-Z_]+', str(error))
            raise BrowserFailure('network_error', 'Browser navigation did not complete' +
                (': '+code.group(0) if code else ''), metrics) from None
        finally:
            closing = True
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            try:
                # Stop admitting new hops and drain actual sender responses
                # before tearing down their CDP destinations. Page readiness
                # alone cannot turn pending background failures into success.
                await asyncio.gather(*tuple(tasks), return_exceptions=True)
                await page.close()
            finally:
                await cdp.close()
        if failure:
            raise failure
        return value
