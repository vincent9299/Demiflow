"""Optional, worker-owned Chromium rendering with bounded HTTP admission.

One page and one admitted HTTP exchange per worker. CDP pauses *each* request,
including redirects, before it is sent. The parent owns domain pacing and
budget; the actual child consumes its authenticated quota permits.
Images/fonts/media, service workers, downloads and off-policy hosts
are excluded. Byte/RSS guards observe delivery and are not hard socket/heap
limits; request/page/result bounds and the parent deadline remain independent.
"""
from __future__ import annotations

import asyncio
import math
import os
import re
import time
from urllib.parse import urlsplit, unquote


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
            if proxy:
                p = urlsplit(proxy)
                if p.scheme not in ('http', 'https') or not p.hostname:
                    raise BrowserFailure('configuration_error', 'Browser requires an HTTP(S) proxy or CONNECT relay')
                options['proxy'] = {'server':f'{p.scheme}://{p.hostname}:{p.port or 80}'}
                # Auth is handled on our CDP session below, scoped to a Proxy
                # challenge. Playwright's generic HTTP credentials can also
                # answer origin challenges, which must not receive this secret.
            self.context = await self.browser.new_context(**options)
            # Workers and websockets are unsupported search channels. The
            # original init-script policy is complemented by paused descendant
            # targets below; neither replaces the host's network isolation.
            await self.context.add_init_script("""for (const name of ['Worker','SharedWorker','WebSocket']) {
                Object.defineProperty(globalThis,name,{value:class {constructor(){throw new DOMException('Disabled by search transport policy','NotSupportedError')}},configurable:false});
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
        from .worker_network import http_receipts, _State
        child = _State.child_requests
        await self.start(proxy, language)
        self.queries += 1
        page = await self.context.new_page()
        async def popup(p):
            await p.close()
        page.on('popup', popup)
        async def dialog(d):
            await d.dismiss()
        page.on('dialog', dialog)
        root_cdp = await self.context.new_cdp_session(page)
        main_frame = (await root_cdp.send('Page.getFrameTree'))['frameTree']['frame']['id']
        lock = asyncio.Semaphore(1)
        tasks = set()
        completions = set()
        active = {}
        closing = False
        failure = None
        metrics = {'requests':0, 'blocked':0, 'decoded_bytes':0, 'rss_peak_bytes':0,
                   'context_query':self.queries, 'browser_version':self.browser.version}
        main_status = None
        redirects = 0
        auth_attempts = set()
        proxy_parts = urlsplit(proxy) if proxy else None

        def fail(status, reason):
            nonlocal failure
            if failure is None:
                failure = BrowserFailure(status, reason)

        from .browser_targets import BrowserTargets
        cdp = BrowserTargets(root_cdp, maximum=self.options['max_requests'], failed=fail)

        async def command(name, value):
            try:
                return await cdp.send(name, value)
            except Exception:
                return None

        async def close(network_id, *, code=None):
            item = active.get(network_id)
            if item is None or item.get('closing'):
                return
            item['closing'] = True
            receipt = {'host':item['host'], 'method':item['method'],
                       'http_status':code if code is not None else item['status'],
                       'bytes':item['bytes'], 'elapsed_s':time.monotonic()-item['started'],
                       'retry_after':item.get('retry_after')}
            if child is not None:
                child.local_closed(item.get('permit'))
                await asyncio.wrap_future(child.submit(child.drained()))
            self.send({'event':'http_close', 'receipt':receipt, **item['identity']})
            http_receipts.append(receipt)
            del active[network_id]
            item['retired'].set()
            lock.release()

        async def paused(event):
            nonlocal main_status, redirects
            request_id = event['requestId']
            network_id = event.get('networkId', request_id)
            request = event['request']
            p = urlsplit(request['url'])
            if 'responseStatusCode' in event or 'responseErrorReason' in event:
                item = active.get(network_id)
                if item:
                    item['status'] = event.get('responseStatusCode')
                    headers = {h['name'].lower():h['value'] for h in event.get('responseHeaders', [])}
                    item['retry_after'] = headers.get('retry-after')
                    if event.get('resourceType') == 'Document' and event.get('frameId') == main_frame:
                        main_status = item['status']
                    length = headers.get('content-length', '')
                    if length.isdigit() and int(length) > self.options['max_total_bytes']-metrics['decoded_bytes']:
                        fail('response_too_large', 'Browser response Content-Length exceeds remaining byte budget')
                    if item['status'] in (301,302,303,307,308):
                        redirects += 1
                        if redirects > self.config['max_redirects']:
                            fail('redirect_limit', 'Browser redirect budget exceeded')
                if failure:
                    await command('Fetch.failRequest', {'requestId':request_id, 'errorReason':'Aborted'})
                else:
                    await cdp.send('Fetch.continueResponse', {'requestId':request_id})
                return
            if (closing or failure or p.scheme not in ('http','https') or p.username or
                not any(p.hostname == h or (p.hostname or '').endswith('.'+h) for h in allowed_hosts) or
                event.get('resourceType') not in {'Document','Script','XHR','Fetch','Stylesheet'}):
                metrics['blocked'] += 1
                await command('Fetch.failRequest', {'requestId':request_id, 'errorReason':'BlockedByClient'})
                return
            # Chromium emits another Request-stage event with a NEW Fetch ID
            # and the SAME Network ID after CONNECT proxy authentication. It
            # is still the admitted exchange, not a second request waiting for
            # its own semaphore. Re-acquiring here deadlocks HTTPS navigation.
            if network_id in active and active[network_id].get('ending'):
                await active[network_id]['retired'].wait()
            if network_id in active:
                item = active[network_id]
                item['auth_restarts'] = item.get('auth_restarts', 0) + 1
                if item['auth_restarts'] > 1:
                    fail('authentication_error', 'Repeated proxy authentication restart')
                    await command('Fetch.failRequest', {'requestId':request_id, 'errorReason':'Aborted'})
                else:
                    metrics['auth_restarts'] = metrics.get('auth_restarts', 0) + 1
                    await command('Fetch.continueRequest', {'requestId':request_id})
                return
            if metrics['requests'] >= self.options['max_requests']:
                fail('request_budget', 'Browser subrequest budget exceeded')
                await command('Fetch.failRequest', {'requestId':request_id, 'errorReason':'Aborted'})
                return
            metrics['requests'] += 1  # reserve before waiting; pending tasks are bounded
            await lock.acquire()
            if closing or failure:
                lock.release()
                await command('Fetch.failRequest', {'requestId':request_id, 'errorReason':'Aborted'})
                return
            expected = {}
            admission = {'event':'http_open', 'host':p.hostname, 'method':request['method']}
            if self.config.get('execution_session') is not None:
                _State.http_sequence += 1
                expected = {'session':self.config['execution_session'], 'attempt':_State.http_sequence}
                admission.update(expected)
            policy = self.config.get('execution_policy')
            names = {'authorization', 'proxy-authorization', 'cookie'} | set((policy or {}).get('credential_headers', ()))
            headers = request.get('headers', {})
            if policy is not None:
                admission.update(origin=p._replace(path='', query='', fragment='').geturl(), path=p.path or '/',
                    credentials={k.lower():v for k,v in headers.items() if k.lower() in names},
                    other_auth=False, proxy=proxy, interface=None)
            self.send(admission)
            grant = await asyncio.to_thread(self.receive)
            if grant.get('event') != 'http_grant' or any(grant.get(k) != v for k,v in expected.items()):
                raise RuntimeError('Invalid browser HTTP admission')
            continuation = {'requestId':request_id}
            if policy is not None:
                approved = grant.get('route')
                if type(approved) is not dict or approved.get('proxy') != proxy:
                    raise RuntimeError('Browser actual proxy differs from its authenticated route')
                continuation['headers'] = [{'name':k,'value':v} for k,v in {
                    **{k:v for k,v in headers.items() if k.lower() not in names}, **approved['credentials']}.items()]
            selected = None if child is None else await asyncio.wrap_future(
                child.submit(child.prepare(grant.get('identity'), _State.deadline)))
            permit = None
            if selected is not None:
                while (permit := child.try_start(selected)) is None:
                    await asyncio.wrap_future(child.submit(child.ready(selected)))
            active[network_id] = {'host':p.hostname, 'method':request['method'], 'status':None,
                                  'bytes':0, 'started':time.monotonic(), 'permit':permit, 'identity':expected,
                                  'retired':asyncio.Event()}
            # This is the real Chromium send gate: no intervening control await.
            await cdp.send('Fetch.continueRequest', continuation)

        def schedule(event):
            # Avoid an unbounded task for rejected requests: terminate page load
            # once the finite pending window is consumed.
            if len(tasks) >= self.options['max_requests']*2+8:
                fail('request_budget', 'Browser pending-event budget exceeded')
                return
            task = asyncio.create_task(paused(event))
            tasks.add(task)
            def done(t):
                tasks.discard(t)
                if not t.cancelled() and t.exception():
                    fail('browser_error', 'Browser admission callback failed')
            task.add_done_callback(done)

        async def authenticate(event):
            # Enabling Fetch on our CDP session also makes it responsible for
            # authentication. Never send proxy credentials to an origin server.
            challenge = event['authChallenge']
            origin = urlsplit(challenge.get('origin', ''))
            key = event['requestId']
            match = (proxy_parts is not None and proxy_parts.username is not None
                     and challenge.get('source') == 'Proxy'
                     and origin.hostname == proxy_parts.hostname
                     and (origin.port or 80) == (proxy_parts.port or 80))
            if match and key not in auth_attempts and len(auth_attempts) < self.options['max_requests']:
                auth_attempts.add(key)
                response = {'response':'ProvideCredentials', 'username':unquote(proxy_parts.username),
                            'password':unquote(proxy_parts.password or '')}
            else:
                response = {'response':'CancelAuth'}
                fail('authentication_error', 'Proxy authentication failed' if challenge.get('source') == 'Proxy'
                     else 'Origin authentication is not configured')
            await command('Fetch.continueWithAuth', {'requestId':key, 'authChallengeResponse':response})

        def data(event):
            size = event.get('dataLength', 0)
            metrics['decoded_bytes'] += size
            if event['requestId'] in active:
                active[event['requestId']]['bytes'] += size
            if metrics['decoded_bytes'] > self.options['max_total_bytes']:
                fail('response_too_large', 'Browser observed decoded bytes exceeded budget')

        async def guard():
            import psutil
            parent = psutil.Process(os.getpid())
            while True:
                try:
                    rss = sum(p.memory_info().rss for p in [parent, *parent.children(recursive=True)] if p.is_running())
                    metrics['rss_peak_bytes'] = max(metrics['rss_peak_bytes'], rss)
                    if rss > self.options['max_rss_bytes']:
                        fail('resource_limit', 'Browser worker process-tree RSS exceeded budget')
                except psutil.NoSuchProcess:
                    pass
                if failure:
                    await page.close()
                    return
                await asyncio.sleep(.1)

        cdp.on('Fetch.requestPaused', schedule)
        cdp.on('Fetch.authRequired', authenticate)
        cdp.on('Network.dataReceived', data)
        async def finished(event):
            await close(event['requestId'])
        async def redirected(event):
            if 'redirectResponse' in event:
                await close(event['requestId'], code=event['redirectResponse']['status'])
        def completing(callback, event):
            # Keep the original response owner until its quota return and
            # domain close ACK have drained. Page.close alone proves neither.
            if event['requestId'] not in active or len(completions) >= 2:
                return
            active[event['requestId']]['ending'] = True
            task = asyncio.create_task(callback(event))
            completions.add(task)
            def done(value):
                completions.discard(value)
                if not value.cancelled() and value.exception():
                    fail('network_error', 'Browser response retirement is unconfirmed')
            task.add_done_callback(done)
            return task
        cdp.on('Network.requestWillBeSent', lambda event:
            completing(redirected, event) if 'redirectResponse' in event else None)
        cdp.on('Network.loadingFinished', lambda event: completing(finished, event))
        cdp.on('Network.loadingFailed', lambda event: completing(finished, event))
        await cdp.send('Network.enable', {'maxTotalBufferSize':1048576, 'maxResourceBufferSize':262144})
        await cdp.send('Network.setCacheDisabled', {'cacheDisabled':True})
        await cdp.send('Fetch.enable', {'handleAuthRequests':True, 'patterns':[{'urlPattern':'*','requestStage':'Request'},
                                                   {'urlPattern':'*','requestStage':'Response'}]})
        await cdp.start()
        watcher = asyncio.create_task(guard())
        value = None
        try:
            navigation = await page.goto(url, wait_until='domcontentloaded', timeout=self.config['timeout_s']*1000)
            if main_status is None and navigation is not None: main_status = navigation.status
            try:
                if main_status is not None and main_status < 400:
                    await page.wait_for_function(ready_script, timeout=self.options['ready_timeout_s']*1000)
            except Exception:
                if failure: raise failure
            content = await page.evaluate("max => {const s=document.documentElement.outerHTML; return new TextEncoder().encode(s).length<=max ? s : null}", self.config['max_bytes'])
            if content is None:
                raise BrowserFailure('response_too_large', 'Rendered DOM exceeds byte budget')
            value = {'html':content, 'url':page.url, 'status_code':main_status, 'metrics':metrics}
        except BrowserFailure as exc:
            exc.metrics = metrics
            raise
        except Exception as exc:
            if failure:
                failure.metrics = metrics
                raise failure
            code = re.search(r'net::[A-Z_]+', str(exc))
            reason = 'Browser navigation did not complete'+(': '+code.group(0) if code else '')
            raise BrowserFailure('network_error', reason, metrics) from None
        finally:
            closing = True
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            try:
                await page.close()
            finally:
                await cdp.close()
                for task in list(tasks): task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                if completions:
                    remaining = max(0., (_State.deadline or time.monotonic()) - time.monotonic())
                    _, pending = await asyncio.wait(completions, timeout=remaining)
                    for task in pending: task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
            if active:
                # No synthetic http_close/local_closed after a CDP failure or
                # mere page closure. The parent sees the outstanding exchange
                # and requires 08's whole-tree exit before retiring this child.
                raise BrowserFailure('network_error', 'Browser HTTP exit is unconfirmed', metrics)
        if failure: raise failure
        return value
