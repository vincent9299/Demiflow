"""Bounded CDP sessions for the original page and its renderer descendants.

Related frames start paused. Install the same Fetch/Network controls before
resuming them; unsupported targets remain paused until closed. This is a
renderer send gate, not a claim of host-wide network isolation.
"""
import asyncio
import inspect
import json


class BrowserTargets:
    def __init__(self, root, *, maximum, failed):
        self.root, self.maximum, self.failed = root, maximum, failed
        self.sessions = {}
        self.frames = {}
        self.networks = {}
        self.pending = {}
        self.callbacks = {}
        self.configuration = {}
        self.tasks = set()
        self.sequence = 0
        self.closed = False
        for method in ('Target.attachedToTarget', 'Target.detachedFromTarget',
                       'Target.receivedMessageFromTarget'):
            root.on(method, lambda event, method=method: self._event(None, method, event))

    def on(self, method, callback):
        self.callbacks[method] = callback
        self.root.on(method, lambda event: self._event(None, method, event))

    def _task(self, coroutine):
        if self.closed or len(self.tasks) >= 4 * self.maximum:
            coroutine.close()
            self.failed('request_budget', 'Browser target control window exceeded')
            return
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        def done(value):
            self.tasks.discard(value)
            if not value.cancelled() and value.exception():
                self.failed('browser_error', 'Browser target control is unconfirmed')
        task.add_done_callback(done)

    def _event(self, parent, method, event):
        if self.closed:
            return
        if method == 'Target.attachedToTarget':
            session = event['sessionId']
            if session in self.sessions or len(self.sessions) >= self.maximum:
                self.failed('request_budget', 'Browser target window exceeded')
                # Never detach/resume an unconfigured target on failure.
                return
            self.sessions[session] = parent
            self.frames[session] = event['targetInfo']['targetId']
            self._task(self._attached(session, event))
        elif method == 'Target.detachedFromTarget':
            session = event['sessionId']
            self.sessions.pop(session, None)
            self.frames.pop(session, None)
            for (owner, _), future in tuple(self.pending.items()):
                if owner == session and not future.done():
                    future.set_exception(RuntimeError('Browser target detached before control reply'))
        elif method == 'Target.receivedMessageFromTarget':
            session = event['sessionId']
            if session not in self.sessions or self.sessions[session] != parent:
                return
            message = json.loads(event['message'])
            if 'id' in message:
                future = self.pending.get((session, message['id']))
                if future is not None and not future.done():
                    if 'error' in message:
                        future.set_exception(RuntimeError('Browser target rejected control command'))
                    else:
                        future.set_result(message.get('result', {}))
            else:
                self._event(session, message['method'], message.get('params', {}))
        elif method in self.callbacks:
            # Fetch ids belong to their exact session. A navigation's Network
            # events can transfer from the parent to the new out-of-process
            # frame after response headers. Correlate that transfer by the
            # original frame id, not by an arbitrary equal request string.
            value = dict(event)
            network_field = ('networkId' if method.startswith('Fetch.') else
                             'requestId' if method.startswith('Network.') else None)
            if network_field is not None and network_field in value:
                raw = value[network_field]
                lookup = (parent, raw)
                frame = value.get('frameId', self.frames.get(parent))
                if lookup not in self.networks:
                    if len(self.networks) >= 4 * self.maximum:
                        self.failed('request_budget', 'Browser network identity window exceeded')
                        return
                    self.networks[lookup] = (frame, raw)
                value[network_field] = self.networks[lookup]
            if parent is not None and method.startswith('Fetch.') and 'requestId' in value:
                value['requestId'] = (parent, value['requestId'])
            result = self.callbacks[method](value)
            if inspect.iscoroutine(result):
                self._task(result)
            return result

    async def _send(self, session, method, parameters):
        if session is None:
            return await self.root.send(method, parameters)
        if self.closed or session not in self.sessions or len(self.pending) >= 4 * self.maximum:
            raise RuntimeError('Browser target command has no bounded live session')
        self.sequence += 1
        key = (session, self.sequence)
        future = asyncio.get_running_loop().create_future()
        self.pending[key] = future
        try:
            await self._send(self.sessions[session], 'Target.sendMessageToTarget', {
                'sessionId': session, 'message': json.dumps({
                    'id': key[1], 'method': method, 'params': parameters})})
            return await future
        finally:
            self.pending.pop(key, None)
            if not future.done():
                future.cancel()

    async def _attached(self, session, event):
        target = event['targetInfo']
        if target['type'] != 'iframe' or not event['waitingForDebugger']:
            await self.root.send('Target.closeTarget', {'targetId': target['targetId']})
            self.failed('browser_error', 'Browser target could not acquire controlled execution')
            return
        for method, parameters in self.configuration.items():
            await self._send(session, method, parameters)
        await self._send(session, 'Target.setAutoAttach', self.auto_attach)
        await self._send(session, 'Runtime.runIfWaitingForDebugger', {})

    auto_attach = dict(autoAttach=True, waitForDebuggerOnStart=True, flatten=False)

    async def start(self):
        await self.root.send('Target.setAutoAttach', self.auto_attach)

    async def send(self, method, parameters=None):
        parameters = {} if parameters is None else parameters
        if method in ('Fetch.enable', 'Network.enable', 'Network.setCacheDisabled'):
            self.configuration[method] = parameters
        request = parameters.get('requestId')
        if type(request) is tuple:
            session, request = request
            return await self._send(session, method, {**parameters, 'requestId': request})
        return await self.root.send(method, parameters)

    async def close(self):
        # Called after actual page closure. This only drains control tasks;
        # it does not manufacture Network.loadingFinished or refund permits.
        self.closed = True
        for task in tuple(self.tasks):
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for future in self.pending.values():
            if not future.done():
                future.cancel()
