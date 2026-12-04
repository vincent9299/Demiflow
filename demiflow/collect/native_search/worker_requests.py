"""Actual child sender, multiplexed on the existing bounded search pipe.

One reader owns stdin. Domain code remains serial; its real transport thread
consumes the local permit immediately before curl/CDP sends. The original
SenderRequestControl serializes quota RPCs, including returns and cancellation.
No grant or physical identity is manufactured in this domain protocol.
"""
import asyncio
from dataclasses import replace
import queue
import threading
import time

from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    RequestIdentity, RequestShareWakeup, decode_request_bindings,
    decode_request_share_payload, decode_request_share_reply, encode_request_share_payload,
)
from demiflow.execution.contracts.worker_process import decode_child_process_reply
from demiflow.services.sender_requests import SenderRequestAccess, SenderRequestControl


class ChildRequests:
    """Keep one authenticated physical sender across serial search invocations."""

    def __init__(self, configuration, send, receive):
        self.loop = asyncio.get_running_loop()
        self.send, self.raw_receive = send, receive
        self.bounds = Bounds(**configuration['bounds'])
        reply = decode_child_process_reply(configuration['reply'], bounds=self.bounds)
        binding = reply['request_binding']
        if binding is None:
            raise DataflowError('FENCED', 'Child quota control has no authenticated binding')
        if binding['run_id'] != configuration['run_id']:
            raise DataflowError('FENCED', 'Child binding differs from its original run')
        self.sender, self.epoch = reply['sender_id'], binding['quota_epoch']
        self.session = reply['birth_digest']
        bindings = decode_request_bindings(configuration['bindings'], bounds=self.bounds)
        # Two data mailboxes and the sole RPC reply each occupy at most one
        # original control frame. Sender bookkeeping uses the remaining quarter.
        self.frame_limit = self.bounds.max_control_bytes // 4
        if self.frame_limit < 1024:
            raise DataflowError('BUDGET_EXCEEDED', 'Child control has no bounded pipe window')
        self.domain = queue.Queue(maxsize=1)
        self.commands = asyncio.Queue(maxsize=1)
        self.pending = None
        self.failure = None
        self.deadline = 0
        self.attached = False
        self.control = SenderRequestControl(self, configuration['run_id'], bindings,
            replace(self.bounds, max_control_bytes=self.frame_limit))
        self.access = SenderRequestAccess(self.check_active,
            lambda command: self.rpc('request_share_request', command),
            lambda command: self.rpc('request_share_return', command),
            lambda command: self.rpc('request_share_cancel', command))

    def request_share_sender(self):
        return self.sender, self.epoch

    def bind_request_share_receiver(self, receiver):
        self.reclaim = receiver

    def bind_request_share_wakeup(self, receiver):
        self.wakeup = receiver

    def check_active(self):
        if self.failure is not None:
            raise DataflowError('UNKNOWN_EFFECT', 'Child control pipe failed') from self.failure
        if time.monotonic() >= self.deadline:
            raise TimeoutError('Child HTTP deadline expired')

    def receive(self):
        value = self.domain.get()
        if isinstance(value, BaseException):
            raise value
        return value

    def rpc(self, kind, command):
        if self.pending is not None:
            raise DataflowError('FENCED', 'Child quota RPC is not serial')
        completed = threading.Event()
        pending = [command.operation_id, completed, None]
        self.pending = pending
        try:
            payload = encode_request_share_payload(command, bounds=replace(
                self.bounds, max_control_bytes=self.frame_limit))
            self.send({'event': 'share_command', 'session': self.session, 'kind': kind, 'payload': payload})
            # Cleanup remains possible after the HTTP deadline; physical exit
            # retains any unconfirmed holding if this same finite drain fails.
            if not completed.wait(max(0, self.deadline - time.monotonic()) + 5):
                raise TimeoutError('Child quota RPC did not settle')
            value = pending[2]
            if isinstance(value, BaseException):
                raise value
            if kind == 'request_share_request':
                return decode_request_share_reply(value, bounds=self.bounds)
            if value is not None:
                raise DataflowError('INVALID_CONTRACT', 'Child retirement RPC must return its empty ACK')
            return None
        finally:
            self.pending = None

    async def pump(self):
        """One bounded read, no polling and no per-notice tasks or mailboxes."""
        try:
            while True:
                message = await asyncio.to_thread(self.raw_receive)
                event = message.get('event')
                if event in ('share_reply', 'share_reclaim', 'share_wakeup'):
                    from demiflow.execution.contracts.recovery_contract import document
                    document(message, self.frame_limit)
                    expected = {'event', 'session', 'payload'} | ({'operation_id'} if event == 'share_reply' else set())
                    if set(message) != expected or message.get('session') != self.session:
                        raise DataflowError('FENCED', 'Child notice differs from its physical pipe')
                    if event == 'share_reply':
                        pending = self.pending
                        if pending is None or pending[0] != message.get('operation_id') or pending[1].is_set():
                            raise DataflowError('FENCED', 'Child quota reply has no original RPC')
                        pending[2] = message['payload']
                        pending[1].set()
                    elif event == 'share_reclaim':
                        self.reclaim(decode_request_share_payload('share_reclaim', message['payload'], bounds=self.bounds))
                    else:
                        self.wakeup(RequestShareWakeup(**message['payload']))
                elif 'op' in message:
                    self.commands.put_nowait(message)
                else:
                    self.domain.put_nowait(message)
        except BaseException as exc:
            self.failure = exc
            if self.pending is not None:
                self.pending[2] = exc
                self.pending[1].set()
            if self.domain.empty():
                self.domain.put_nowait(exc)
            if self.commands.empty():
                self.commands.put_nowait(exc)
            raise

    async def prepare(self, identity, deadline):
        self.deadline = deadline
        self.check_active()
        if identity is None:
            return None
        selected = RequestIdentity(**identity)
        route = selected, self.control.keys.matching(selected)
        if not route[1]:
            return None
        if self.attached:
            raise DataflowError('FENCED', 'Child HTTP exchanges overlap')
        self.control.attach()
        self.attached = True
        try:
            await self.control.wait_ready(self.access, route, deadline)
        except BaseException:
            await self.drained()
            raise
        return route

    def submit(self, coroutine):
        return asyncio.run_coroutine_threadsafe(coroutine, self.loop)

    async def ready(self, route):
        await self.control.wait_ready(self.access, route, self.deadline)

    def try_start(self, route):
        return None if route is None else self.control.try_start(self.access, route, self.deadline)

    def local_closed(self, permit):
        if permit is not None:
            self.control.local_closed(permit)

    async def drained(self):
        if self.attached:
            await self.control.detach()
            self.attached = False
