"""Domain IPC relay; 09 authenticates, and the actual child owns all permits."""
import asyncio
from collections import deque
from dataclasses import asdict
import threading

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    decode_request_share_payload, encode_request_share_reply, request_control_value,
)
from demiflow.execution.contracts.worker_process import encode_child_process_reply
from demiflow.execution.contracts.record_codec import json_copy_workspace


class SearchChildRequests:
    """One bounded notification route for one 08-authenticated physical child."""

    def __init__(self, worker, effects):
        self.worker, self.effects = worker, effects
        self.intent = worker.process.birth.intent_id
        self.loop = asyncio.get_running_loop()
        self._lock = threading.Lock()
        self._notices = deque()
        self._notice_bytes = 0
        self._changed = asyncio.Event()
        self.failure = None
        self.task = None
        self.configuration = None

    async def bind(self, effects):
        with self._lock:
            if effects is not self.effects:
                effects.retain_protocol_notices(self, self._notice_bytes)
                self.effects.retain_protocol_notices(self, 0)
                self.effects = effects
        reply = await effects.io.run(effects.journal.bind_child_request_scope,
            intent_id=self.intent, occurrence_id=effects.occurrence)
        reply = encode_child_process_reply(reply, bounds=effects.services.bounds)
        if reply['intent_id'] != self.intent or reply['birth_digest'] != self.worker.execution_session:
            raise DataflowError('FENCED', 'Child binding differs from its guarded pipe')
        if reply['request_binding'] is None:
            if effects.route is not None and effects.route.keys.limits:
                raise DataflowError('FENCED', 'Quota-limited child has no original binding')
            return None
        if self.configuration is None:
            effects.journal.bind_request_share_receiver(
                lambda notice: self.notice('share_reclaim', notice), child_intent_id=self.intent)
            effects.journal.bind_request_share_wakeup(
                lambda notice: self.notice('share_wakeup', notice), child_intent_id=self.intent)
            self.configuration = dict(reply=reply, run_id=effects.run_id,
                bindings=request_control_value(effects.request_bindings), bounds=asdict(effects.services.bounds))
            self.task = effects.create_task(self._deliver())
        elif (reply['sender_id'] != self.configuration['reply']['sender_id']
              or request_control_value(effects.request_bindings) != self.configuration['bindings']):
            raise DataflowError('FENCED', 'Reused child changed its physical sender or frozen quota declarations')
        return self.configuration

    def notice(self, event, value):
        message = dict(event=event, session=self.worker.execution_session, payload=request_control_value(value))
        size = json_copy_workspace(message)
        with self._lock:
            bounds = self.effects.services.bounds
            if len(self._notices) >= bounds.max_pending_events or self._notice_bytes + size > bounds.max_control_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Child notices exceed the original control window')
            self.effects.retain_protocol_notices(self, self._notice_bytes + size)
            self._notices.append((message, size))
            self._notice_bytes += size
            if len(self._notices) == 1:
                self.loop.call_soon_threadsafe(self._changed.set)

    async def _deliver(self):
        try:
            while True:
                await self._changed.wait()
                with self._lock:
                    message, size = self._notices[0]
                await self.worker.send(message)
                with self._lock:
                    self._notices.popleft()
                    self._notice_bytes -= size
                    self.effects.retain_protocol_notices(self, self._notice_bytes)
                    if not self._notices:
                        self._changed.clear()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self.failure = exc

    async def dispatch(self, message, attempt):
        if self.failure is not None:
            raise self.failure
        if (set(message) != {'event', 'session', 'kind', 'payload'}
                or message['session'] != self.worker.execution_session or self.configuration is None):
            raise DataflowError('FENCED', 'Child quota command has no original physical pipe')
        kind = message['kind']
        command = decode_request_share_payload(kind, message['payload'], bounds=self.effects.services.bounds)
        journal = self.effects.journal
        if kind == 'request_share_request':
            if attempt is None or attempt.selected is None or command.identity != attempt.selected[0]:
                raise DataflowError('FENCED', 'Child quota request differs from its selected actual route')
            value = await self.effects.io.run(journal.request_quota_shares,
                self.effects.occurrence, command, child_intent_id=self.intent)
            value = encode_request_share_reply(value, bounds=self.effects.services.bounds)
        elif kind == 'request_share_return':
            value = await self.effects.io.run(journal.return_quota_shares, command, child_intent_id=self.intent)
        elif kind == 'request_share_cancel':
            value = await self.effects.io.run(journal.cancel_quota_wait, command, child_intent_id=self.intent)
        else:
            raise DataflowError('INVALID_CONTRACT', 'Child pipe accepts only original quota commands')
        await self.worker.send(dict(event='share_reply', session=self.worker.execution_session,
            operation_id=command.operation_id, payload=value))

    async def closed(self):
        """Drop the route only after 08 confirms the actual child tree exit."""
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        with self._lock:
            self._notices.clear()
            self._notice_bytes = 0
            self.effects.retain_protocol_notices(self, 0)
