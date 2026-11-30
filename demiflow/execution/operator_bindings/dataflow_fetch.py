"""Unstarted download declarations and the ordinary bound worker adapter."""
import asyncio
from dataclasses import dataclass
import hashlib
import time

from demiflow.collect.raw_contract import FetchPolicy, fetch_policy, integer, request, wire_quantum
from demiflow.execution.contracts.dataflow import (
    MaterialOutput, NativeJournalCommand, resource_budget_operation_id, resource_budget_scope,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identifier, identity
from demiflow.objects import ObjectRef


@dataclass(frozen=True)
class FetchDeclaration:
    request_field: str
    output: str
    policy: FetchPolicy
    concurrency: int

    def __post_init__(self):
        identifier(self.request_field)
        identifier(self.output)
        if self.request_field == self.output:
            raise ValueError('Download input and output fields must differ')
        integer(self.concurrency, 'concurrency', 1, 64)
        object.__setattr__(self, 'policy', fetch_policy(self.policy))

    def budget_projection(self, bounds):
        policy = self.policy
        maximum = min(policy.max_object_bytes, bounds.max_spill_bytes)
        return {'declaration_digest': identity(['ordinary-fetch-v1', self.request_field,
                    self.output, policy.declaration(), self.concurrency]),
                'max_object_bytes': maximum, 'max_attempts': policy.max_attempts,
                'redirects': policy.redirects, 'total_timeout_s': policy.total_timeout_s,
                'max_transfer_bytes': maximum + 65537 + wire_quantum(maximum, policy.redirects)}


class FetchFactory:
    def __new__(cls, declaration):
        return FetchCall(declaration)


class _TransferBudget:
    def __init__(self, send, *, action, occurrence, record, digest):
        self.send, self.action, self.occurrence = send, action, occurrence
        self.record, self.digest = record, digest
        self.scope = resource_budget_scope(action, occurrence, record, digest)
        self.sequence = 0
        self.unknown = None

    def phase(self, step, **options):
        if self.unknown is not None:
            raise self.unknown
        sequence = self.sequence + 1
        command = NativeJournalCommand(
            resource_budget_operation_id(self.action, self.occurrence, self.scope, step, sequence),
            'resource_budget', self.action, self.occurrence, self.scope, None, None, None,
            {'step': step, 'scope_id': self.scope, 'sequence': sequence, **options})
        try:
            reply = self.send(command)
        except DataflowError as exc:
            if exc.code == 'UNKNOWN_EFFECT':
                self.unknown = exc
            raise
        if reply.operation_id != command.operation_id:
            raise DataflowError('UNKNOWN_EFFECT', 'Transfer received another control operation')
        self.sequence = sequence
        return reply.value

    def open(self):
        return self.phase('open', record_id=self.record, declaration_digest=self.digest)

    def extend(self, attempt, expected_grant, granted, requests):
        return self.phase('extend', attempt=attempt, expected_grant=expected_grant,
                          bytes=granted, requests=requests)['grant_no']

    def finish_attempt(self, attempt, used):
        return self.phase('finish', attempt=attempt, used_bytes=used)


class _Writer:
    def __init__(self, scratch, maximum):
        self.scratch, self.maximum = scratch, maximum
        self.size, self.digest = 0, hashlib.sha256()

    def write(self, body):
        if self.size + len(body) > self.maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Download exceeds its verified writer bound')
        self.scratch.append(body)
        self.size += len(body)
        self.digest.update(body)


class FetchCall:
    def __init__(self, declaration):
        if type(declaration) is not FetchDeclaration:
            raise DataflowError('INVALID_CONTRACT', 'Invalid passive download declaration')
        self.declaration = declaration
        self.transfer = self.io = None

    def bind(self, services, occurrence, projection):
        if self.io is not None or dict(projection) != self.declaration.budget_projection(services.bounds):
            raise DataflowError('FENCED', 'Download adapter differs from its sealed work')
        self.store = services.store
        self.send = services.journal.native_request
        self.check_stop = services.check_stop
        self.action, self.occurrence = services.assignment.action_id, occurrence
        self.projection = dict(projection)

    async def astart(self):
        from demiflow.collect.raw_transport import Transfer
        from demiflow.services.blocking_io import BlockingIOPool
        concurrency = self.declaration.concurrency
        self.io = BlockingIOPool(concurrency, name='demiflow-download')
        self.transfer = Transfer(self.declaration.policy, concurrency, self.io)
        self.transfer.open()

    async def aclose(self):
        try:
            if self.transfer is not None:
                await self.transfer.aclose()
        finally:
            if self.io is not None:
                await self.io.aclose()
            self.transfer = self.io = None

    async def _open(self, budget, timeout):
        deadline = time.monotonic() + timeout
        while True:
            self.check_stop()
            try:
                await self.io.run(budget.open)
                return
            except DataflowError as exc:
                if exc.code != 'CAPACITY_PENDING' or time.monotonic() >= deadline:
                    raise
            await asyncio.sleep(min(0.05, max(0, deadline - time.monotonic())))

    async def __call__(self, row):
        from demiflow.collect.raw_transport import Outcome
        from demiflow.execution.worker.row_scope import current_row_scope

        declaration = self.declaration
        policy = declaration.policy
        if type(row) is not dict or declaration.output in row:
            raise ValueError('Download requires a record with an unused output field')
        value = row[declaration.request_field]
        incoming = request({'uri': value} if type(value) is str else value)
        document(incoming, policy.max_request_bytes)
        scope = current_row_scope()
        if scope is None:
            raise DataflowError('FENCED', 'Download lacks an authenticated invocation')
        bound = self.projection['max_object_bytes']
        if incoming.get('expected_size', 0) > bound:
            return self._result(row, status='error', reason='object_too_large')
        budget = _TransferBudget(self.send, action=self.action, occurrence=self.occurrence,
                                 record=scope.occurrence, digest=self.projection['declaration_digest'])
        await self._open(budget, min(30, policy.total_timeout_s))
        error = None
        for number in range(1, policy.max_attempts + 1):
            self.check_stop()
            started = time.monotonic()
            attempt = await self.io.run(budget.phase, 'start', expected_attempt=number)
            deadline = started + min(policy.attempt_timeout_s, attempt['remaining_ms'] / 1000)
            maximum = min(bound, incoming.get('expected_size', bound), attempt['storage_bytes'])
            scratch = self.store.scratch(max_bytes=max(1, maximum), max_io_bytes=policy.chunk_bytes,
                                         stage_id=attempt['stage_id'])
            writer = _Writer(scratch, maximum)
            await self.io.run(scratch.__enter__)
            promoted = None
            try:
                try:
                    async with asyncio.timeout_at(deadline):
                        source = await self.transfer.attempt(incoming, writer, budget, number,
                                                             require_proven_drain=True)
                except Outcome as exc:
                    error = exc
                else:
                    promoted = await self.io.run(scratch.promote, digest=writer.digest.hexdigest(),
                                                 media_type='application/octet-stream')
            finally:
                await self.io.run(scratch.__exit__, None, None, None)
                await self.io.run(budget.phase, 'release_storage', attempt=number, stage_id=attempt['stage_id'])
            if promoted is not None:
                ref = ObjectRef(self.store.object_uri(promoted), promoted.digest)
                totals = await self.io.run(budget.phase, 'totals')
                return self._result(row, status='ok', material=promoted, raw_ref=ref.to_dict(), source=source,
                                    size_bytes=promoted.size_bytes, **totals)
            if not error.retryable or number == policy.max_attempts:
                break
            delay = max(error.retry_after, min(policy.backoff_cap_s, policy.backoff_initial_s * 2**(number-1)))
            if delay >= started + attempt['remaining_ms'] / 1000 - time.monotonic():
                break
            await asyncio.sleep(delay)
        totals = await self.io.run(budget.phase, 'totals')
        return self._result(row, status='error', reason=error.reason, partial_bytes=error.partial, **totals)

    def _result(self, row, *, status, material=None, **facts):
        result = {'status': status, 'raw_ref': None, **facts}
        document(result, self.declaration.policy.max_receipt_bytes)
        return MaterialOutput({**row, self.declaration.output: result},
                              () if material is None else (material,))
