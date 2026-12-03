"""The ordinary bound worker adapter for destination-free downloads."""
import asyncio
from functools import partial
from datetime import datetime, timezone
import hashlib
import time

from demiflow.collect.fetch_declaration import FetchDeclaration
from demiflow.collect.raw_contract import request, validate_result
from demiflow.execution.contracts.dataflow import (
    ArtifactRef, MaterialOutput, NativeJournalCommand, resource_budget_operation_id, resource_budget_scope,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.objects import ObjectRef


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
        self.transfer = self.io = self.route = None
        self._closing = False
        self._close_task = None
        self._route_attached = False

    def bind(self, services, occurrence, projection, *, request_policy_ref):
        if (self._closing or self.io is not None or dict(projection) != self.declaration.budget_projection(services.bounds)
                or request_policy_ref != self.declaration.request_policy_ref):
            raise DataflowError('FENCED', 'Download adapter differs from its sealed work')
        self.store = services.store
        self.bounds = services.bounds
        self.journal = services.journal
        self._request_bindings, self._request_control = services.request_bindings, services.request_control
        self._run_id = services.assignment.run_id
        self.send = services.journal.native_request
        self.check_stop = services.check_stop
        self.action, self.occurrence = services.assignment.action_id, occurrence
        self.projection = dict(projection)

    async def astart(self):
        if self._closing:
            raise DataflowError('CANCELLED', 'Download owner is closing')
        from demiflow.services.blocking_io import BlockingIOPool
        concurrency = self.declaration.concurrency
        self.io = BlockingIOPool(concurrency, name='demiflow-download')
        self._setup = asyncio.Lock()
        # Connection maintenance belongs to the operator lifetime. Creating it
        # in a row callback would make that callback wait for its own transport
        # to close before it could return the downloaded result.
        await self._open_transfer()

    async def _open_transfer(self):
        from demiflow.collect.raw_transport import Transfer

        async with self._setup:
            if self.transfer is not None:
                return
            ref = self.declaration.request_policy_ref
            route = None
            if ref is not None:
                from demiflow.collect.fetch_request_route import RequestRoute
                from demiflow.services.sender_requests import SenderRequestAccess

                journal, occurrence, check_stop = self.journal, self.occurrence, self.check_stop

                def check_active():
                    check_stop()
                    journal.check_request_share_work(occurrence, ref)

                check_active()
                from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
                keys = RequestQuotaKeys(self._run_id, self._request_bindings)
                control = self._request_control
                access = SenderRequestAccess(check_active, partial(journal.request_quota_shares, occurrence),
                                             journal.return_quota_shares, lambda command: journal.cancel_quota_wait(command))
                route = RequestRoute(control, access, ref, self.declaration.policy, keys=keys)
            transfer = Transfer(self.declaration.policy, self.declaration.concurrency, self.io)
            self.transfer, self.route = transfer, route
            try:
                transfer.open(request_route=route)
                if route is not None and route.control is not None:
                    route.control.attach()
                    self._route_attached = True
            except BaseException:
                self._closing = True
                raise

    async def aclose(self):
        self._closing = True
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close_owned())
        task, cancelled = self._close_task, None
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError as error:
                cancelled = error
            except BaseException:
                break
        try:
            task.result()
        except BaseException:
            if self._close_task is task:
                self._close_task = None
            raise
        if cancelled is not None:
            raise cancelled

    async def _close_owned(self):
        # Until transport close is confirmed it still owns the request route
        # and may need its original I/O pool. Do not detach or discard either.
        if self.transfer is not None:
            await self.transfer.aclose()
            self.transfer = None
        errors = []
        if self.route is not None:
            try:
                if self._route_attached:
                    await self.route.control.detach()
            except BaseException as error:
                errors.append(error)
            else:
                self.route = None
                self._route_attached = False
        if self.io is not None:
            try:
                await self.io.aclose()
            except BaseException as error:
                errors.append(error)
            else:
                self.io = None
        if errors:
            raise BaseExceptionGroup('Download cleanup failed', errors)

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

        if self._closing:
            raise DataflowError('CANCELLED', 'Download owner is closing')

        declaration = self.declaration
        policy = declaration.policy
        if type(row) is not dict or declaration.output in row:
            raise ValueError('Download requires a record with an unused output field')
        value = row[declaration.request_field]
        scope = current_row_scope()
        if scope is None:
            raise DataflowError('FENCED', 'Download lacks an authenticated invocation')
        if value is None:
            return MaterialOutput({**row, declaration.output: None})
        # A business locator is only a selector into the original authenticated
        # Record dependencies. It cannot introduce another file or store domain.
        if type(value) is ObjectRef or type(value) is dict and 'sha256' in value:
            return await self._existing(row, value, scope.material_refs)
        incoming = request({'uri': value} if type(value) is str else value)
        document(incoming, policy.max_request_bytes)
        bound = self.projection['max_object_bytes']
        if incoming.get('expected_size', 0) > bound:
            return self._result(row, status='error', reason='object_too_large',
                source={'uri': incoming['uri']}, checks=self._checks(incoming, verified=False))
        await self._open_transfer()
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
                            require_proven_drain=True, deadline=deadline)
                except Outcome as exc:
                    error = exc
                else:
                    promoted = await self.io.run(scratch.promote, digest=writer.digest.hexdigest(),
                                                 media_type='application/octet-stream')
            finally:
                await self.io.run(scratch.__exit__, None, None, None)
                await self.io.run(budget.phase, 'release_storage', attempt=number, stage_id=attempt['stage_id'])
            if promoted is not None:
                totals = await self.io.run(budget.phase, 'totals')
                return await self._success(row, promoted, source=source,
                    checks=self._checks(incoming, verified=True), **totals)
            if not error.retryable or number == policy.max_attempts:
                break
            delay = max(error.retry_after, min(policy.backoff_cap_s, policy.backoff_initial_s * 2**(number-1)))
            if delay >= started + attempt['remaining_ms'] / 1000 - time.monotonic():
                break
            await asyncio.sleep(delay)
        totals = await self.io.run(budget.phase, 'totals')
        return self._result(row, status='error', reason=error.reason, partial_bytes=error.partial,
            source={'uri': incoming['uri']}, checks=self._checks(incoming, verified=False), **totals)

    async def _existing(self, row, value, materials):
        if type(value) is dict:
            if set(value) != {'uri', 'sha256'}:
                raise DataflowError('INVALID_CONTRACT', 'Existing content requires the closed object reference')
            value = ObjectRef(**value)
        document(value.to_dict(), self.declaration.policy.max_request_bytes)
        material = None
        for ref in materials:
            if type(ref) is ArtifactRef and ref.digest == value.sha256 and self.store.object_uri(ref) == value.uri:
                material = ref
                break
        if material is None:
            if self.declaration.policy.local is not None:
                return await self._local(row, value)
            raise DataflowError('FENCED', 'Content reference is not an authenticated input material')
        if material.size_bytes > self.projection['max_object_bytes']:
            return self._result(row, status='error', reason='object_too_large',
                source={'uri': value.uri}, checks=self._checks({'expected_sha256': value.sha256}, verified=False))
        if self.declaration.layout == 'reference':
            await self.io.run(self._verify_material, material)
        return await self._success(row, material, source={'uri': value.uri}, attempts=0, http_requests=0,
            checks=self._checks({'expected_sha256': value.sha256}, verified=True))

    async def _local(self, row, value):
        from demiflow.objects import local_object_uri
        local = self.declaration.policy.local
        try:
            uri = local_object_uri(value.to_dict(), root=local.root,
                                   relocations=local.relocations, layout=local.path_layout)
            material = await self.io.run(self._copy_local, uri, value.sha256)
        except (OSError, ValueError, TypeError, KeyError) as error:
            return self._result(row, status='error', reason='invalid_local_object',
                detail=str(error)[:240], attempts=0, http_requests=0, source={'uri': value.uri},
                checks=self._checks({'expected_sha256': value.sha256}, verified=False))
        return await self._success(row, material,
            source={'uri': value.uri, 'resolved_uri': uri}, attempts=0, http_requests=0,
            checks=self._checks({'expected_sha256': value.sha256}, verified=True))

    def _copy_local(self, uri, digest):
        from demiflow.objects import iter_local_object
        bound = self.projection['max_object_bytes']
        # The source is one current file plus directory-walk headroom, charged
        # beside the existing artifact writer's own descriptor accounting.
        with self.store.file_slots(2):
            chunks = iter_local_object(uri, digest, root=self.declaration.policy.local.root,
                max_bytes=bound, chunk_bytes=min(self.declaration.policy.chunk_bytes,
                                               self.bounds.max_row_bytes), check_stop=self.check_stop)
            try:
                return self.store.put(chunks, max_bytes=bound, media_type='application/octet-stream')
            finally:
                chunks.close()

    def _verify_material(self, ref):
        chunks = self.store.read(ref, max_bytes=max(1, self.projection['max_object_bytes']),
                                 chunk_bytes=min(self.declaration.policy.chunk_bytes, self.bounds.max_row_bytes))
        try:
            for chunk in chunks:
                self.check_stop()
                del chunk
        finally:
            chunks.close()

    async def _success(self, row, ref, **facts):
        if self.declaration.layout == 'reference':
            return self._result(row, status='ok', material=ref,
                                raw_ref=ObjectRef(self.store.object_uri(ref), ref.digest).to_dict(),
                                size_bytes=ref.size_bytes,
                                storage_domain={'kind': 'run_artifact', 'store_id': ref.store_id}, **facts)
        output = self._receipt(status='ok', size_bytes=ref.size_bytes, **facts)
        output['body'] = b''
        body = await self.io.run(self._read_body, ref, {**row, self.declaration.output: output})
        output['body'] = body
        return self._pack_result(row, output, ref=ref)

    def _read_body(self, ref, result):
        from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes, row_bytes

        self.check_stop()
        # The ordinary codec represents bytes as base64. Size the complete row
        # with an empty body first, before allocating or reading the full value.
        base = row_bytes(result, max_bytes=self.bounds.max_row_bytes)
        encoded = base + 4 * ((ref.size_bytes + 2) // 3)
        if encoded > self.bounds.max_row_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Download bytes exceed the encoded output row bound')
        # read_into fills this buffer through bounded memoryviews and closes its
        # reader before bytes() copies it. Include both buffers and fixed reader
        # metadata; no join of chunks or unbounded read is permitted.
        admit_workspace(2 * ref.size_bytes + 4096, self.bounds, retained=metadata_bytes(result))
        body = bytearray(ref.size_bytes)
        self.store.read_into(ref, body)
        self.check_stop()
        return bytes(body)

    @staticmethod
    def _checks(incoming, *, verified):
        size, digest = incoming.get('expected_size'), incoming.get('expected_sha256')
        return dict(expected_size=size, expected_sha256=digest,
                    size_verified=verified and size is not None,
                    sha256_verified=verified and digest is not None)

    def _receipt(self, *, status, **facts):
        result = dict(status=status, terminal=True, raw_ref=None, size_bytes=None, partial_bytes=0,
            reason=None, detail=None, checks=self._checks({}, verified=False),
            attempts=0, http_requests=0, retrieved_at=datetime.now(timezone.utc).isoformat(),
            storage_domain=None)
        result.update(facts)
        # Source is produced by the original transport/verified reader. Private
        # transport digest scratch never belongs to the public source receipt.
        if type(result.get('source')) is dict:
            result['source'] = {key: value for key, value in result['source'].items() if key != '_sha256'}
        document(result, self.declaration.policy.max_receipt_bytes)
        if self.declaration.layout == 'bytes':
            result['body'] = None
        return result

    def _pack_result(self, row, result, *, ref=None, material=None):
        fact = (None if ref is None else dict(uri=self.store.object_uri(ref), sha256=ref.digest,
                                             bytes=ref.size_bytes, store_id=ref.store_id))
        validate_result(result, fact, result['storage_domain'], protocol=self.declaration.result_protocol,
                        layout=self.declaration.layout, maximum=self.declaration.policy.max_receipt_bytes)
        return MaterialOutput({**row, self.declaration.output: result},
                              () if material is None else (material,))

    def _result(self, row, *, status, material=None, **facts):
        return self._pack_result(row, self._receipt(status=status, **facts), ref=material, material=material)
