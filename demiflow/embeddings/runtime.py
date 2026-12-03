"""Action-owned batched HTTP inference, journals, admission and bounded I/O."""
import asyncio
from dataclasses import replace
from datetime import datetime, timezone
import json
import os

from demiflow.services.request_limits import RequestGate, drain_on_service_stop
from demiflow.services.blocking_io import BlockingIOPool
from demiflow.operator_llm.errors import PromptBudgetExceededError
from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal
from demiflow.operator_llm.stream_recovery import native_request_budget
from demiflow.services.contracts import validate_service, service_request_slot
from .model import EmbeddingModel
from .payload import EmbeddingProtocolError, _prepared_range, prepare, prepare_batches, response_record, vectors


# Compatibility for callers that imported the former internal validator.
from .config import embedding_options as runtime_options


from demiflow.operator_llm.journal import records_enabled
from demiflow.operator_llm.response_records import record_response, record_failure, drain_records


class EmbeddingActor:
    def __init__(self, *, model, inputs, output, call_output, error_output,
                 concurrency, label, options, max_requests, service, request_gate):
        if not isinstance(model, EmbeddingModel):
            raise TypeError('model must be EmbeddingModel')
        if (not isinstance(inputs, dict) or len(inputs) != 1 or
                next(iter(inputs)) not in {'image', 'text', 'document'} or
                any(not isinstance(v, str) or not v for v in inputs.values())):
            raise ValueError('inputs must map exactly one of image/text/document to a row column')
        if 'image' in inputs and model.input_format != 'chat':
            raise ValueError('Image embeddings require input_format=chat')
        destinations = [v for v in (output, call_output, error_output) if v is not None]
        if (not output or any(not isinstance(v, str) or not v for v in destinations)
                or len(set(destinations)) != len(destinations)):
            raise ValueError('Embedding output columns must be nonempty and distinct')
        if max_requests is not None and (type(max_requests) is not int or max_requests < 1):
            raise ValueError('max_requests must be a positive integer or None')
        validate_service(service)
        if request_gate is not None and not isinstance(request_gate, RequestGate):
            raise TypeError('request_gate must be RequestGate or AdaptiveRequestGate')
        self.model = replace(model)  # Copy nested declaration mappings at plan time.
        self.inputs, self.output = dict(inputs), output
        self.call_output, self.error_output = call_output, error_output
        self.concurrency, self.label = concurrency, label or 'map_embeddings'
        self.options, self.max_requests = runtime_options(options), max_requests
        self.service = service
        if service is not None:
            from demiflow.services.http import ManagedHTTPService
            from demiflow.services.vllm import VLLMService
            from demiflow.services.declaration import validate_endpoint
            if type(service) in (ManagedHTTPService, VLLMService):
                declaration = service.declaration(self.model) if type(service) is VLLMService else service
                validate_endpoint(declaration, self.model)
            else:
                service.bind(self.model)  # Explicit standalone service API only.
        self.request_gate = request_gate if request_gate is not None else RequestGate(concurrency)
        self._diagnostics = None
        self._request_sender = None
        self._runtime = self  # StreamResources' shared native-model observation protocol.
        self._started = False
        self._pool = self._prepare_pool = self._client = self._owner = self._journal = None
        self._response_pool = None
        self._document_reader = None
        self._native_recovery = None
        self._journal_binding = None
        self._close_task = None


    @property
    def cancel_drain_timeout_s(self):
        journal = self.options['sqlite_journal']
        if journal:
            return self.options['timeout_s'] + 3 * journal.get('timeout_s', 30) + 1
        if self._native_recovery is not None:
            return self.options['timeout_s'] + 3 * self._native_recovery.journal.timeout_s + 1
        return 0

    async def astart(self):
        import httpx
        if self._started:
            raise RuntimeError('Embedding node is already executing another action')
        if self._native_recovery is not None and not callable(getattr(self, '_create_service_task', None)):
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('INVALID_CONTRACT', 'Native embedding requires its original service task owner')
        self._started = True
        self._close_task = None
        if self._request_sender is not None:
            await self._request_sender.start()
            self.request_gate = self._request_sender.adaptive_gate() or self.request_gate
        if 'document' in self.inputs:
            from .documents import DocumentInputReader
            self._document_reader = DocumentInputReader(self.options)
        self._calls, self._locks = 0, {}
        self._pool = BlockingIOPool(self.options['io_workers'], name='demiflow-embeddings-journal')
        self._prepare_pool = BlockingIOPool(self.options['prepare_workers'], name='demiflow-embeddings-prepare')
        self._response_pool = BlockingIOPool(self.options['response_workers'], name='demiflow-embeddings-response')
        self._request_slots = asyncio.Semaphore(self.concurrency)
        self._journal = (self._journal_binding if self._journal_binding is not None else
                         SQLitePromptJournal(max_requests=self.max_requests,
                          **self.options['sqlite_journal']) if self.options['sqlite_journal'] else None)
        self._owner = self.service.bind(self.model) if self.service is not None else None
        from demiflow.services.contracts import bind_service_tasks
        bind_service_tasks(self._owner, create_task=getattr(self, '_create_service_task', None))
        headers = {'Content-Type': 'application/json'}
        self._api_key = os.environ.get(self.model.api_key_env) if self.model.api_key_env else None
        if self._api_key:
            headers['Authorization'] = 'Bearer ' + self._api_key
        self._client = httpx.AsyncClient(headers=headers, trust_env=self.options['trust_env'],
            limits=httpx.Limits(max_connections=self.concurrency, max_keepalive_connections=self.concurrency,
                                keepalive_expiry=self.options['keepalive_expiry_s']),
            timeout=httpx.Timeout(connect=self.options['connect_timeout_s'], read=self.options['read_timeout_s'],
                                  write=self.options['write_timeout_s'], pool=self.options['pool_timeout_s']))
        if self._native_recovery is not None:
            self._native_recovery.bind_actor()

    async def _io(self, fn, *args, _prepare=False, _response=False, **kwargs):
        # The original pool admits before submission; no diagnostic phase clock.
        pool = self._prepare_pool if _prepare else self._response_pool if _response else self._pool
        return await pool.run(fn, *args, **kwargs)

    async def _http(self, encoded, *, deadline, elapsed=None):
        async with asyncio.timeout_at(deadline):
            return await self._read_http(encoded, deadline=deadline, elapsed=elapsed)

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _http_stream(self, encoded, *, deadline, elapsed=None):
        url = self.model.base_url.rstrip('/') + '/embeddings'
        if self._request_sender is None:
            from contextlib import nullcontext
            from demiflow.execution.operator_bindings.request_diagnostics import request_sample
            while True:
                await self.request_gate.wait_ready(deadline=deadline)
                slot = service_request_slot(self._owner) if self._owner is not None else nullcontext(None)
                async with slot as selection:
                    # A service member may have awaited. Recheck local capacity
                    # without holding its slot while waiting for another request.
                    async with self.request_gate.try_enter(deadline=deadline) as admitted:
                        if not admitted:
                            continue
                        endpoint = selection.endpoint.rstrip('/') + '/embeddings' if selection else url
                        with request_sample(self._diagnostics, elapsed=elapsed) as sample:
                            async with self._client.stream('POST', endpoint, content=encoded) as response:
                                sample.status(response.status_code)
                                yield response
                        return
        async with self._request_sender.stream(self._client, 'POST', url, content=encoded,
                timeout=self.options['timeout_s'], observations=self._diagnostics, sample_rows=1,
                gate=self.request_gate, elapsed=elapsed,
                request_context=self._request_sender.request_context(gate=self.request_gate, deadline=deadline),
                select=(lambda: service_request_slot(self._owner)) if self._owner is not None else None,
                rewrite=lambda selected: selected.endpoint.rstrip('/') + '/embeddings' if selected else url) as response:
            yield response

    async def _read_http(self, encoded, *, deadline=None, elapsed=None):
        deadline = asyncio.get_running_loop().time()+self.options['timeout_s'] if deadline is None else deadline
        async with self._http_stream(encoded, deadline=deadline, elapsed=elapsed) as response:
            content = bytearray()
            async for chunk in response.aiter_bytes(chunk_size=65536):
                if len(chunk) > self.options['max_response_bytes'] - len(content):
                    raise EmbeddingProtocolError('Embedding response exceeds max_response_bytes')
                content.extend(chunk)
            return response.status_code, bytes(content).decode('utf-8')

    async def _exchange(self, request, encoded, *, request_part=0):
        deadline = asyncio.get_running_loop().time() + self.options['timeout_s']
        async with asyncio.timeout_at(deadline):
            return await self._exchange_until(request, encoded, request_part=request_part, deadline=deadline)

    async def _exchange_until(self, request, encoded, *, request_part, deadline):
        journal = self._journal
        native = self._native_recovery
        if native is not None:
            request = native.scope_request(request, part=request_part)
        io = self._io
        if native is not None:
            await io(native.verify_request_membership, request)
        record = await io(journal.lookup, request) if records_enabled(journal) else None
        references = None
        reused = record is not None
        if record is None:
            if journal is not None and journal.read_only:
                raise LookupError('Embedding request missing from read-only journal: ' + request.request_key)
            if self.model.api_key_env and not self._api_key:
                raise ValueError('Missing embedding API key environment variable: ' + self.model.api_key_env)
            if native is not None:
                native.action.context.check_stop()
            if self._owner is not None:
                await self._owner.ensure_ready()
            if native is not None:
                native.action.context.check_stop()
            async with self._request_slots:
                if native is not None:
                    # The reservation covers reserve through fresh send/persist;
                    # the run journal applies it in the same savepoint as intent.
                    with native_request_budget(native.action.context, node_id=native.node_id,
                                               max_requests=self.max_requests) as reservation:
                        try:
                            reserved = await io(journal.reserve, request)
                        except PromptBudgetExceededError as error:
                            # The shared journal exposes Prompt's row-error
                            # vocabulary. Native Embedding historically raises
                            # an execution budget failure; preserve that API
                            # without changing the atomic reservation itself.
                            from demiflow.execution.contracts.recovery_contract import RecoveryContractError
                            raise RecoveryContractError('Execution budget exhausted: embedding requests') from error
                        if not reserved:
                            record = await io(journal.lookup, request)
                            reused = True
                        if record is None:
                            create_task = getattr(self, '_create_service_task', None)
                            if create_task is None:
                                from demiflow.execution.contracts.dataflow_errors import DataflowError
                                raise DataflowError('INVALID_CONTRACT', 'Native embedding requires its original service task owner')
                            task = create_task(self._fresh_exchange(request, encoded, deadline=deadline))
                            native.inflight[reservation] = task
                            try:
                                record, references = await drain_on_service_stop(task, enabled=True)
                            finally:
                                # Cooperative cancellation leaves admitted work
                                # registered until aclose drains and persists it.
                                if task.done():
                                    native.inflight.pop(reservation, None)
                elif journal is not None:
                    reserved = await io(journal.reserve, request)
                    if not reserved:
                        record = await io(journal.lookup, request)
                        reused = True
                    if record is None:
                        record, references = await drain_on_service_stop(
                            self._fresh_exchange(request, encoded, deadline=deadline), enabled=True)
                else:
                    if self.max_requests is not None and self._calls >= self.max_requests:
                        raise PromptBudgetExceededError('Embedding request budget exhausted')
                    self._calls += 1
                    record, references = await drain_on_service_stop(
                        self._fresh_exchange(request, encoded, deadline=deadline), enabled=False)
        call = None
        if self.call_output:
            call = {key: record[key] for key in ('computed_at', 'elapsed_s') if key in record}
            call.update(request_id=request.request_key, reused=reused)
            if records_enabled(journal):
                call.update(references if references is not None else await io(journal.references, request))
        if not 200 <= record['status_code'] < 300:
            import httpx
            response = httpx.Response(record['status_code'],
                request=httpx.Request('POST', self.model.base_url.rstrip('/') + '/embeddings'))
            response.raise_for_status()
        return record, call

    async def _fresh_exchange(self, request, encoded, *, deadline):
        from contextlib import ExitStack
        from demiflow.operator_llm.http_retry import retry_call
        attempt = 1
        with ExitStack() as budgets:
            while True:
                try:
                    return await self._fresh_exchange_once(request, encoded, deadline=deadline, attempt=attempt)
                except Exception as error:
                    retry = retry_call(request, error, self.options.get('http_error_retry'))
                    if retry is None:
                        raise
                    if retry.delay_s:
                        await asyncio.sleep(retry.delay_s)
                    native, journal = self._native_recovery, self._journal
                    # The first attempt has its caller's reservation. Every retry
                    # owns a new original admission; the live proof is consumed once.
                    budgets.close()
                    if native is not None:
                        budgets.enter_context(native_request_budget(native.action.context,
                            node_id=native.node_id, max_requests=self.max_requests))
                    if journal is not None:
                        reserved = await self._io(journal.reserve_http_retry, request,
                            expected_attempt=retry.expected_attempt, expected_status=retry.expected_status,
                            max_attempts=retry.max_attempts)
                        if not reserved:
                            record = await self._io(journal.lookup, request)
                            if record is None:
                                from demiflow.execution.contracts.dataflow_errors import DataflowError
                                raise DataflowError('UNKNOWN_EFFECT', 'HTTP retry admission has no confirmed response')
                            return record, None
                    else:
                        if self.max_requests is not None and self._calls >= self.max_requests:
                            raise PromptBudgetExceededError('Embedding request budget exhausted')
                        self._calls += 1
                    attempt += 1

    def _response_gate_result(self, status, attempt, elapsed):
        policy = self.options.get('http_error_retry')
        selected_retry = (policy is not None and status in policy['statuses']
                          and attempt <= policy['max_retries'])
        # An explicit finite HTTP retry overrides the default status-only fatal
        # classification, never the original gate's consecutive-failure limit.
        self.request_gate.result(success=200 <= status < 300,
            transient=selected_retry or status in {408, 429} or status >= 500,
            fatal=f'embedding_http_{status}' if status in {400, 401, 403, 404} and not selected_retry else '',
            elapsed_s=elapsed)

    async def _fresh_exchange_once(self, request, encoded, *, deadline, attempt):
        journal = self._journal
        retain = bool(self.call_output)
        from demiflow.services.adaptive_requests import AdaptiveRequestGate
        # Adaptive latency is control state. Optional timings must not create
        # another default diagnostic clock or populate ordinary response rows.
        measured = retain or isinstance(self.request_gate, AdaptiveRequestGate)
        measured_ns = [None] if measured else None
        elapsed_sink = (lambda value: measured_ns.__setitem__(0, value)) if measured else None
        if self._native_recovery is not None:
            self._native_recovery.action.context.check_stop()
        try:
            status, raw = await self._http(encoded, deadline=deadline, elapsed=elapsed_sink)
            record = await self._io(response_record, status, raw,
                                    _response=True)
        except BaseException as error:
            import httpx
            elapsed = None if measured_ns is None or measured_ns[0] is None else measured_ns[0] / 1e9
            if records_enabled(journal):
                await record_failure(journal, request, error, elapsed if retain else None, self._io)
            status = getattr(getattr(error, 'response', None), 'status_code', None)
            self.request_gate.result(
                transient=isinstance(error, (httpx.TransportError, TimeoutError))
                          or status in {408, 429} or (status is not None and status >= 500),
                fatal=f'embedding_http_{status}' if status in {400, 401, 403, 404} else '',
                elapsed_s=elapsed)
            raise
        elapsed = None if measured_ns is None or measured_ns[0] is None else measured_ns[0] / 1e9
        if retain:
            record['computed_at'] = datetime.now(timezone.utc).isoformat()
            if elapsed is not None:
                record['elapsed_s'] = elapsed
        # Preserve the complete provider response before interpreting vectors.
        references = None
        try:
            if records_enabled(journal):
                references = await record_response(journal, request, record, self._io)
        except Exception as error:
            # _http returned only after its actual response/context closed.
            from demiflow.operator_llm.http_retry import bind_completed_http_error
            from demiflow.operator_llm.errors import PromptResponseContractError
            if isinstance(error, PromptResponseContractError):
                self._response_gate_result(status, attempt, elapsed)
            bind_completed_http_error(error, request, status, attempt)
            raise
        self._response_gate_result(status, attempt, elapsed)
        if not 200 <= status < 300:
            import httpx
            response = httpx.Response(status,
                request=httpx.Request('POST', self.model.base_url.rstrip('/') + '/embeddings'))
            try:
                response.raise_for_status()
            except httpx.HTTPStatusError as error:
                from demiflow.operator_llm.http_retry import bind_completed_http_error
                bind_completed_http_error(error, request, status, attempt)
                raise
        return record, references

    async def __call__(self, rows):
        result = await self._encode(rows)
        # Validate the actual native result at the operator's output port. This
        # survives managed SDK retirement and covers every batch preparation path.
        from demiflow.data.runtime_contract import check_value
        vector = {'kind': 'list', 'item': {'kind': 'float'},
                  'length': self.model.dimensions, 'nullable': True}
        for row in result:
            check_value(row[self.output], vector, self.output)
        return result

    async def _encode(self, rows):
        if self.options['batch_request_bytes'] is None and self.options['batch_decode_pixels'] is None:
            prepared = await self._io(
                prepare, rows, model=self.model, inputs=self.inputs, options=self.options,
                error_output=self.error_output, document_reader=self._document_reader, _prepare=True)
            if _prepared_range(*prepared[:3]) != (0, len(rows)):
                raise EmbeddingProtocolError('Prepared group differs from the original input batch')
            return await self._encode_prepared(prepared)
        batches = prepare_batches(rows, model=self.model, inputs=self.inputs, options=self.options,
                                  error_output=self.error_output, document_reader=self._document_reader)
        output = []
        try:
            request_part = 0
            while True:
                prepared = await self._io(next, batches, None, _prepare=True)
                if prepared is None:
                    break
                first, count = _prepared_range(*prepared[:3])
                if first != len(output) or first + count > len(rows):
                    raise EmbeddingProtocolError('Prepared groups differ from the original input batch')
                output.extend(await self._encode_prepared(prepared, request_part=request_part))
                request_part += 1
                del prepared  # Release encoded request before preparing its successor.
        finally:
            await self._io(batches.close, _prepare=True)
        if len(output) != len(rows):
            raise EmbeddingProtocolError('Prepared groups did not cover the original input batch')
        return output

    async def _encode_prepared(self, prepared, *, request_part=0):
        valid, invalid, metadata, encoded, request = prepared
        first, count = _prepared_range(valid, invalid, metadata)
        output = [None] * count
        for ordinal, row, error in invalid:
            item = {**row, self.output: None, self.error_output: error}
            if self.call_output:
                item[self.call_output] = None
            output[ordinal - first] = item
        if not valid:
            return output
        # Single-flight identical batches inside this action; entries live only while in use.
        key = request.request_key
        entry = self._locks.setdefault(key, [asyncio.Lock(), 0])
        entry[1] += 1
        try:
            async with entry[0]:
                record, call = await self._exchange(request, encoded, request_part=request_part)
        finally:
            entry[1] -= 1
            if not entry[1]:
                del self._locks[key]
        response = (await self._io(json.loads, record['raw_response'],
                                  _response=True)
                    if 'raw_response' in record else record['body'])
        embeddings = await self._io(vectors, response, len(valid), self.model,
                                     _response=True)
        if self.call_output:
            call = {**call, 'usage': response.get('usage') or {}}
        for index, (row, vector, meta) in enumerate(zip(valid, embeddings, metadata)):
            item = {**row, self.output: vector}
            if self.call_output:
                item[self.call_output] = {**call,
                    **{key: value for key, value in meta.items() if key != '_input_ordinal'}, 'index': index}
            if self.error_output:
                item[self.error_output] = None
            output[meta['_input_ordinal'] - first] = item
        return output

    async def aclose(self):
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close_resources())
        task, cancelled = self._close_task, None
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError as error:
                cancelled = cancelled or error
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

    async def _close_resources(self):
        record_failure = await drain_records(self._journal)
        errors = [] if record_failure is None else [record_failure]
        if self._native_recovery is not None:
            # Drain in-flight native effects first. A timeout propagates without
            # closing the still-used client/journal or clearing inflight.
            await self._native_recovery.drain(timeout_s=self.cancel_drain_timeout_s)
        for name in ('_client', '_owner'):
            resource = getattr(self, name)
            if resource is not None:
                try:
                    await resource.aclose()
                except BaseException as error:
                    errors.append(error)
                else:
                    setattr(self, name, None)
        if not errors and self._request_sender is not None:
            try:
                await self._request_sender.close()
            except BaseException as error:
                errors.append(error)
            else:
                self._request_sender = None
        pools = ('_pool', '_prepare_pool', '_response_pool')
        drained = True
        for name in pools:
            pool = getattr(self, name)
            if pool is None:
                continue
            try:
                await pool.drain()
            except BaseException as error:
                drained = False
                errors.append(error)
        if drained and self._journal is not None:
            try:
                await self._io(self._journal.close)
            except BaseException as error:
                errors.append(error)
            else:
                self._journal = None
        if drained and self._journal is None:
            for name in pools:
                pool = getattr(self, name)
                if pool is None:
                    continue
                try:
                    await pool.aclose()
                except BaseException as error:
                    errors.append(error)
                else:
                    setattr(self, name, None)
        if not errors:
            if self._document_reader is not None:
                self._document_reader.clear()
            self._document_reader = None
            self._started = False
        if errors:
            raise BaseExceptionGroup('Embedding resource cleanup failed', errors)

    def snapshot_state(self):
        # Semantic progress lives in the optional journal; pools/client/locks are
        # resources. Without a journal, cross-restart effects are unprovable (UNKNOWN).
        return {}

    def restore_state(self, state):
        if state != {}:
            raise ValueError('Embedding actor has no mutable semantic state')
