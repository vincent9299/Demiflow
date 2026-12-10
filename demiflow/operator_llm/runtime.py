"""Operator LLM call coordination and backend-neutral row lowering."""
from __future__ import annotations

import asyncio
import json
import logging
import threading
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Mapping

from demiflow._compat.observability import log_event

from .client import create_operator_llm_client, create_async_operator_llm_client, _journal_io
from .errors import PromptBudgetExceededError, PromptReplayMissError, PromptResponseContractError, PromptResponseParseError
from .model import MANAGED_MODEL_TRANSPORT, OperatorLLMRequest, OperatorLLMResponse, PromptPack, UNBOUND_MODEL_TRANSPORT
from .parser import resolve_prompt
from .template import render_template
from .http_retry import HTTPRetryCall, retry_call
from demiflow.schema import SchemaValidationError, validate_instance

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Lookup:
    request: OperatorLLMRequest


def _prepare_lookup(client, request):
    """Blocking cache I/O and exact-payload hashing stay outside the event loop."""
    if hasattr(client, 'prepare'):
        request = client.prepare(request)
    return request, client.lookup(request)


class InProcessOperatorLLMCoordinator:
    @property
    def max_requests(self):
        return self._max_requests

    def __init__(self, max_requests: int | None = None) -> None:
        self._max_requests = max_requests
        self._lock = threading.Lock()
        self._reserved_count = 0
        self._reservations: set[str] = set()
        self._execution_binding = None

    def bind_execution(self, context, node_id):
        from demiflow.execution.contracts.recovery_contract import identity
        binding = (context, 'requests-' + identity(node_id))
        if self._execution_binding is not None and self._execution_binding != binding:
            raise RuntimeError('A request coordinator cannot be shared across execution nodes')
        self._execution_binding = binding

    def release_execution(self):
        with self._lock:
            if self._reservations:
                raise RuntimeError('Cannot release an execution with in-flight model work')
            self._execution_binding=None
            self._artifact_request_budget=None
            self._native_group_journal=False

    def reserve(self) -> str:
        with self._lock:
            if self._max_requests is not None and self._reserved_count >= self._max_requests:
                raise PromptBudgetExceededError("Operator LLM request budget exhausted")
            value = "operator-llm-" + uuid.uuid4().hex
            if self._execution_binding is not None:
                context, name = self._execution_binding
                artifact_budget=getattr(self,'_artifact_request_budget',None)
                charges = {'requests': (1, context.limits['max_requests']),
                           name: (1, context.limits['max_requests'] if self._max_requests is None else self._max_requests)}
                if artifact_budget is not None:
                    charges[artifact_budget] = (1, context.limits['max_requests'])
                context.check_stop()
                if getattr(self, '_native_group_journal', False):
                    from .stream_recovery import CALL_RESERVATION
                    CALL_RESERVATION.set((value, charges))
                else:
                    context.journal.reserve_budgets(context.fence, value, charges)
            self._reservations.add(value)
            self._reserved_count += 1
        return value

    def started(self, value: str) -> None:
        with self._lock:
            self._require(value)

    def completed(self, value: str, response: OperatorLLMResponse) -> None:
        self._finish(value)

    def failed(self, value: str, response: OperatorLLMResponse | None = None) -> None:
        self._finish(value)

    def _finish(self, value: str) -> None:
        with self._lock:
            self._require(value)
            self._reservations.remove(value)
            from .stream_recovery import CALL_RESERVATION
            current = CALL_RESERVATION.get()
            if current is not None and current[0] == value:
                CALL_RESERVATION.set(None)

    def _require(self, value: str) -> None:
        if value not in self._reservations:
            raise RuntimeError("unknown Operator LLM reservation")


class OperatorLLMRuntime:
    def __init__(self, config: PromptPack, coordinator, options=None) -> None:
        self.config = config
        self.coordinator = coordinator
        self.options = options
        self._local = threading.local()
        self._diagnostics = None
        self._retain_call_output = True
        self._request_sender = None
        self._batch_binding = None

    def call(self, prompt_name: str, values: Mapping[str, Any]) -> dict[str, Any]:
        if resolve_prompt(self.config, prompt_name).response_format == 'image':
            raise ValueError('Image output requires Dataset.map_prompt')
        if resolve_prompt(self.config, prompt_name).model.deployment is not None:
            raise ValueError('Managed model deployment requires map_prompt or the async agent runtime')
        if resolve_prompt(self.config, prompt_name).model.transport in (UNBOUND_MODEL_TRANSPORT, MANAGED_MODEL_TRANSPORT):
            raise ValueError('A prompt answered by a model selection requires Dataset.map_prompt(model=...)')
        if self.options is not None:
            # The synchronous worker uses the same option-aware transport,
            # including offline responses and journals, and closes it per call.
            import asyncio
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                raise RuntimeError('Synchronous model call cannot run on an active event loop; use the async runtime')
            async def execute():
                runtime = AsyncOperatorLLMRuntime(self.config, self.coordinator, self.options)
                runtime._diagnostics = self._diagnostics
                runtime._retain_call_output = self._retain_call_output
                try:
                    return await runtime.call(prompt_name, values)
                finally:
                    await runtime.aclose()
            return asyncio.run(execute())
        prompt = resolve_prompt(self.config, prompt_name)
        from .messages import render_input
        parts, messages = render_input(prompt, values)
        clients = getattr(self._local, "clients", None)
        if clients is None:
            clients = {}
            self._local.clients = clients
        client = clients.get(prompt.model)
        if client is None:
            client = create_operator_llm_client(prompt.model, retain_call_output=self._retain_call_output)
            clients[prompt.model] = client
        from .systemone import render_questions
        exchange = self._exchange(prompt, parts, messages=messages,
                                  systemone=render_questions(prompt.systemone, values))
        request = next(exchange)
        while True:
            try:
                response = client.execute(request)
            except BaseException as exc:
                exchange.throw(exc)
                raise
            try:
                request = exchange.send(response)
            except StopIteration as done:
                return done.value

    def _exchange(self, prompt, parts, client=None, traces=None, response_parser=None, messages=None, systemone=None,
                  fields=None):
        """Shared schema retries and accounting for both transport forms."""
        contract_errors: list[Exception] = []
        validation_feedback = ""
        for attempt in range(prompt.schema_retries + 1):
            request = OperatorLLMRequest(
                prompt.name,
                prompt.version,
                prompt.model.name,
                parts,
                response_schema=prompt.response_schema,
                response_format=prompt.response_format,
                schema_attempt=attempt + 1,
                validation_feedback=validation_feedback,
                messages=messages,
                template=prompt.template.source,
                systemone=prompt.systemone if systemone is None else systemone,
                fields=fields,
            )
            cached = None
            if client is not None and hasattr(client, 'lookup'):
                request, cached = yield _Lookup(request)
            if cached is None and getattr(getattr(client, 'journal', None), 'read_only', False):
                raise PromptReplayMissError('Read-only replay has no saved response for this request')
            original_request = request
            policy = (getattr(client, 'options', None) or {}).get('http_error_retry')
            while True:
                reservation = self.coordinator.reserve() if cached is None else None
                log_event(logger, "demiflow.operator_llm.request_started",
                    prompt=prompt.name, model=prompt.model.name, schema_attempt=attempt + 1)
                try:
                    if cached is None:
                        self.coordinator.started(reservation)
                        response = yield request
                    else:
                        response = cached
                    if traces is not None:traces.append(dict(response.metadata))
                    break
                except BaseException as exc:
                    if reservation is not None:self.coordinator.failed(reservation)
                    retry = retry_call(original_request, exc, policy) if cached is None else None
                    if retry is None:
                        if traces:
                            exc.call = {**(getattr(exc, 'call', None) or {}), 'attempts': [*traces, dict(getattr(exc, 'call', None) or {})]}
                        raise
                    if traces is not None:
                        traces.append({**getattr(exc, 'call', {}), 'http_retry_scheduled': True,
                                       'retry_delay_s': retry.delay_s})
                    request = retry
            try:
                if response_parser is not None:
                    # Agent envelopes are parsed here; operator arguments are
                    # validated by the row loop so errors can be observations.
                    result = response_parser(response.content)
                elif prompt.response_format == "text":
                    if not isinstance(response.content, str):
                        raise PromptResponseParseError("text response must be a string")
                    result = {"result": response.content}
                else:
                    result = _strict_object(response.content, prompt.name)
                if response_parser is None:
                    try:
                        validate_instance(
                            result, prompt.response_schema,
                            label=f"prompt {prompt.name!r} response",
                        )
                    except SchemaValidationError as exc:
                        raise PromptResponseContractError(str(exc)) from exc
            except (PromptResponseContractError, PromptResponseParseError) as exc:
                if reservation is not None:self.coordinator.failed(reservation, response)
                exc.call = dict(response.metadata)
                if response_parser is not None:
                    exc.response_content = response.content
                contract_errors.append(exc)
                if attempt < prompt.schema_retries:
                    validation_feedback = str(exc)
                    continue
                if len(contract_errors) > 1:
                    details = "; ".join(
                        f"attempt {index}: {error}"
                        for index, error in enumerate(contract_errors, start=1)
                    )
                    raise type(exc)(
                        f"Operator LLM structured response failed after "
                        f"{len(contract_errors)} attempts: {details}"
                    ) from exc
                raise
            except Exception:
                if reservation is not None:self.coordinator.failed(reservation, response)
                raise
            if reservation is not None:self.coordinator.completed(reservation, response)
            return result
        raise RuntimeError("unreachable Operator LLM schema retry state")


def validate_prompt_binding(operation, config):
    prompt = resolve_prompt(config, operation.prompt_name)
    if prompt.model.transport == UNBOUND_MODEL_TRANSPORT:
        raise PromptResponseContractError(
            f'prompt {operation.prompt_name!r} declares no model; pass model= to map_prompt')
    required_inputs = set(prompt.arguments)
    if prompt.input_mode == 'messages' and any(k in (operation.options or {}) for k in ('codex_exec', 'codex_agent', 'cli')):
        raise PromptResponseContractError('messages mode requires HTTP or offline transport; CLI transport does not preserve chat roles')
    if set(operation.inputs) != required_inputs:
        raise PromptResponseContractError('inputs must exactly cover prompt placeholders')
    if operation.output is not None:
        if len(prompt.response_keys) != 1:
            raise PromptResponseContractError('map_prompt output requires exactly one required response key')
    elif set(operation.outputs or {}) != set(prompt.response_keys):
        raise PromptResponseContractError('outputs must map every required response property')
    return prompt


class BoundOperatorLLMMap:
    def __init__(self, operation, runtime: OperatorLLMRuntime) -> None:
        self._operation = operation
        self._runtime = runtime
        self._prompt = validate_prompt_binding(operation, runtime.config)

    def values(self, row):
        if not isinstance(row, Mapping):
            raise TypeError('Prompt calls expect a mapping row')
        values = {}
        for argument, field in self._operation.inputs.items():
            if field not in row:
                raise KeyError(f'Operator LLM prompt missing row field {field!r}')
            values[argument] = row[field]
        return values

    def merge(self, row, result):
        if self._operation.output is not None:
            return {**row, self._operation.output: result[self._prompt.response_keys[0]]}
        return {**row, **{field: result[key] for key, field in self._operation.outputs.items()}}

    def __call__(self, row: Mapping[str, Any]) -> dict[str, Any]:
        result = self._runtime.call(self._operation.prompt_name, self.values(row))
        return self.merge(row, result)


class AsyncOperatorLLMRuntime(OperatorLLMRuntime):
    def __init__(self, config, coordinator, options=None, *, service=None):
        super().__init__(config, coordinator)
        self._clients = {}
        self._diagnostics = None
        self._create_service_task = None
        self.options=options
        self._service = service
        self._service_owner = None
        self._service_owners = {}
        self._close_task = None
        self.request_gate = None
        self.token_budget = None
        self.concurrency = 1
        self.artifact_store=None
        # The bound model of a prompt answered by a fitted model selection; None for every other prompt.
        self.model_transport = None

    @asynccontextmanager
    async def transport_context(self, model):
        service = self._service
        if model.deployment is not None and service is not None:
            raise ValueError('model.deployment cannot be combined with service=')
        owner = self._service_owners.get(model)
        if owner is None:
            if model.deployment is not None:
                from demiflow.services.deployment import DeploymentService
                service = DeploymentService(model.name, model.deployment)
            if service is not None:
                owner = service.bind(model)
                from demiflow.services.contracts import bind_service_tasks
                bind_service_tasks(owner, create_task=self._create_service_task)
                self._service_owners[model] = owner
                self._service_owner = owner
        if owner is not None:
            await owner.ensure_ready()
        from demiflow.services.contracts import service_request_slot, ServiceSelection
        if owner is None:
            import os
            yield ServiceSelection(model.base_url or os.environ.get(model.base_url_env, ''))
        else:
            async with service_request_slot(owner) as selection:
                yield selection

    async def call(self, prompt_name, values):
        result, _ = await self.call_with_trace(prompt_name,values)
        return result

    async def call_with_trace(self, prompt_name, values, *, prompt_override=None, input_budget=None,
                              response_parser=None, client_override=None):
        prompt = prompt_override or resolve_prompt(self.config, prompt_name)
        from .messages import render_input, admit_template
        from .managed_model import bound_fields
        if prompt.response_format != 'image' and prompt.input_mode != 'fields':
            admit_template(prompt, values, self.options or {})
        if prompt.response_format == 'image':
            from .media import bounded_values
            values = bounded_values(prompt, values, self.options)
        parts, messages = render_input(prompt, values)
        fields = bound_fields(prompt, values, self.options)
        client = client_override if client_override is not None else self._clients.get(prompt.model)
        if client is None:
            try:
                recovery = getattr(self, 'native_recovery', None)
                native_journal = None
                if recovery is not None:
                    # Take the recovery journal first and pass it to the factory
                    # so the constructor's http_error_retry guard sees a verified
                    # writable journal; bind_client then installs the scopes.
                    from demiflow.execution.contracts.dataflow import PromptJournalPort, inherits_bound_port
                    journal = getattr(recovery, 'journal', None)
                    if inherits_bound_port(journal, PromptJournalPort):
                        native_journal = journal
                # Set business retention before an owned HTTP client builds
                # its options and request identity; overrides remain untouched.
                native_options = {'retain_call_output': self._retain_call_output,
                                  'create_task': self._create_service_task}
                if native_journal is not None:
                    native_options['native_journal'] = native_journal
                if self.model_transport is not None:
                    native_options['native_transport'] = self.model_transport
                client = (create_async_operator_llm_client(prompt.model,self.options,**native_options)
                          if self.options else create_async_operator_llm_client(prompt.model,**native_options))
                if recovery is not None:
                    recovery.bind_client(client)
                from .client import AsyncOperatorLLMClient
                if type(client) is AsyncOperatorLLMClient:
                    client._diagnostics = self._diagnostics
                    client._request_sender = self._request_sender
                    client._request_gate = self.request_gate
                    client._batch_binding = self._batch_binding
                configure = getattr(client, 'configure_capacity', None)
                if self.artifact_store is not None:client.artifact_store=self.artifact_store
                if configure is not None:
                    configure(self.concurrency)
                if hasattr(client, 'transport_context') and getattr(client, '_native', None) is None:
                    # A model that runs in this process has no service endpoint to select.
                    from functools import partial
                    client.transport_context = partial(self.transport_context, prompt.model)
            except Exception as exc:
                if self.request_gate is not None:
                    self.request_gate.result(fatal=f'model client configuration failed: {type(exc).__name__}: {exc}')
                raise
            self._clients[prompt.model] = client
        traces = [] if self._retain_call_output else None
        from .systemone import render_questions
        exchange = self._exchange(prompt, parts, client, traces, response_parser=response_parser, messages=messages,
                                  systemone=render_questions(prompt.systemone, values), fields=fields)
        try:request = next(exchange)
        except StopIteration as done:return done.value, ({**(traces[-1] if traces else {}), "attempts": traces} if traces is not None else {})
        while True:
            try:
                if isinstance(request, _Lookup):
                    validate_input = getattr(client, 'validate_input', None)
                    if validate_input is not None:
                        validate_input(request.request)
                    if input_budget is not None:
                        input_budget.validate(request.request)
                    if self.token_budget is not None:
                        self.token_budget.validate(request.request)
                    prepare_lookup = getattr(client, 'prepare_lookup', None)
                    response = (await prepare_lookup(request.request) if prepare_lookup is not None
                                else await _journal_io(_prepare_lookup, client, request.request))
                else:
                    # Cache hits never load a model or consume a new-call budget.
                    if self._service is not None and not hasattr(client, 'transport_context'):
                        if self._service_owner is None:
                            self._service_owner = self._service.bind(prompt.model)
                            from demiflow.services.contracts import bind_service_tasks
                            bind_service_tasks(self._service_owner, create_task=self._create_service_task)
                        await self._service_owner.ensure_ready()
                    if isinstance(request, HTTPRetryCall):
                        import asyncio
                        await asyncio.sleep(request.delay_s)
                    execute = client.execute_retry if isinstance(request, HTTPRetryCall) else client.execute
                    if self.request_gate is None:
                        response = await execute(request)
                    else:
                        import httpx
                        from contextlib import nullcontext
                        # Controlled HTTP admits the gate alongside the original
                        # shared permit at its actual send, including every GET.
                        admission = (nullcontext() if self._request_sender is not None and hasattr(client, '_http_stream')
                                     else self.request_gate.enter())
                        async with admission:
                            import time
                            from demiflow.services.adaptive_requests import AdaptiveRequestGate
                            request_started = time.monotonic() if isinstance(self.request_gate, AdaptiveRequestGate) else None
                            def feedback_elapsed():
                                return None if request_started is None else time.monotonic() - request_started
                            try:
                                response = await execute(request)
                            except (httpx.TransportError, TimeoutError):
                                self.request_gate.result(transient=True,elapsed_s=feedback_elapsed())
                                raise
                            except Exception as exc:
                                from .errors import PromptStreamError
                                code = getattr(exc, 'http_status', None)
                                self.request_gate.result(transient=isinstance(exc, PromptStreamError) or code in {408,429} or (code is not None and code >= 500),
                                    elapsed_s=feedback_elapsed(),
                                    backpressure=code == 429 or (code is not None and code >= 500))
                                raise
                            else:
                                self.request_gate.result(success=True,elapsed_s=feedback_elapsed())
            except BaseException as exc:
                try:
                    request = exchange.throw(exc)  # a declared HTTP retry can continue this exchange
                except StopIteration as done:
                    return done.value, ({**(traces[-1] if traces else {}), 'attempts': traces} if traces is not None else {})
                except BaseException as terminal:
                    if traces and not getattr(terminal, 'call', None):
                        terminal.call = {'attempts': list(traces)}
                    code = getattr(terminal, 'http_status', None)
                    # A saved error is a row outcome, not a fresh observation
                    # of this invocation's credentials/service health. In
                    # particular, cancellation during retry backoff leaves a
                    # complete 401 for replay; it must not stop unrelated rows.
                    reused = (getattr(terminal, 'call', None) or {}).get('reused') is True
                    provider_code = (getattr(terminal, 'call', None) or {}).get('provider_error_code')
                    row_error = any(rule['status'] == code and rule['code'] == provider_code
                                    for rule in (self.options or {}).get('nonfatal_http_errors', []))
                    if self.request_gate is not None and code in {400,401,403,404} and not reused and not row_error:
                        self.request_gate.result(fatal=f'model authentication/configuration HTTP {code}')
                    raise
                continue
            try:
                request = exchange.send(response)
            except StopIteration as done:
                return done.value, ({**(traces[-1] if traces else {}), "attempts": traces} if traces is not None else {})
            except Exception as exc:
                if traces:
                    exc.call = {**traces[-1], **(getattr(exc, 'call', None) or {}), 'attempts': traces}
                raise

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
        from .response_records import drain_records
        recovery = getattr(self, 'native_recovery', None)
        record_failure = await drain_records(recovery.journal if recovery is not None else None)
        errors = [] if record_failure is None else [record_failure]
        for model, client in tuple(self._clients.items()):
            try:
                await client.aclose()
            except BaseException as exc:
                errors.append(exc)
            else:
                del self._clients[model]
        # Structural leases need not be hashable.
        seen=set()
        for resource in [*self._service_owners.values(), *([self._service_owner] if self._service_owner is not None else [])]:
            if id(resource) in seen: continue
            seen.add(id(resource))
            try: await resource.aclose()
            except BaseException as exc: errors.append(exc)
            else:
                self._service_owners = {model: owner for model, owner in self._service_owners.items()
                                       if owner is not resource}
                if self._service_owner is resource:
                    self._service_owner = None
        if not errors and self._request_sender is not None:
            await self._request_sender.close()
            self._request_sender = None
        if errors: raise errors[0]


class PromptActor(BoundOperatorLLMMap):
    """Native map_async actor; uses exactly the map_prompt row contract."""


    def snapshot_state(self):
        from inspect import isawaitable
        snapshot = getattr(self.when, 'snapshot_state', None)
        if snapshot is None:
            return {}
        value = snapshot()
        if isawaitable(value):
            async def capture():
                return {'when': await value}
            return capture()
        return {'when': value}

    def restore_state(self, state):
        restore = getattr(self.when, 'restore_state', None)
        if restore is None and state == {}:
            return
        if restore is None or type(state) is not dict or set(state) != {'when'}:
            raise ValueError('Checkpoint does not contain the state of the original prompt predicate')
        return restore(state['when'])

    concurrency = 1
    queue_depth = None
    catch = ()

    @property
    def cancel_drain_timeout_s(self):
        options = self._runtime.options or {}
        from .http_retry import http_error_retry_policy
        retry = http_error_retry_policy(options.get('http_error_retry'))
        attempts = 1 if retry is None else 1 + retry['max_retries']
        backoff = 0 if retry is None else sum(retry['backoff_s'])
        prompt = resolve_prompt(self._runtime.config, self._operation.prompt_name)
        return (prompt.schema_retries + 1) * (attempts * options.get('timeout_s', 120) + backoff) + 1

    def __init__(self, operation, config, coordinator, options=None, *, service=None):
        model = validate_prompt_binding(operation, config).model
        if model.deployment is not None:
            if service is not None:
                raise ValueError('model.deployment cannot be combined with service=')
            if any(key in (options or {}) for key in ('offline_dir','offline_store','codex_exec','codex_agent','cli')):
                raise ValueError('Managed deployment requires online HTTP prompt execution')
        if service is not None:
            # Validate endpoint/transport when declaring, without starting it.
            from demiflow.services.http import ManagedHTTPService
            if type(service) is ManagedHTTPService:
                from demiflow.services.declaration import validate_endpoint
                validate_endpoint(service, validate_prompt_binding(operation, config).model)
            else:
                # Standalone domain clients retain their explicit live service API.
                service.bind(validate_prompt_binding(operation, config).model)
        super().__init__(operation, AsyncOperatorLLMRuntime(config, coordinator, options, service=service))
        self.when=None;self.call_output=None;self.error_output=None
        # A prompt answered by a fitted model selection. The declaration carries the passive selection,
        # the responder declaration and its parameters; the worker binds the model and its step.
        self.model_selection=None;self.model_responder=None;self.model_parameters=None
        self.model_output=None;self.model_step=None
        self._call_validations = {}
        self.environment = None
        self.label = operation.prompt_name

    async def astart(self):
        sender = self._runtime._request_sender
        if sender is not None:
            await sender.start()
            from demiflow.services.request_limits import RequestGate
            self._runtime.request_gate = sender.adaptive_gate() or self._runtime.request_gate or RequestGate(self._runtime.concurrency)

    async def __call__(self, row):
        try:
            if self.when is not None:
                validation = self._call_validations.get('when')
                if validation is not None:
                    validation.inputs((row,), {})
                selected = self.when(row)
                if validation is not None:
                    validation.output(selected)
                if not selected:
                    return self._answered_by(row)
            if self.environment is None:
                result, trace = await self._runtime.call_with_trace(self._operation.prompt_name, self.values(row))
            else:
                from demiflow.environment import call_in_environment
                result, trace = await call_in_environment(self._runtime, self._operation.prompt_name,
                    self.values(row), row[self.environment.resources] if self.environment.resources else {},
                    self.environment)
            out=self._answered_by(self.merge(row,result))
            if self.call_output:out[self.call_output]=self._delivery_trace(trace)
            if self._prompt.response_format == 'image' and self.error_output:
                out[self.error_output] = None
            return out
        except Exception as exc:
            from ..services import ModelServiceError
            from demiflow.services.request_limits import ServiceStopped
            import sqlite3
            from ..data.runtime_contract import RuntimeContractError
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            if isinstance(exc, (RuntimeContractError, DataflowError)) or isinstance(exc, (ModelServiceError, ServiceStopped, OSError, sqlite3.Error)) and not isinstance(exc, TimeoutError):
                raise
            from .journal import UncertainPromptCall
            if isinstance(exc, UncertainPromptCall):
                raise
            if not self.error_output:raise
            if self._prompt.response_format == 'image':
                out = self._answered_by(self.merge(row, {'image': None}))
                return {**out, self.error_output: f'{type(exc).__name__}: {exc}',
                        self.call_output: self._delivery_trace(getattr(exc, 'call', None))}
            from .errors import error_category
            return {**self._answered_by(row),self.error_output:{'category':error_category(exc),'type':type(exc).__name__,'detail':str(exc),'call':self._delivery_trace(getattr(exc,'call',{}))}}

    def _answered_by(self, row):
        """Name the answering model on every row this node emits, answered or not."""
        if self.model_output is None:
            return row
        if self.model_step is None:
            raise RuntimeError('Prompt model column requires its bound model selection')
        return {**row, self.model_output: self.model_step}

    # Options whose responses do not pass through this node's HTTP response cap,
    # or may replay a response recorded under another cap.
    _UNCAPPED_OPTIONS = frozenset({'offline_dir', 'offline_store', 'codex_exec', 'codex_agent', 'cli',
                                   'sqlite_journal', 'journal_dir', 'systemone_batch'})

    def appended_bytes_bound(self):
        """Canonical bytes a call can add to its row, when this node's own checks bound them; else None.

        A plain text prompt appends one parsed field from a response whose HTTP
        body is capped by max_response_bytes, or replayed from a journal record
        admitted under that cap plus its metadata. A call trace, error row,
        multi-turn environment, image reply or a transport that bypasses the
        cap adds content without such a bound.
        """
        options = self._runtime.options or {}
        model = self._prompt.model
        if (self.environment is not None or self.call_output or self.error_output
                or self._prompt.response_format == 'image' or model.provider
                or model.transport != 'openai_compatible' or self._UNCAPPED_OPTIONS.intersection(options)):
            return None
        from .http_options import response_record_bytes
        return response_record_bytes(options)

    def _delivery_trace(self, trace):
        # Single-completion native Prompt rows carry original call facts;
        # Agent interaction traces and external-cache contracts are unchanged.
        recovery = getattr(self._runtime, 'native_recovery', None)
        project = getattr(recovery, 'delivery_trace', None)
        trace = project(trace) if trace is not None and self.environment is None and callable(project) else trace
        maximum = (self._runtime.options or {}).get('max_response_bytes', 8 * 1024**2) + 65536
        return _delivery_receipt(trace, max_bytes=maximum)

    async def aclose(self):
        await self._runtime.aclose()
        self._runtime.coordinator.release_execution()
        self._runtime.artifact_store=None



_DELIVERY_FIELDS = frozenset({
    'request_id', 'request_path', 'response_path', 'journal_path', 'request_ref', 'response_ref', 'error_ref',
    'kind', 'state', 'attempt', 'reused', 'model', 'model_source', 'http_status', 'provider_error_code',
    'request_sent', 'batch_cancelled_before_dispatch', 'http_retry_scheduled', 'retry_delay_s',
    'http_retry', 'elapsed_s', 'computed_at', 'seconds', 'stream_complete', 'timeout_phase',
    'finish_reason', 'reasoning_chars', 'batch_size', 'batch_index', 'model_revision', 'evidence_sha256',
    'usage', 'stream', 'stream_log_path', 'offline_metadata', 'provider_called', 'artifacts',
    'artifact_error', 'runtime', 'web_search', 'image_generation', 'native_searches', 'budget_unit',
    'execution_status', 'exit_code', 'peak_rss_bytes', 'peak_scratch_bytes',
})
_RECEIPT_REF_FIELDS = frozenset({'journal_path', 'request_id', 'kind', 'attempt'})
_STREAM_FIELDS = frozenset({'bytes_received', 'events_received', 'first_byte_s', 'first_event_s',
    'first_content_s', 'max_body_gap_s', 'done', 'finish_reason', 'stream_complete'})
_USAGE_FIELDS = frozenset({'prompt_tokens', 'completion_tokens', 'total_tokens', 'input_tokens',
    'output_tokens', 'prompt_tokens_details', 'completion_tokens_details', 'input_tokens_details',
    'output_tokens_details', 'cached_tokens', 'audio_tokens', 'reasoning_tokens',
    'accepted_prediction_tokens', 'rejected_prediction_tokens', 'cache_creation_input_tokens',
    'cache_read_input_tokens'})


def _delivery_receipt(trace, *, max_bytes):
    """Copy the bounded delivery receipt, excluding internal request/response bodies.

    Explicit user offline metadata and environment observations remain business
    data. Model attempts/turns always use the same closed receipt projection.
    """
    import math
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    remaining = max_bytes
    def charge(size):
        nonlocal remaining
        remaining -= size
        if remaining < 0:
            raise DataflowError('BUDGET_EXCEEDED', 'Prompt delivery receipt exceeds its response window')
    def value(item, depth=0, allowed=None):
        if depth > 64:
            raise DataflowError('BUDGET_EXCEEDED', 'Prompt delivery receipt nesting exceeds its bound')
        charge(32)
        if item is None or type(item) in (bool, int):
            return item
        if type(item) is float and math.isfinite(item):
            return item
        if type(item) is str:
            charge(4 * len(item))
            return item
        if isinstance(item, Mapping):
            result = {}
            for key, child in item.items():
                if type(key) is not str:
                    raise DataflowError('INVALID_CONTRACT', 'Prompt receipt fields must be strings')
                if allowed is not None and key not in allowed:
                    continue
                charge(64 + 4 * len(key))
                result[key] = value(child, depth + 1, allowed=allowed)
            return result
        if type(item) in (tuple, list):
            return [value(child, depth + 1, allowed=allowed) for child in item]
        raise DataflowError('INVALID_CONTRACT', 'Prompt delivery receipt is not finite data')
    def receipt(item, depth=0):
        if item is None:
            return None
        if not isinstance(item, Mapping) or depth > 4:
            raise DataflowError('INVALID_CONTRACT', 'Prompt delivery receipt has invalid attempt nesting')
        charge(64)
        result = {}
        for key in sorted(_DELIVERY_FIELDS):
            if key in item:
                charge(64 + 4 * len(key))
                allowed = (_STREAM_FIELDS if key == 'stream' else _USAGE_FIELDS if key == 'usage' else
                           _RECEIPT_REF_FIELDS if key in ('request_ref', 'response_ref', 'error_ref') else None)
                result[key] = value(item[key], allowed=allowed)
        if 'attempts' in item:
            attempts = item['attempts']
            if type(attempts) not in (tuple, list):
                raise DataflowError('INVALID_CONTRACT', 'Prompt attempts require their original sequence')
            result['attempts'] = [receipt(attempt, depth + 1) for attempt in attempts]
        if 'environment' in item:
            environment = item['environment']
            if not isinstance(environment, Mapping):
                raise DataflowError('INVALID_CONTRACT', 'Prompt environment receipt must be a mapping')
            projected = {key: value(environment[key]) for key in ('protocol', 'runtime', 'observations')
                         if key in environment}
            if 'turns' in environment:
                turns = environment['turns']
                if type(turns) not in (tuple, list):
                    raise DataflowError('INVALID_CONTRACT', 'Prompt turns require their original sequence')
                projected['turns'] = [receipt(turn, depth + 1) for turn in turns]
            result['environment'] = projected
        return result
    return receipt(trace)

def _strict_object(value: Any, prompt_name: str) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    try:
        parsed = json.loads(str(value or "").strip())
    except Exception as exc:
        raise PromptResponseParseError(
            f"prompt {prompt_name!r} response is not strict JSON"
        ) from exc
    if not isinstance(parsed, dict):
        raise PromptResponseParseError(
            f"prompt {prompt_name!r} response must be a JSON object"
        )
    return parsed
