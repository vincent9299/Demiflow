"""Dataset runtime implementation."""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar

from typing import Any, Mapping
from demiflow.data import execution_contract as actions
from demiflow.observability import observe_action, observe_batches, observe_rows


@contextmanager
def _selected_executor(executor, source):
    """Expose the actual SDK port to the original run-scope admission."""
    from demiflow.execution.executors.base import _validate_declaration_scope
    from demiflow.execution.pipeline.run_context import current_run

    independent = _validate_declaration_scope(executor, source)
    if independent and getattr(executor, '_run_context_binding', None) != getattr(
            current_run(), 'execution_binding', None):
        # A published materialization owns independent pins. Reading it after
        # its producing run must not rebind that run's closed SDK port.
        yield
    else:
        with actions._use_executor(executor):
            yield


def execute_action(executor: actions.ExecutionPort, request: actions.ActionSpec) -> actions.ActionResult:
    """Interpret the closed SDK request without retaining additional state."""
    if isinstance(request, actions.Run):
        return _run(executor, request)
    if isinstance(request, actions.Materialize):
        return _materialize(executor, request)
    if isinstance(request, actions.Take):
        return _take(executor, request)
    if isinstance(request, actions.TakeAll):
        return _take_all(executor, request)
    if isinstance(request, actions.IterRows):
        return _iter_rows(executor, request)
    if isinstance(request, actions.IterBatches):
        return _iter_batches(executor, request)
    raise TypeError(f'Unknown Dataset action request: {type(request).__name__}')


def _materialize(executor: actions.ExecutionPort, spec: actions.Materialize):
    from demiflow.execution.pipeline.checked import action
    from demiflow.execution.executors.dataflow_api import make_action_request, run_dataset_action
    handle = None
    try:
        with _selected_executor(executor, spec.source), action("materialize", spec.source, spec.plan) as checked, observe_action("materialize", spec.source, spec.plan, executor) as observer:
            request = make_action_request(executor, checked.source, checked.plan,
                                          kind="materialize", arguments={})
            handle = run_dataset_action(request)
            checked.materialized(handle)
            known_row_count = getattr(handle, "row_count", None)
            row_count = None if known_row_count is None else int(known_row_count)
            block_count = len(getattr(handle, "blocks", ()) or ())
            observer.rows = row_count
            observer.batches = block_count
            observer.complete(materialized=True)
    except BaseException as failure:
        from .base import _release_unreturned_materialized
        _release_unreturned_materialized(handle, failure)
        raise
    return handle


def _take(executor: actions.ExecutionPort, spec: actions.Take):
    from demiflow.execution.pipeline.checked import action
    from demiflow.execution.executors.dataflow_api import make_action_request, run_dataset_action
    arguments = {"limit": spec.limit}
    # The Python-row default preserves the original take declaration on resume.
    if spec.format != "rows":
        arguments["format"] = spec.format
    with _selected_executor(executor, spec.source), action("take", spec.source, spec.plan, arguments=arguments) as checked, \
            observe_action("take", spec.source, spec.plan, executor) as observer:
        request = make_action_request(executor, checked.source, checked.plan, kind="take", arguments=arguments)
        value = run_dataset_action(request)
        observer.rows = _batch_row_count(value)
        checked.consumed(rows=observer.rows)
        if spec.format != "rows":
            observer.batches = 1
        observer.complete(limit=spec.limit, format=spec.format)
    return value


def _take_all(executor: actions.ExecutionPort, spec: actions.TakeAll):
    from demiflow.execution.pipeline.checked import action
    from demiflow.execution.executors.dataflow_api import make_action_request, run_dataset_action
    arguments = {"max_rows": spec.max_rows, "max_bytes": spec.max_bytes}
    with _selected_executor(executor, spec.source), action("take_all", spec.source, spec.plan, arguments=arguments) as checked, \
            observe_action("take_all", spec.source, spec.plan, executor) as observer:
        request = make_action_request(executor, checked.source, checked.plan, kind="take_all", arguments=arguments)
        rows = run_dataset_action(request)
        checked.value(rows)
        observer.rows = len(rows)
        observer.complete(**arguments)
    return rows


def _iter_rows(executor: actions.ExecutionPort, spec: actions.IterRows):
    from demiflow.execution.pipeline.run_context import bind_iteration
    return bind_iteration(_ScopedDeliveryIterator(executor, spec, kind="iter_rows",
                                                  arguments={}, delivery_arguments={}))


def _iter_batches(executor: actions.ExecutionPort, spec: actions.IterBatches):
    from demiflow.execution.pipeline.run_context import bind_iteration
    arguments = dict(batch_size=spec.batch_size, batch_format=spec.batch_format,
                     drop_last=spec.drop_last)
    delivery_arguments = dict(arguments, batch_format=spec.normalized_format,
                              prefetch_batches=spec.prefetch_batches)
    return bind_iteration(_ScopedDeliveryIterator(executor, spec, kind="iter_batches",
        arguments=arguments, delivery_arguments=delivery_arguments))


class _ScopedDeliveryIterator:
    """Own one lazy delivery and its scopes until their cleanup really finishes.

    The run's bind_iteration owns context/thread serialization and registration.
    A closed read channel never prevents retrying this object's original close.
    """

    def __init__(self, executor, spec, *, kind, arguments, delivery_arguments):
        self._executor, self._spec, self._kind = executor, spec, kind
        self._arguments, self._delivery_arguments = arguments, delivery_arguments
        self._started = self._closed = False
        self._delivery = self._observed = self._checked = None
        self._scopes = []
        self._rows = 0
        self._failure = None
        self._cleanup_failure = None

    def __iter__(self):
        return self

    def _enter(self, scope):
        value = scope.__enter__()
        self._scopes.append(scope)
        return value

    def _start(self):
        from demiflow.execution.pipeline.checked import action
        from demiflow.execution.executors.dataflow_api import make_action_request, run_dataset_action
        self._started = True
        self._enter(_selected_executor(self._executor, self._spec.source))
        self._checked = self._enter(action(self._kind, self._spec.source,
            self._spec.plan, arguments=self._arguments))
        request = make_action_request(self._executor, self._checked.source,
            self._checked.plan, kind=self._kind, arguments=self._delivery_arguments)
        self._delivery = run_dataset_action(request)
        observe = observe_batches if self._kind == 'iter_batches' else observe_rows
        self._observed = observe(self._kind, self._read_delivery(),
            self._checked.source, self._checked.plan, self._executor)

    def _read_delivery(self):
        # Observation borrows the read channel. Its generator's finally must
        # not be the sole owner of the retryable original delivery/handle.
        for value in self._delivery:
            yield value

    def __next__(self):
        if self._closed:
            raise StopIteration
        try:
            if not self._started:
                self._start()
            value = next(self._observed)
            self._rows += _batch_row_count(value) if self._kind == 'iter_batches' else 1
            return value
        except StopIteration:
            self.close()
            raise
        except BaseException as failure:
            self._failure = failure
            try:
                self.close()
            except BaseException as cleanup:
                if cleanup is not failure:
                    failure.add_note('Dataset delivery cleanup also failed: ' + str(cleanup))
            raise

    def close(self):
        self._closed = True
        failure = None
        # These two closes are independent. Never release the action/run scopes
        # while either borrower still owes cleanup; successful steps run once.
        for name in ('_observed', '_delivery'):
            owner = getattr(self, name)
            if owner is None:
                continue
            try:
                close = getattr(owner, 'close', None)
                if close is not None:
                    close()
            except BaseException as cleanup:
                if failure is None:
                    failure = cleanup
                elif cleanup is not failure:
                    failure.add_note('Dataset delivery cleanup also failed: ' + str(cleanup))
            else:
                setattr(self, name, None)
        if failure is not None:
            # Retain the failed cleanup separately from a business failure.
            # A later retry is successful only with the original provider's
            # actual completion receipt; releasing owners alone is not ACK.
            if self._cleanup_failure is None:
                self._cleanup_failure = failure
            raise failure
        if (self._failure is None and self._cleanup_failure is not None
                and self._checked is not None and self._checked.execution.record['result'] is None):
            self._failure = self._cleanup_failure
        if self._checked is not None and self._failure is None:
            self._checked.consumed(rows=self._rows)
        self._checked = None
        # Context managers exit only after delivery completion. They are
        # one-shot scopes; run-level deferred cleanup belongs to the original
        # RunContext, never to a second close of a dead contextmanager generator.
        failure = self._failure
        scope_failure = None
        while self._scopes:
            scope = self._scopes.pop()
            try:
                scope.__exit__(type(failure) if failure is not None else None,
                               failure, failure.__traceback__ if failure is not None else None)
            except BaseException as cleanup:
                if scope_failure is None:
                    scope_failure = cleanup
                if failure is None:
                    failure = cleanup
                elif cleanup is not failure:
                    failure.add_note('Dataset scope cleanup also failed: ' + str(cleanup))
        self._failure = self._cleanup_failure = self._executor = self._spec = None
        if scope_failure is not None:
            raise scope_failure


def _run(executor: actions.ExecutionPort, spec: actions.Run):
    from .run_entry import execute_dataset_run
    return execute_dataset_run(executor, spec, _run_action)


def _run_action(executor: actions.ExecutionPort, spec: actions.Run, *, observation_executor=None):
    from demiflow.execution.pipeline.checked import action
    from demiflow.execution.executors.dataflow_api import make_action_request
    from demiflow.execution.action_driver.stream import run_stream_action
    from demiflow.execution.outputs.terminals import run_result

    binding = _BINDING.get()
    arguments = dict(log_every=spec.log_every, stall_timeout=spec.stall_timeout,
                     stop_file=str(spec.stop_file) if spec.stop_file is not None else None)
    if binding is not None:
        from demiflow.execution.contracts.dataflow import EXECUTION_LIMITS
        arguments[EXECUTION_LIMITS] = {"inflight_rows": binding[1]}
    with _selected_executor(executor, spec.source), action("run", spec.source, spec.plan, arguments=arguments) as checked, \
            observe_action("run", spec.source, spec.plan, executor) as observer:
        request = make_action_request(executor, checked.source, checked.plan,
                                      kind="run", arguments=arguments)
        if observation_executor is not None and observation_executor is not executor:
            from dataclasses import replace
            from functools import partial
            from .dataflow_api import _retain_observation
            # The Dataset keeps its diagnostics after the selected run-owned
            # execution port closes; observation never grants run authority.
            request = replace(request, observe=partial(_retain_observation, observation_executor))
        from demiflow.execution.executors.plan_capture import current_capture
        check_declaration = None
        if binding is not None and current_capture() is None:
            _BINDING.set(None)
            check_declaration = binding[0](request)
        terminal = run_stream_action(request, on_progress=spec.on_progress,
            on_drain=spec.on_drain, log_every=spec.log_every, cancellation=spec.cancellation,
            stall_timeout=spec.stall_timeout, stop_file=spec.stop_file,
            _check_declaration=check_declaration)
        result = run_result(terminal, run_ref=request.action.context.ref,
                            action_id=request.action.action_id)
        checked.ran(result)
        observer.rows = result.committed_output_rows
        observer.complete()
        return result


def _batch_row_count(batch: Any) -> int:
    rows = getattr(batch, "num_rows", None)
    if rows is not None:
        return int(rows)
    if isinstance(batch, Mapping):
        if not batch:
            return 0
        try:
            return len(next(iter(batch.values())))
        except TypeError:
            return 0
    try:
        return len(batch)
    except TypeError:
        return 0


_BINDING = ContextVar('demiflow_internal_action_declaration_binding', default=None)


@contextmanager
def bind_action_declaration(before_execute, *, max_rows_per_batch):
    """Internal registration hook, before any worker/source activation.

    No public Dataset option, new action, scheduler or commit authority lives
    here. The hook receives the already-created original RunAction once.
    """
    if _BINDING.get() is not None:
        raise RuntimeError('Nested action declaration binding')
    token = _BINDING.set((before_execute, max_rows_per_batch))
    try:
        yield
    finally:
        _BINDING.reset(token)
