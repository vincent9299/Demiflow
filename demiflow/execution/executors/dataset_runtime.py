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
    from demiflow.execution.pipeline.checked import action
    from demiflow.execution.executors.dataflow_api import make_action_request, run_dataset_action

    def _scoped():
        with _selected_executor(executor, spec.source), action("iter_rows", spec.source, spec.plan, arguments={}) as checked:
            request = make_action_request(executor, checked.source, checked.plan,
                                          kind="iter_rows", arguments={})
            with _closing_delivery(run_dataset_action(request)) as rows:
                observed = observe_rows(
                    "iter_rows", rows, checked.source, checked.plan, executor,
                )
                try:
                    yield from _checked_delivery(observed, checked, batches=False)
                except GeneratorExit:
                    # The inner delivery has already closed and confirmed the
                    # actual prefix. Exit the checked action normally after close.
                    pass

    from demiflow.execution.pipeline.run_context import bind_iteration
    return bind_iteration(_scoped())


def _iter_batches(executor: actions.ExecutionPort, spec: actions.IterBatches):
    size, batch_format = spec.batch_size, spec.batch_format
    normalized_format = spec.normalized_format
    prefetch_batches, drop_last = spec.prefetch_batches, spec.drop_last
    from demiflow.execution.pipeline.checked import action
    from demiflow.execution.executors.dataflow_api import make_action_request, run_dataset_action

    def _scoped():
        with _selected_executor(executor, spec.source), action("iter_batches", spec.source, spec.plan,
                    arguments={"batch_size": size, "batch_format": batch_format,
                               "drop_last": drop_last}) as checked:
            request = make_action_request(executor, checked.source, checked.plan,
                                          kind="iter_batches",
                                          arguments={"prefetch_batches": prefetch_batches,
                                                     "batch_size": size,
                                                     "batch_format": normalized_format,
                                                     "drop_last": drop_last})
            with _closing_delivery(run_dataset_action(request)) as batches:
                observed = observe_batches(
                    "iter_batches", batches, checked.source, checked.plan, executor,
                )
                try:
                    yield from _checked_delivery(observed, checked, batches=True)
                except GeneratorExit:
                    pass

    from demiflow.execution.pipeline.run_context import bind_iteration
    return bind_iteration(_scoped())


@contextmanager
def _closing_delivery(iterator):
    """Keep ownership even if observation fails before it starts iterating."""
    failure = None
    try:
        yield iterator
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            iterator.close()
        except BaseException as cleanup:
            if failure is None or isinstance(failure, GeneratorExit):
                raise
            if cleanup is not failure:
                failure.add_note('Dataset delivery cleanup also failed: ' + str(cleanup))


def _checked_delivery(iterator, checked, *, batches):
    rows = 0
    failure = None
    try:
        for value in iterator:
            rows += _batch_row_count(value) if batches else 1
            yield value
    except GeneratorExit:
        raise
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            iterator.close()
        except BaseException as cleanup:
            if failure is None:
                raise
            if cleanup is not failure:
                failure.add_note('Dataset delivery cleanup also failed: ' + str(cleanup))
        if failure is None:
            checked.consumed(rows=rows)


def _run(executor: actions.ExecutionPort, spec: actions.Run):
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
    with _selected_executor(executor, spec.source), action("run", spec.source, spec.plan, arguments=arguments) as checked:
        request = make_action_request(executor, checked.source, checked.plan,
                                      kind="run", arguments=arguments)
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
