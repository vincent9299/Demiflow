"""Physical Dataset execution protocol."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from threading import RLock
from demiflow.data.execution_contract import InputSpec
from demiflow.execution.sources.materialized_input import build_input_handle

from typing import Any, TYPE_CHECKING

from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import SourcePlan
from demiflow.data.stats import ExecutionMetadata

if TYPE_CHECKING:
    from demiflow.data.execution_contract import ActionSpec, InputSpec
    from demiflow.execution.pipeline.execution_config import ExecutionConfig


class DatasetExecutor:
    NAME = ""

    def __init__(self):
        """Observe an already active run for passive declaration composition."""
        from demiflow.execution.pipeline.run_context import current_run
        run = current_run()
        self._declaration_run = run.ref if run is not None else None
        self._run_context_binding = getattr(run, 'execution_binding', None)
        self._scope_lock = RLock()
        self._borrow_count = 0
        self._borrow_original = None
        self._configuration_from_run = run is not None
        self._execution_config = getattr(run, 'execution', None)

    @property
    def execution_config(self) -> ExecutionConfig | None:
        """Original frozen configuration; reading it grants no host authority."""
        return self._execution_config

    @property
    def execution_binding(self) -> tuple | None:
        """Original run/attempt/fence/configuration identity, if bound."""
        with self._scope_lock:
            return self._run_context_binding

    @contextmanager
    def borrow_declaration_scope(self, reference, *, execution_binding, execution):
        """Borrow an admitted run binding without taking ownership of this port."""
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError, RunRef
        from demiflow.execution.pipeline.run_context import current_run

        run = current_run()
        if (type(reference) is not RunRef or run is None or not run.active
                or run._closing or run.ref != reference
                or execution_binding is None or execution_binding != run.execution_binding
                or execution is not run.execution or execution != self.execution_config):
            raise RecoveryContractError('Dataset executor borrow requires the original run and configuration')
        with self._scope_lock:
            previous = (self._declaration_run, self._run_context_binding)
            if ((previous[0] is not None and previous[0] != reference)
                    or (previous[1] is not None and previous[1] != execution_binding)):
                raise RecoveryContractError('Dataset executor belongs to another run attempt')
            if self._borrow_count == 0:
                self._borrow_original = previous
            self._declaration_run, self._run_context_binding = reference, execution_binding
            self._borrow_count += 1
        try:
            yield
        finally:
            with self._scope_lock:
                self._borrow_count -= 1
                if self._borrow_count == 0:
                    self._declaration_run, self._run_context_binding = self._borrow_original
                    self._borrow_original = None

    def bind_declaration_scope(self, reference, *, execution_binding=None):
        """Bind this original host port to its owner's already admitted run.

        Composition reads this identity only. It grants no action permission,
        does not start a run, and cannot rebind a port to another run.
        """
        from demiflow.execution.contracts.recovery_contract import RunRef
        if type(reference) is not RunRef:
            raise TypeError('Declaration scope needs its original RunRef')
        if execution_binding is not None and (
                type(execution_binding) is not tuple or len(execution_binding) != 4
                or execution_binding[0] != reference.run_id):
            raise ValueError('Declaration scope requires its original run binding')
        with self._scope_lock:
            if self._borrow_count:
                raise ValueError('Cannot permanently bind a borrowed Dataset executor')
            previous = self._declaration_run
            if previous is not None and previous != reference:
                raise ValueError('Dataset executor is already bound to another declaration scope')
            previous_binding = self._run_context_binding
            if previous_binding is not None and previous_binding != execution_binding:
                raise ValueError('Dataset executor is already bound to another run attempt')
            self._declaration_run = reference
            self._run_context_binding = execution_binding

    @property
    def declaration_scope(self):
        """Passive scope identity shared by independently created public readers."""
        binding = getattr(self, '_run_context_binding', None)
        return ('run', binding) if binding is not None else (
            self.NAME, self.resource_root, getattr(self, '_declaration_run', None))

    def execute(self, request: ActionSpec):
        """Run one SDK action through the execution-owned lifecycle."""
        from demiflow.execution.executors.dataset_runtime import execute_action
        _validate_declaration_scope(self, request.source)
        return execute_action(self, request)

    def prepare_input(self, request: InputSpec):
        if request.kind == 'public_items':
            handle, _ = prepare_public_items(request, select_executor=lambda: self)
            return handle
        if request.kind == 'items':
            if not isinstance(request.value, list) or isinstance(request.value, Iterator):
                raise TypeError('from_items requires a materialized list')
            value = list(request.value)
        else:
            value = request.value
        return build_input_handle(value, format=request.kind,
                                  override_num_blocks=request.override_num_blocks)

    def plan(
        self, source: SourcePlan, plan: LogicalPlan, action_kind: str, *,
        terminal_category: str = "action", terminal_native_options=None,
        source_parallelism_cap: int | None = None,
        terminal_parallelism_cap: int | None = None,
    ):
        raise NotImplementedError

    def schema(self, source: SourcePlan, plan: LogicalPlan) -> Any | None:
        """Infer already-declared structure without starting or reading a run."""
        from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileDefaults, CompileInputs
        from demiflow.execution.compiler_support.dataflow_schema import node_schemas
        from demiflow.execution.sources.materialized_input import literal_schema
        from demiflow.planning.dataflow_compile import lower_action
        from demiflow.planning.dataflow_configuration import _SCHEMA_ONLY
        from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS

        from .plan_capture import current_capture
        capture = current_capture()
        config = _execution_configuration(self, capture.context if capture is not None else None)
        defaults = CompileDefaults(batch_rows=config.batch_rows,
            block_size=config.block_size, partitions=config.partitions)
        inputs = CompileInputs(defaults=defaults, report=None, source_schema=literal_schema,
                               node_groups=config.node_groups)
        compiled = lower_action(None, source=source, plan=plan, bounds=PREFLIGHT_BOUNDS,
                                inputs=inputs, _configuration_purpose=_SCHEMA_ONLY)
        return node_schemas(compiled.graph, None, bounds=PREFLIGHT_BOUNDS).get(compiled.schema_result_occurrence)

    def num_blocks(self, source: SourcePlan, plan: LogicalPlan) -> int:
        raise NotImplementedError

    def stats(self, source: SourcePlan, plan: LogicalPlan) -> str:
        raise NotImplementedError

    def execution_metadata(
        self, source: SourcePlan, plan: LogicalPlan,
    ) -> ExecutionMetadata | None:
        return None

    def close(self) -> None:
        pass


def _execution_configuration(executor, context=None):
    """Select one original context/port configuration, then canonical defaults."""
    config = getattr(context, 'execution', None)
    if config is None and executor is not None:
        config = executor.execution_config
    if config is None:
        from demiflow.execution.pipeline.execution_config import ExecutionConfig
        config = ExecutionConfig()
    return config


def _validate_declaration_scope(executor, source):
    """Check the original run binding before any action admission or dispatch."""
    from demiflow.data.sources import MaterializedSource
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    from demiflow.execution.pipeline.run_context import current_run
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    independent = type(source) is MaterializedSource and type(source.handle) is StoredMaterializedHandle
    binding = getattr(executor, '_run_context_binding', None)
    if binding is not None and binding != getattr(current_run(), 'execution_binding', None):
        if not independent:
            raise DataflowError('INVALID_CONTRACT', 'Dataset belongs to another or closed run attempt')
        source.handle._check_open()
    return independent


def prepare_public_items(request: InputSpec, *, select_executor):
    """Keep validation/capture before default-host assembly, as in the public reader.

    The selector is the reader's private assembly callback, never an ActionSpec
    field or a caller-controlled validation policy. It runs only after checked
    admission, preserving the original validation and capture ordering.
    """
    from demiflow.execution.pipeline.checked import action, current
    from demiflow.data.runtime_contract import check_size

    if request.kind != 'public_items':
        raise ValueError('prepare_public_items requires the public items request')
    items = request.value
    if current() is not None:
        if type(items) is not list or not 1 <= len(items) <= 128:
            raise ValueError('Managed from_items requires 1..128 explicit summary rows')
        check_size(items, 256 * 1024)
    handle = None
    try:
        with action('from_items', None, None, arguments={'items': items}) as checked:
            executor = select_executor()
            handle = executor.prepare_input(InputSpec('items', items, request.override_num_blocks))
            checked.materialized(handle)
        return handle, executor
    except BaseException as failure:
        _release_unreturned_materialized(handle, failure)
        raise


def _release_unreturned_materialized(handle, failure):
    """Return this SDK handoff's ownership when no caller received the handle."""
    if handle is not None:
        try:
            handle.release()
        except BaseException as cleanup:
            if cleanup is not failure:
                failure.add_note('Unreturned materialized result release also failed: ' + str(cleanup))
