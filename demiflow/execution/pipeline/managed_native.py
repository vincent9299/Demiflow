"""Host admission for a native Dataset flow, using the original run and driver.

The contract covers one compiled terminal and its entire upstream graph. It is
neither a Python analyser nor a second executor. Extra actions are rejected;
no receipt is fabricated to discover branches after an execution boundary.
"""

import inspect
from demiflow.execution.executors.plan_capture import CapturedAction
from contextlib import contextmanager
from dataclasses import replace
import json
from pathlib import Path

from demiflow.execution.pipeline.checked import CheckedExecution, CheckedAction, _equal
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity

from demiflow.execution.contracts.pipeline import NATIVE_SUBMISSION_FORMAT as FORMAT


def capture_managed_pipeline(entry, arguments, *, limits, explicit_limits=None, inherited_native_resources=None, on_compiled=None):
    from demiflow.execution.pipeline.local_kernel import local_execution
    def construct():
        with local_execution(worker_mode='thread', partitions=1, batch_rows=limits['batch_rows'],
                block_size=limits['batch_rows'], memory_bytes=limits['memory_bytes'],
                inherited_native_resources=inherited_native_resources):
            return entry(**arguments)
    try:
        return capture_pipeline(construct, {}, on_compiled=on_compiled,
                                _submission=True, limits=limits, explicit_limits=explicit_limits)
    except DataflowError as exc:
        # Host inspection returns a bounded admission rejection. It has not
        # started data/model execution; do not lose it as a worker crash.
        raise ValueError(str(exc)) from exc





def submission_contract(request, compiled, *, bounds):
    """Derive write grants from actual native declarations before any execution."""
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.outputs.target_grants import graph_write_target
    if request.provider != 'local' or request.kind not in {
            'take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'}:
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                            'Managed native submission requires an ordinary Local consumer')
    graph = compiled.graph
    outputs = [graph_write_target(node, request.action.action_id)
               for node in graph.nodes if node.kernel.kind == 'WriteOp']
    if len(outputs) > 32 or len({o['uri'] for o in outputs}) != len(outputs):
        raise DataflowError('INVALID_CONTRACT', 'Managed native outputs must be unique and bounded to 32')
    # A file's atomic publication stages in the original run-owned namespace
    # on that target filesystem. Seal this root before any worker starts so
    # host scratch accounting can include the exact owned namespace.
    object_roots = {str(Path(output['uri']).parent) for output in outputs
                    if output['target_kind'] == 'file'}
    credentials = set()
    read_roots = set()
    from demiflow.execution.contracts.filesystem_access import local_read_roots
    for node in graph.nodes:
        paths = node.kernel.configuration.get('local_read_roots')
        if paths is not None:
            read_roots.update(local_read_roots(paths))
            if len(read_roots) > 32:
                raise DataflowError('INVALID_CONTRACT', 'Managed native read roots exceed 32')
        if node.kernel.kind not in {'prompt', 'agent', 'embedding'}:
            continue
        config = node.kernel.configuration
        options = config.get('options', {})
        model = config.get('model', {})
        if not any(name in options for name in ('codex_exec', 'codex_agent', 'cli')):
            for name in ('api_key_env', 'base_url_env'):
                if model.get(name):
                    credentials.add(model[name])
        from collections.abc import Mapping
        if isinstance(options.get('cli'), Mapping):
            for env_name in options['cli'].get('env_passthrough') or ():
                if isinstance(env_name, str) and env_name:
                    credentials.add(env_name)
        if options.get('object_store'):
            object_roots.add(options['object_store'])
        for name in ('codex_exec', 'codex_agent', 'cli'):
            root = options.get(name, {}).get('artifact_store', {}).get('directory')
            if root:
                object_roots.add(root)
    if len(object_roots) > 32 or len(credentials) > 16:
        raise DataflowError('INVALID_CONTRACT', 'Managed native resources exceed the host contract')
    for root in object_roots:
        if not isinstance(root, str) or not Path(root).is_absolute() or str(Path(root).resolve()) != root:
            raise DataflowError('INVALID_CONTRACT', 'Native object store must have a canonical local root')
    # Full wire equality includes configuration, bounds, resources, ports and
    # code identities. dag_id alone is never the admission comparison.
    wire = encode_wire(graph, type_name='DataflowGraph', bounds=bounds).decode()
    return dict(format=FORMAT, action_id=request.action.action_id, kind=request.kind,
                graph=json.loads(wire), outputs=outputs, object_roots=sorted(object_roots),
                credential_names=sorted(credentials),
                **({'local_read_roots': sorted(read_roots)} if read_roots else {}))


class _NativeCheckedAction(CheckedAction):
    def value(self, value):
        # Native result ownership and byte bounds are enforced by the original
        # consumer. Product telemetry does not copy its entire row collection.
        rows = len(value) if isinstance(value, list) else None
        self.owner.record(self.identity, 'consumed', {'rows': rows})
        self.owner.progress((self.identity, self.identity, 0), calls=1,
                            **({} if rows is None else {'rows_output': rows}))
        self.completed = True


class NativeExecution(CheckedExecution):
    """Attach native admission to the existing checked observation/receipt sink."""
    def __init__(self, *, contract, **kwargs):
        if contract.get('format') != FORMAT:
            raise ValueError('Unknown managed native contract')
        self.contract = contract
        self.guard_count = 0
        super().__init__(**kwargs)

    @contextmanager
    def action(self, kind, source, plan, spec, arguments=None):
        self.check_stop()
        if kind == 'from_items':
            # Literal construction is not an action, reservation or execution.
            yield CheckedAction(None, None, source, plan)
            return
        if kind == 'require' and source is None and plan is None:
            # Business prerequisites/result assertions use the original native
            # action journal, without consuming the compiled Dataset action ID.
            self.guard_count += 1
            if self.guard_count > 32:
                raise DataflowError('INVALID_CONTRACT', 'Native prerequisite count exceeds 32')
            yield CheckedAction(None, 'guard-' + str(self.guard_count), None, None)
            return
        if self.active is not None or self.position != 0 or kind != self.contract['kind']:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Flow reached an action outside its sealed native submission')
        action_id = self.contract['action_id']
        from demiflow.execution.pipeline.run_context import current_run
        self.active = self.matching_action = action_id
        self.operation_id = identity([current_run().ref.run_id, action_id, 1])
        self.observations.clear()
        for node in self.nodes:
            self._match(node)
        self.record(action_id, 'intent', dict(kind=kind, operation_id=self.operation_id))
        value = _NativeCheckedAction(self, action_id, source, plan)
        try:
            yield value
            if not value.completed:
                raise DataflowError('INVALID_CONTRACT', 'Native action returned without a receipt')
            self.position += 1
            self.flush_observations(final=True, succeeded=True)
        except BaseException as exc:
            self.record(action_id, 'failed', dict(type=type(exc).__name__, message=str(exc)[:2048]))
            self.flush_observations(final=True)
            raise
        finally:
            self.active = self.operation_id = None

    def admit_compiled(self, request, compiled, *, bounds):
        actual = submission_contract(request, compiled, bounds=bounds)
        _equal(actual, self.contract, 'full native compiled submission')
        from demiflow.execution.outputs.target_grants import bind_write_grants
        bind_write_grants(request.action, actual['outputs'], self.targets)
        terminal = compiled.graph.terminals[0]
        bindings = tuple(dict(occurrence_id=node.occurrence_id,
            report_node_id=request.action.action_id if node.occurrence_id == terminal else node.occurrence_id,
            report_occurrence=0, logical_node_id=node.semantic_id, mode='execute')
            for node in (*compiled.graph.nodes, *compiled.graph.jobs))
        return replace(compiled, report_bindings=bindings)



def capture_pipeline(entry, arguments, *, on_compiled=None, limits=None, explicit_limits=None, _submission=False) -> "CapturedAction":
    """Compile the exact first action request from a trusted callable and kwargs.

    The same make_action_request/resolve_action_runtime/lower_action functions
    are used by execution. No placeholder receipt, source snapshot, physical
    placement, worker or completion fact is produced. The returned graph covers
    one action, never a claim about the rest of an arbitrary Python program.
    Optional host callback ``on_compiled(CompilationProvenance)`` runs once after
    final graph validation, before unwinding the active SDK call. It receives
    only bounded, process-local origin links; it never changes sealed identity.
    Budget exhaustion is reported as unavailable provenance. Callback errors
    propagate (capture context still resets); no success is fabricated.
    """
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if not callable(entry) or type(arguments) is not dict:
        raise TypeError('capture_pipeline requires a callable and keyword arguments')
    if on_compiled is not None and not callable(on_compiled):
        raise TypeError('on_compiled must be a callable or None')
    from demiflow.execution.executors.plan_capture import capture_scope, _Captured
    with capture_scope(on_compiled, limits=limits, explicit_limits=explicit_limits, submission=_submission) as capture:
        try:
            returned = entry(**arguments)
        except _Captured:
            if capture.result is not None:
                return capture.result
            raise
        if inspect.iscoroutine(returned) or inspect.isgenerator(returned):
            returned.close()
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'entry did not reach a Dataset action, or swallowed the planning boundary')
