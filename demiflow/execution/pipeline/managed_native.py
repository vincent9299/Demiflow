"""Host admission for a native Dataset flow, using the original run and driver.

The first graph is compiled exactly. Later consumers require the original closed
permission sequence and are compiled and sealed by the same native owners. No
receipt is fabricated to discover branches after an execution boundary.
"""

import inspect
from demiflow.execution.executors.plan_capture import CapturedAction
from contextlib import contextmanager
from dataclasses import replace
import json
from pathlib import Path

from demiflow.execution.pipeline.checked import _ExecutionObservations, _Consumption, _equal
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.pipeline.execution_config import ExecutionConfig

from demiflow.execution.contracts.pipeline import NATIVE_SUBMISSION_FORMAT as FORMAT
from demiflow.execution.contracts.pipeline import NATIVE_SEQUENCE_SUBMISSION_FORMAT, validate_action_permissions


def capture_managed_pipeline(entry, arguments, *, limits, explicit_limits=None, inherited_native_resources=None, on_compiled=None):
    """Compile a managed entry using the canonical runtime configuration type.

    ``limits`` and ``inherited_native_resources`` come from the trusted host's
    admission. The original capture owner receives their provenance separately
    from the configuration; neither value creates a run or grants resources.
    """
    execution = ExecutionConfig(workers=4, worker_mode='thread', partitions=1,
        batch_rows=limits['batch_rows'], block_size=limits['batch_rows'],
        memory_bytes=limits['memory_bytes'], native_resources=inherited_native_resources)
    try:
        return capture_pipeline(entry, arguments, on_compiled=on_compiled,
            _submission=True, limits=limits, explicit_limits=explicit_limits,
            execution=execution, _inherited_native_resources=execution.native_resources)
    except DataflowError as exc:
        # Host inspection returns a bounded admission rejection. It has not
        # started data/model execution; do not lose it as a worker crash.
        raise ValueError(str(exc)) from exc





def submission_contract(request, compiled, *, bounds, provider):
    """Project a runtime or passive declaration using its caller's provider.

    Runtime callers pass the original admitted host's provider; passive
    inspection passes its compile policy. Neither projection grants execution.
    """
    from demiflow.execution.contracts.dataflow import ActionRequest
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction
    if type(request) is ActionRequest:
        action_id = request.action.action_id
    elif type(request) is CompileAction:
        action_id = request.action_id
    else:
        raise DataflowError('INVALID_CONTRACT',
                            'Native submission requires an ActionRequest or CompileAction')
    return _submission_graph_contract(action_id, request.kind, compiled.graph,
                                      bounds=bounds, provider=provider)


def _submission_graph_contract(action_id, kind, graph, *, bounds, provider):
    """Project the same graph facts for capture, runtime and sealed validation."""
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.outputs.target_grants import graph_write_target
    if provider != 'local' or kind not in {
            'take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'}:
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                            'Managed native submission requires an ordinary Local consumer')
    outputs = [graph_write_target(node, action_id)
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
    return dict(format=FORMAT, action_id=action_id, kind=kind,
                graph=json.loads(wire), outputs=outputs, object_roots=sorted(object_roots),
                credential_names=sorted(credentials),
                **({'local_read_roots': sorted(read_roots)} if read_roots else {}))


def validate_native_submission(contract, *, limits):
    """Admit only a complete current first graph and its original closed facts."""
    from demiflow.execution.contracts.pipeline import NATIVE_CONSUMPTION_KINDS
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    if (type(contract) is not dict or contract.get('format') not in {FORMAT, NATIVE_SEQUENCE_SUBMISSION_FORMAT}
            or contract.get('action_id') != 'action-1' or contract.get('kind') not in NATIVE_CONSUMPTION_KINDS):
        raise ValueError('Historical or unknown managed execution contract is read-only; prepare a new native run')
    _, bounds = resolve_runtime_policy({}, limits, provider='local')
    try:
        graph = decode_wire_document(contract.get('graph'), type_name='DataflowGraph', bounds=bounds)
    except DataflowError as exc:
        raise ValueError(str(exc)) from exc
    terminal = next((node for node in graph.nodes if node.occurrence_id == graph.terminals[0]), None)
    if terminal is None or terminal.kernel.kind != contract['kind']:
        raise ValueError('Managed consumption differs from its sealed terminal')
    if graph.action_id != 'action-1':
        raise ValueError('Managed first graph belongs to another action')
    try:
        actual = _submission_graph_contract('action-1', contract['kind'], graph,
                                            bounds=bounds, provider='local')
    except DataflowError as exc:
        raise ValueError(str(exc)) from exc
    expected = dict(contract)
    if contract['format'] == NATIVE_SEQUENCE_SUBMISSION_FORMAT:
        permissions = validate_action_permissions(expected.pop('permissions'))
        if permissions['actions'][0]['kind'] != contract['kind']:
            raise ValueError('Managed first permission differs from its original consumption')
        expected['format'] = FORMAT
    _equal(actual, expected, 'sealed native submission facts')
    return None


class _NativeCheckedAction(_Consumption):
    def value(self, value):
        # Native result ownership and byte bounds are enforced by the original
        # consumer. Product telemetry does not copy its entire row collection.
        rows = len(value) if isinstance(value, list) else None
        self.owner.record(self.identity, 'consumed', {'rows': rows})
        self.completed = True
        if self.owner.sequence is not None:
            self.owner.values[self.owner.permission['declaration_ref']] = value

    def materialized(self, handle):
        super().materialized(handle)
        if self.owner.sequence is not None:
            self.owner.handles[id(handle)] = self.owner.permission['declaration_ref']

    def ran(self, result):
        super().ran(result)
        if self.owner.sequence is not None:
            from demiflow.execution.pipeline.run_context import current_run
            from demiflow.execution.outputs.target_grants import completed_write_values
            self.owner.values[self.owner.permission['declaration_ref']] = {
                'write_receipts': completed_write_values(current_run().journal, result)}


class NativeExecution(_ExecutionObservations):
    """Bind sealed native admission and required action receipts to one scope."""
    def __init__(self, *, contract, **kwargs):
        validate_native_submission(contract, limits=kwargs['limits'])
        self.contract = contract
        self.sequence = (validate_action_permissions(contract['permissions'])
                         if contract['format'] == NATIVE_SEQUENCE_SUBMISSION_FORMAT else None)
        self.permission = None
        self.declarations = ({row['id']: row for row in self.sequence['declarations']}
                             if self.sequence is not None else {})
        super().__init__(**kwargs)
        if self.sequence is not None:
            self.actions = [row['action_id'] for row in self.sequence['actions']]

    @contextmanager
    def action(self, kind, source, plan, spec, arguments=None):
        self.check_stop()
        if kind == 'from_items':
            # Literal construction is not an action, reservation or execution.
            yield _Consumption(None, None, source, plan)
            return
        if (self.active is not None or self.position >= len(self.actions)
                or self.sequence is None and (self.position != 0 or kind != self.contract['kind'])):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Flow reached an action outside its sealed native submission')
        if self.sequence is not None:
            from .sequence_admission import check_callsite, consumer_arguments, check_logical_declarations
            permission = self.sequence['actions'][self.position]
            _equal(kind, permission['kind'], 'sequential consumption kind')
            declaration = self.declarations[permission['declaration_ref']]
            check_callsite(declaration, self.source_root)
            _equal(arguments or {}, consumer_arguments(kind, declaration['arguments']),
                   permission['action_id'] + '.arguments')
            check_logical_declarations(source, plan, permission, self.declarations, self.values, self.handles,
                                       source_root=self.source_root, instances=self.instances)
            self.permission = permission
        action_id = self.actions[self.position]
        from demiflow.execution.pipeline.run_context import current_run
        self.active = action_id
        self.operation_id = identity([current_run().ref.run_id, action_id, 1])
        self.record(action_id, 'intent', dict(kind=kind, operation_id=self.operation_id))
        value = _NativeCheckedAction(self, action_id, source, plan)
        try:
            yield value
            if not value.completed:
                raise DataflowError('INVALID_CONTRACT', 'Native action returned without a receipt')
            self.position += 1
        except BaseException as exc:
            self.record(action_id, 'failed', dict(type=type(exc).__name__, message=str(exc)[:2048]))
            raise
        finally:
            self.active = self.operation_id = None
            self.permission = None

    def admit_compiled(self, request, compiled, *, bounds):
        actual = submission_contract(request, compiled, bounds=bounds,
                                     provider=request.worker_host_ref.provider)
        from demiflow.execution.outputs.target_grants import bind_write_grants, prepare_write_target
        permission_refs = None
        if self.sequence is None:
            _equal(actual, self.contract, 'full native compiled submission')
            targets = self.targets
        else:
            from .sequence_admission import consumer_arguments, check_sources, target_permissions
            if self.permission is None or request.action.action_id != self.permission['action_id']:
                raise DataflowError('FENCED', 'Compilation is outside the admitted consumption')
            declaration = self.declarations[self.permission['declaration_ref']]
            _equal(dict(request.arguments), consumer_arguments(request.kind, declaration['arguments'], compiled=True),
                   request.action.action_id + '.compiled_arguments')
            if self.position == 0:
                expected = {key: value for key, value in self.contract.items() if key != 'permissions'}
                expected['format'] = FORMAT
                _equal(actual, expected, 'first full native compiled submission')
            check_sources(compiled, self.permission, self.declarations, self.values, self.handles)
            expected_outputs = target_permissions(self.permission, self.declarations)
            if len(actual['outputs']) != len(expected_outputs):
                raise DataflowError('FENCED', 'Compiled write count differs from its passive permission')
            targets, permission_refs = {}, {}
            for output, expected in zip(actual['outputs'], expected_outputs):
                fields = {key: value for key, value in expected.items() if key != 'permission_ref'}
                _equal({key: output.get(key) for key in fields}, fields, 'sequential native target')
                ref = expected['permission_ref']
                prepared = (self.targets.get(output['uri']) if self.targets is not None
                            else prepare_write_target(expected))
                if prepared is None:
                    raise DataflowError('FENCED', 'Sequential target has no prepared host permission')
                _equal(prepared['output'], expected, 'prepared sequential native target')
                permission_refs[output['occurrence_id']] = ref
                targets[output['uri']] = dict(output={**output, 'permission_ref': ref}, baseline=prepared['baseline'])
            # Actual occurrence capacity is admitted in the same original
            # journal before source snapshots, worker dispatch or publication.
            request.action.context.journal.reserve_actions([row['occurrence_id'] for row in actual['outputs']])
        bind_write_grants(request.action, actual['outputs'], targets, permission_refs=permission_refs)
        terminal = compiled.graph.terminals[0]
        bindings = tuple(dict(occurrence_id=node.occurrence_id,
            report_node_id=request.action.action_id if node.occurrence_id == terminal else
                (permission_refs or {}).get(node.occurrence_id, node.occurrence_id),
            report_occurrence=0, logical_node_id=node.semantic_id, mode='execute')
            for node in (*compiled.graph.nodes, *compiled.graph.jobs))
        return replace(compiled, report_bindings=bindings)



def capture_pipeline(entry, arguments, *, on_compiled=None, limits=None, explicit_limits=None,
                     execution: ExecutionConfig | None = None, _submission=False,
                     _inherited_native_resources=None) -> "CapturedAction":
    """Compile the exact first action request from a trusted callable and kwargs.

    The original capture owner resolves passive compile inputs and uses the
    same native lowerer as execution. No placeholder receipt, source snapshot, physical
    placement, worker or completion fact is produced. The returned graph covers
    one action, never a claim about the rest of an arbitrary Python program.
    Optional host callback ``on_compiled(CompilationProvenance)`` runs once after
    final graph validation, before unwinding the active SDK call. It receives
    only bounded, process-local origin links; it never changes sealed identity.
    Budget exhaustion is reported as unavailable provenance. Callback errors
    propagate (capture context still resets); no success is fabricated.
    ``execution`` supplies the same immutable deployment declarations used by
    RunContext, without opening that context. The host-only inherited native
    values must match this configuration and remain separate provenance for
    the original compiler; they never grant runtime admission.
    """
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if not callable(entry) or type(arguments) is not dict:
        raise TypeError('capture_pipeline requires a callable and keyword arguments')
    if on_compiled is not None and not callable(on_compiled):
        raise TypeError('on_compiled must be a callable or None')
    if execution is not None and type(execution) is not ExecutionConfig:
        raise TypeError('capture execution must be an ExecutionConfig')
    options = {}
    if execution is not None:
        from demiflow.planning.dataflow_policy import execution_limits, PREFLIGHT_BOUNDS
        execution.validate_run_ceiling(execution_limits(limits), PREFLIGHT_BOUNDS)
        options['execution'] = execution
    if _inherited_native_resources is not None:
        from demiflow.planning.dataflow_policy import parse_native_resources
        inherited = parse_native_resources(_inherited_native_resources)
        if execution is None or execution.native_resources != inherited:
            raise ValueError('Inherited native resources must match the capture configuration')
        options['inherited_native_resources'] = execution.native_resources
    from demiflow.execution.executors.plan_capture import capture_scope, _Captured
    with capture_scope(on_compiled, limits=limits, explicit_limits=explicit_limits,
                       submission=_submission, **options) as capture:
        try:
            returned = entry(**arguments)
        except _Captured:
            if capture.result is not None:
                return capture.result
            raise
        if inspect.iscoroutine(returned) or inspect.isgenerator(returned):
            returned.close()
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'entry did not reach a Dataset action, or swallowed the planning boundary')
