"""Agent-facing workflow.* operations, aligned with the single-project run.* operations.

Schema, argument validation and permission semantics live here; what the caller may do comes from the host it
passes (the terminal and Agents use ``LocalHost``; the Workbench passes its registry host). Running and resuming
need ``run_submit`` on every project the workflow involves, stopping needs ``run_control``, reading needs ``read``.
"""
from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

from demiflow.forge.platform import bounded_json
from demiflow.forge.schema import ForgeError

VERSION = 'demiflow_workflow_operations_v2'
ARGUMENT_BYTES = 256 * 1024


@dataclass(frozen=True)
class Field:
    kind: str
    required: bool = False
    minimum: int = 0
    maximum: int = 2**31 - 1
    nullable: bool = False

    def check(self, name, value):
        if value is None and self.nullable:
            return
        valid = (type(value) is str and 0 < len(value.encode()) <= 4096 if self.kind == 'text' else
                 type(value) is int and self.minimum <= value <= self.maximum if self.kind == 'int' else
                 type(value) is dict if self.kind == 'object' else
                 type(value) is dict and all(type(k) is str and type(v) is str and k and v for k, v in value.items())
                 if self.kind == 'pairs' else False)
        if not valid:
            raise ForgeError('Invalid workflow argument: ' + name, code='invalid_request')


@dataclass(frozen=True)
class OperationSpec:
    name: str
    fields: tuple[tuple[str, Field], ...]
    permission: str
    effects: str
    preconditions: str
    result: str
    retry: str
    tool_required: frozenset[str] = frozenset()

    def validate(self, arguments):
        if type(arguments) is not dict:
            raise ForgeError('Workflow arguments must be an object', code='invalid_request')
        fields = dict(self.fields)
        if arguments.keys() - fields.keys():
            raise ForgeError('Unknown workflow arguments', code='invalid_request')
        for key, field in self.fields:
            if field.required and key not in arguments:
                raise ForgeError(f'Missing workflow argument: {key}', code='invalid_request')
        for key, value in arguments.items():
            fields[key].check(key, value)
        try:
            bounded_json(arguments, ARGUMENT_BYTES)
        except (ValueError, TypeError, RecursionError) as exc:
            if isinstance(exc, ForgeError):
                raise
            raise ForgeError('Invalid workflow argument JSON', code='invalid_request') from exc
        return dict(arguments)


_RUN = ('wf_run_id', Field('text', required=True))
_ATTEMPT = ('attempt', Field('int', minimum=1, maximum=32, nullable=True))
_REUSE = ('reuse_runs', Field('pairs', nullable=True))

_CONTROL = ('expected_attempt', Field('int', required=True, minimum=1, maximum=32))
_REQUEST = ('request_id', Field('text', required=True))
_SPECS = (
    OperationSpec('request', (_REQUEST,), 'read', 'Read only.', 'Original request.',
        'Bound workflow identity.', 'Check the same request after disconnect.'),
    OperationSpec('reconcile', (_RUN, _CONTROL), 'run_control', 'Settle the stopped orchestrator and child receipts.',
        'No active orchestrator. Control permission on every involved project.', 'Current state or unresolved evidence.',
        'Inspect the same attempt before retrying.'),
    OperationSpec('validate', (('path', Field('text', required=True)),), 'read', 'Read only.',
        'A workflows/*.json file; every project path resolves to a Forge project.',
        'Declaration, resolved projects, permission diagnostics and graph; can_run tells whether run would be admitted.',
        'Validate again after editing the workflow or the projects it names.'),
    OperationSpec('run', (_REQUEST, ('path', Field('text', required=True)), ('inputs', Field('object', nullable=True)), _REUSE),
        'run_submit', 'Seal a workflow run and start its orchestrator; every node becomes a managed run.',
        'Validation passes; run_submit on every involved project; reused runs succeeded with the node entry.',
        'Workflow run view with wf_run_id and attempt 1; a started run is not a finished one.',
        'Use workflow.request with the original request ID. Never replace an uncertain submission.'),
    OperationSpec('status', (_RUN, _ATTEMPT), 'read', 'Read only.', 'Existing workflow run and attempt.',
        'Workflow run view: status, nodes, child run ids and recent events.', 'Read again with the same target.'),
    OperationSpec('list', (('workflow_path', Field('text', nullable=True)), ('offset', Field('int')),
                           ('limit', Field('int', minimum=1, maximum=100))), 'read', 'Read only.',
        'Bounded page of this project\'s workflow runs.', 'runs, total and paging fields.',
        'Page again from offset 0 when runs were added meanwhile.'),
    OperationSpec('logs', (_RUN, _ATTEMPT, ('offset', Field('int'))), 'read', 'Read only.',
        'Existing workflow run; byte offset into the selected attempt\'s orchestrator log.',
        'text, next_offset and truncated for one 64 KiB page.', 'Do not reuse an offset across attempts.'),
    OperationSpec('cancel', (_RUN, _CONTROL),
        'run_control', 'Request stopping the exact attempt and its active child runs.',
        'Current attempt equals expected_attempt; run_control on the involved projects.',
        'Workflow run view; a requested stop is not a confirmed exit.',
        'Query status of the same attempt after a disconnect; never follow a changed current attempt.',
        frozenset({'expected_attempt'})),
    OperationSpec('resume', (_RUN, _CONTROL, ('from_node', Field('text', nullable=True)), _REUSE), 'run_submit',
        'Create the next attempt, keep verified succeeded nodes and start a new orchestrator.',
        'No live orchestrator; every project path resolves to the same project as recorded; run_submit on each.',
        'Workflow run view of the new attempt.', 'Query status before resuming again; resume never reuses a live attempt.'),
)
OPERATIONS = MappingProxyType({spec.name: spec for spec in _SPECS})


def describe():
    """Bounded Agent-discoverable schema descriptions for all workflow.* tools."""
    result = []
    for spec in OPERATIONS.values():
        properties, required = {}, []
        for name, field in spec.fields:
            schema = {'text': {'type': 'string', 'minLength': 1, 'maxLength': 4096},
                      'int': {'type': 'integer', 'minimum': field.minimum, 'maximum': field.maximum},
                      'object': {'type': 'object'},
                      'pairs': {'type': 'object', 'additionalProperties': {'type': 'string'}}}[field.kind]
            if field.nullable:
                schema = {'anyOf': [schema, {'type': 'null'}]}
            properties[name] = schema
            if field.required or name in spec.tool_required:
                required.append(name)
        result.append(dict(name='workflow.' + spec.name, version=VERSION,
                           input_schema=dict(type='object', properties=properties, required=required,
                                             additionalProperties=False),
                           permission=spec.permission, effects=spec.effects, preconditions=spec.preconditions,
                           result=spec.result, retry=spec.retry, handler='workflow_operations.perform',
                           authority='The current host is rechecked on every call; this description grants no access.'))
    bounded_json(result, 24576)
    return result


def validate_tool_call(name, arguments):
    """Validate an Agent workflow.* tool call and return (operation_name, validated_arguments)."""
    if type(name) is not str or not name.startswith('workflow.') or name[9:] not in OPERATIONS:
        raise ForgeError('Unknown tool', code='invalid_request')
    operation = name[9:]
    validated = OPERATIONS[operation].validate(arguments)
    return operation, validated


def perform(operation, root, *, host=None, **arguments):
    """Run one validated workflow operation for ``root`` with the caller's host."""
    from demiflow.forge.workflows import manager

    if operation == 'request':
        return manager.workflow_request(root, arguments['request_id'], host=host)
    if operation == 'reconcile':
        return manager.reconcile_workflow_run(root, host=host, **arguments)
    if operation == 'validate':
        return manager.inspect_workflow(root, arguments['path'], host=host)
    if operation == 'run':
        return manager.start_workflow(root, arguments['path'], request_id=arguments['request_id'], inputs=arguments.get('inputs'),
                                      reuse_runs=arguments.get('reuse_runs'), host=host)
    if operation == 'status':
        return manager.show_workflow_run(root, arguments['wf_run_id'], host=host, attempt=arguments.get('attempt'))
    if operation == 'list':
        return manager.list_workflow_runs(root, host=host, workflow_path=arguments.get('workflow_path'),
                                          offset=arguments.get('offset', 0), limit=arguments.get('limit', 20))
    if operation == 'logs':
        return manager.workflow_log(root, arguments['wf_run_id'], host=host, attempt=arguments.get('attempt'),
                                    offset=arguments.get('offset', 0))
    if operation == 'cancel':
        return manager.cancel_workflow_run(root, arguments['wf_run_id'],
                                           expected_attempt=arguments['expected_attempt'], host=host)
    if operation == 'resume':
        return manager.resume_workflow_run(root, arguments['wf_run_id'], expected_attempt=arguments['expected_attempt'], from_node=arguments.get('from_node'),
                                           reuse_runs=arguments.get('reuse_runs'), host=host)
    raise ForgeError('Unknown workflow operation', code='invalid_request')


def invoke(name, root, arguments, *, host=None, perform=None):
    """Validate a workflow.* tool call and dispatch it once through the supplied perform callback."""
    operation, validated = validate_tool_call(name, arguments)
    if perform is None:
        raise ForgeError('Explicit perform callback is required', code='invalid_request')
    return perform(operation, root, host=host, **validated)
