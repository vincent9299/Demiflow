"""Passive write declarations and original target baselines for host admission.

Hosts grant the actual compiled target. The original run source binding carries
that immutable grant to the ordinary target adapter; it is not a second commit
or recovery authority.
"""
from pathlib import Path

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document


def graph_write_target(node, action_id):
    config = thaw_json(node.kernel.configuration)
    kind = config['target_kind']
    if kind == 'file':
        from demiflow.data.datasink import FileWriteTarget
        target = FileWriteTarget.from_arguments(config['target'])
        uri, schema, expected = target.path, None, None
    elif kind in {'lance_batch', 'lance_whole', 'lance_schema_merge'}:
        from .lance_sink import spec_from_identity
        from demiflow.lance.schema import schema_identity
        target = spec_from_identity(config['target'])
        if target.storage_options:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed output requires a local target')
        uri, expected = target.uri, target.expected_version
        schema = schema_identity(target.schema) if target.schema is not None else None
    else:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed output has no target admission adapter')
    path = Path(uri)
    if not path.is_absolute() or str(path.resolve()) != str(uri):
        raise DataflowError('INVALID_CONTRACT', 'Managed output requires a canonical local target')
    return dict(node_id=node.occurrence_id, occurrence_id=node.occurrence_id,
                parent_action_id=action_id, uri=str(uri), target_kind=kind,
                target=config['target'], mode=config['mode'], commit_scope=config['commit_scope'],
                expected_version=expected, schema_identity=schema)


def prepare_write_target(output):
    """Read one bounded local baseline; never create a target, sink or journal."""
    path = Path(output['uri'])
    if not path.is_absolute() or any(p.is_symlink() for p in (path, *path.parents)):
        raise DataflowError('INVALID_CONTRACT', 'Managed target contains a symlink or relative path')
    if output['target_kind'] == 'file':
        from .file_sink import _info
        baseline = _info(path)
    else:
        from demiflow.lance.storage import inspect_lance
        from demiflow.errors import LanceResourceNotFound
        try:
            baseline = inspect_lance(str(path)).resolved_version
        except LanceResourceNotFound:
            baseline = None
    if output['mode'] == 'create' and baseline is not None:
        raise DataflowError('SOURCE_CHANGED', 'Create target already exists')
    if output['expected_version'] is not None and output['expected_version'] != baseline:
        raise DataflowError('SOURCE_CHANGED', 'Prepared target CAS baseline changed')
    return dict(output=output, baseline=baseline)


def bind_write_grants(action, outputs, targets):
    """Keep prepared host grants in the original action's source-binding ledger."""
    if targets is None:
        targets = {output['uri']: prepare_write_target(output) for output in outputs}
    if set(targets) != {output['uri'] for output in outputs}:
        raise DataflowError('FENCED', 'Host target grants differ from the sealed write occurrences')
    grants = {}
    for output in outputs:
        grant = targets[output['uri']]
        if type(grant) is not dict or set(grant) != {'output', 'baseline'} or grant['output'] != output:
            raise DataflowError('FENCED', 'Host write grant differs from its original declaration')
        grants[output['occurrence_id']] = grant
    document(grants, action.context.limits['max_control_bytes'])
    action.context.journal.bind_source(action.context.fence, action.action_id + '-write-target-grants', grants)


def check_write_grant(run, action_id, occurrence, binding, *, kind):
    """Compare the adapter's original baseline, including on cold recovery."""
    grants = run.journal.source_binding(action_id + '-write-target-grants')
    if grants is None:
        return  # Direct SDK execution has no additional host admission layer.
    grant = grants.get(occurrence)
    baseline = binding['baseline'] if kind == 'file' else binding['base_version']
    if grant is None or baseline != grant['baseline']:
        raise DataflowError('SOURCE_CHANGED', 'Write target changed since host preparation')
