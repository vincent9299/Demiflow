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
    return dict(node_id=node.occurrence_id, occurrence_id=node.occurrence_id,
                parent_action_id=action_id, **_write_target_fields(config))


def _write_target_fields(config):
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
    return dict(uri=str(uri), target_kind=kind,
                target=config['target'], mode=config['mode'], commit_scope=config['commit_scope'],
                expected_version=expected, schema_identity=schema)


def describe_write_permission(arguments, *, action_id, permission_ref):
    """Describe an admitted passive target without creating an occurrence/grant.

    The original native declaration validates its capabilities. Actual WriteOp
    identity and target admission still happen at compilation and preparation.
    """
    from demiflow.data.plan import WriteOp
    from demiflow.lance.model import LanceWriteSpec
    from demiflow.lance.schema import build_schema
    from demiflow.lance.flow_contract import normalize_dataset_write
    from demiflow.execution.compiler_support.dataflow_native import graph_write_configuration
    arguments = normalize_dataset_write(arguments)
    declaration = arguments['target']
    if declaration.get('native_declaration') != 'lance_write_spec':
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed sequence target has no passive native declaration')
    fields = dict(declaration['value'])
    if fields['schema'] is not None:
        fields['schema'] = build_schema(fields['schema']['schema_declaration'])
    target = LanceWriteSpec(**fields)
    # Selection presence is all this capability query needs; no business
    # predicate is imported, reconstructed or called.
    from demiflow.data.native_options import parse_native_options
    on = arguments.get('on')
    operation = WriteOp(target=target, mode=arguments['mode'],
        on=(on,) if type(on) is str else tuple(on or ()),
        when_not_matched=arguments.get('when_not_matched', 'error'),
        native_options=parse_native_options(arguments.get('backend_options'), family='sink'),
        request_policy=arguments.get('request_policy'), when=arguments.get('when'),
        output_ref=arguments.get('output_ref'))
    return dict(permission_ref=permission_ref, parent_action_id=action_id,
                **_write_target_fields(graph_write_configuration(operation)))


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


def bind_write_grants(action, outputs, targets, *, permission_refs=None):
    """Keep prepared host grants in the original action's source-binding ledger."""
    if targets is None:
        prior = action.context.journal.source_binding(action.action_id + '-write-target-grants')
        targets = ({grant['output']['uri']: grant for grant in prior.values()} if prior is not None
                   else {output['uri']: prepare_write_target(output) for output in outputs})
    if set(targets) != {output['uri'] for output in outputs}:
        raise DataflowError('FENCED', 'Host target grants differ from the sealed write occurrences')
    grants = {}
    for output in outputs:
        grant = targets[output['uri']]
        expected = ({**output, 'permission_ref': permission_refs[output['occurrence_id']]}
                    if permission_refs is not None else output)
        if type(grant) is not dict or set(grant) != {'output', 'baseline'} or grant['output'] != expected:
            raise DataflowError('FENCED', 'Host write grant differs from its original declaration')
        grants[output['occurrence_id']] = grant
    document(grants, action.context.limits['max_control_bytes'])
    action.context.journal.bind_source(action.context.fence, action.action_id + '-write-target-grants', grants)


def completed_write_values(journal, result):
    """Project permitted scalar values from the original parent/occurrence ACKs.

    No target inspection or publication happens here. A no-effect ACK remains a
    valid completion but supplies no table version for a later read.
    """
    from demiflow.execution.journal.dataflow_stage_facts import confirmed_write_receipts
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    from demiflow.lance.model import LanceWriteReceipt
    grants = journal.source_binding(result.action_id + '-write-target-grants') or {}
    occurrences = {}
    for occurrence, grant in grants.items():
        output = grant['output']
        if (output.get('occurrence_id') != occurrence or output.get('node_id') != occurrence
                or output.get('parent_action_id') != result.action_id or 'permission_ref' not in output):
            raise DataflowError('FENCED', 'Run receipt has no original sequential target binding')
        occurrences[occurrence] = output['commit_scope']
    actual = thaw_json(result.write_receipts)
    confirmed = confirmed_write_receipts(journal, result.action_id, occurrences, bounds=sealed_read_bounds())
    if set(actual) != set(grants) or actual != confirmed:
        raise DataflowError('FENCED', 'Run receipts differ from the original parent/occurrence ACKs')
    values = {}
    for occurrence, receipt in confirmed.items():
        output = grants[occurrence]['output']
        if (output['target_kind'] != 'lance_whole' or receipt['status'] != 'committed'
                or receipt['data'].get('no_effect')):
            continue
        parsed = LanceWriteReceipt.from_dict(receipt['data'])
        if parsed.uri != output['uri']:
            raise DataflowError('FENCED', 'Run receipt changed its permitted target')
        reference = output['permission_ref']
        if reference in values:
            raise DataflowError('FENCED', 'Receipt permission is not a unique original occurrence')
        values[reference] = {name: getattr(parsed, name)
                            for name in ('committed_version', 'written_rows', 'input_rows')}
    return values


def check_write_grant(run, action_id, occurrence, binding, *, kind):
    """Compare the adapter's original baseline, including on cold recovery."""
    grants = run.journal.source_binding(action_id + '-write-target-grants')
    if grants is None:
        return  # Direct SDK execution has no additional host admission layer.
    if binding is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed output has no target admission adapter')
    grant = grants.get(occurrence)
    baseline = binding['baseline'] if kind == 'file' else binding['base_version']
    if grant is None or baseline != grant['baseline']:
        raise DataflowError('SOURCE_CHANGED', 'Write target changed since host preparation')


def inspect_write_fact(action, output, entry, fact, *, check_stop=None):
    """Inspect only the original prepared adapter; never prepare or commit."""
    from demiflow.execution.checkpoint.commit import commit_write_context
    from demiflow.execution.contracts.errors import PublicationMismatch
    declaration = entry['declaration']
    if (declaration['node_id'] != output['occurrence_id']
            or declaration['request']['scope'] != output['commit_scope']):
        raise PublicationMismatch('Write scope differs from the target occurrence')
    context = commit_write_context(action, fact['commit_id'])
    prepared = fact['prepared']['sinks']
    from .object_sink import inspect_write_preparation
    if output['commit_scope'] == 'batch':
        from .lance_sink import _BatchSink
        sink_id = output['occurrence_id']
        sink = _BatchSink(action, declaration)
    else:
        if declaration['target'] != output['target'] or declaration['options']['mode'] != output['mode']:
            raise PublicationMismatch('Whole write differs from its sealed target')
        sink_id = 'file' if output['target_kind'] == 'file' else 'lance'
        from .object_sink import is_object_write_preparation
        original = prepared[sink_id]
        rows = original['rows'] if is_object_write_preparation(original) else original
        if rows.get('schema') == 'demiflow.empty-write-selection.v1':
            from .write_projection import NoEffectSink
            if output['mode'] in {'create', 'overwrite'}:
                raise PublicationMismatch('Required empty target effect has no native preparation')
            sink = NoEffectSink(action, sink_id)
        elif output['target_kind'] == 'file':
            from .file_sink import PreparedFileInspection
            sink = PreparedFileInspection(output['target'], check_stop=check_stop)
        else:
            from .lance_sink import LanceSink, spec_from_identity
            sink = LanceSink(action, spec_from_identity(declaration['target']))
    return inspect_write_preparation(action, sink, prepared[sink_id], context,
                                     parent_action_id=output['parent_action_id'])


def verify_write_fact(action, output, entry, fact, *, require_current_head, deadline, metadata_reader, check_deadline):
    """Verify a fixed original receipt against native target evidence."""
    from demiflow.execution.contracts.errors import PublicationMismatch
    from .lance_sink import _validate_metadata
    from demiflow.lance.preview import snapshot_metadata
    from demiflow.lance.model import LanceWriteReceipt
    from demiflow.lance.storage import inspect_lance
    check_deadline(deadline)
    receipt = entry['receipt']
    if (receipt is None or receipt['status'] != 'committed'
            or receipt['commit_id'] != fact['commit_id']):
        raise PublicationMismatch('Graph write has no original committed receipt')
    original = inspect_write_fact(action, output, entry, fact, check_stop=lambda: check_deadline(deadline))
    if original != receipt:
        raise PublicationMismatch('Graph write receipt differs from original prepared evidence')
    if (output['commit_scope'] == 'whole'
            and receipt['data'].get('no_effect') == {'reason': 'empty_selection'}):
        return None
    if output['target_kind'] == 'file':
        data = receipt['data']
        return dict(kind='file', uri=data['path'], row_count=data['rows'],
                    reference=dict(format='demiflow.file_result.v1', file_format=data['format'],
                                   **{k: v for k, v in data.items() if k != 'format'}))
    native = receipt['data'].get('native') if output['commit_scope'] == 'batch' else receipt
    reference = receipt['data'].get('reference') if output['commit_scope'] == 'batch' else None
    if native is None:
        # An unchanged existing target is not an output published by this run.
        # Resume admission must still verify the original host target grant.
        return None
    parsed = LanceWriteReceipt.from_dict(native['data']) if native is not None else None
    uri = parsed.uri if parsed is not None else reference['uri']
    version = parsed.committed_version if parsed is not None else reference['version']
    if uri != output['uri']:
        raise PublicationMismatch('Graph write receipt changed its original target')
    actual = (metadata_reader or snapshot_metadata)(uri, version)
    _validate_metadata(actual, version)
    if parsed is not None and actual['schema_hash'] != parsed.schema_hash:
        raise PublicationMismatch('Graph write schema differs from the original receipt')
    # input_rows/written_rows are this invocation's contribution, not the total
    # size of an appended/merged table. Its fixed-version metadata owns that size.
    if require_current_head and inspect_lance(uri).resolved_version != version:
        raise PublicationMismatch('Output head differs from its original owned version')
    check_deadline(deadline)
    return dict(kind='lance', uri=uri, version=version, schema_hash=actual['schema_hash'],
                schema_identity=actual['schema_identity'], row_count=actual['row_count'],
                reference=dict(uri=uri, version=version))
