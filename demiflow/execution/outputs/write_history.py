"""Read-only output projections over the original selected journal records.

The journal owns record selection and fences. This module alone understands
native target and receipt grammars; these helpers never publish or recover a write.
"""
from collections.abc import Mapping

from demiflow.execution.contracts.errors import PublicationMismatch
from demiflow.execution.contracts.record_codec import _json_shape


def confirmed_private_artifact_reference(artifact, *, declaration, commit, bounds):
    """Project an original ACK's native receipt file, without opening a writer.

    15 selects the original inventory row, declaration and commit; 13 verifies
    that ACK and uses 14 to read the returned immutable byte reference. This
    projection alone proves neither physical presence nor permission to resume.
    Unknown formats and unconfirmed staging files remain unresolved.
    """
    from hashlib import sha256
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.contracts.recovery_contract import document, identifier
    from .manifests import (COMBINED_SCHEMA, PUBLICATION_SCHEMA, PUBLICATION_MEDIA,
                            validate_combined_manifest)

    def corrupt(message):
        raise DataflowError('CORRUPT_ARTIFACT', message)

    for value in (artifact, declaration, commit):
        if not isinstance(value, Mapping):
            corrupt('Private output proof requires original journal documents')
        _json_shape(value, bounds.max_control_bytes)
    if (commit.get('status') != 'acked' or
            (artifact.get('commit_id') or artifact.get('reference_commit_id')) != commit.get('commit_id')):
        return None
    commit_id = identifier(commit['commit_id'])
    action_id = identifier(commit['action_id'])
    prepared = commit.get('prepared')
    receipts = commit.get('receipts')
    intent = commit.get('intent')
    if (not isinstance(prepared, Mapping) or not isinstance(prepared.get('sinks'), Mapping)
            or not isinstance(receipts, Mapping) or not isinstance(intent, Mapping)
            or type(intent.get('sinks')) not in (list, tuple)
            or any(type(item) is not str for item in intent['sinks'])
            or len(intent['sinks']) != len(set(intent['sinks']))
            or set(intent['sinks']) != set(prepared['sinks'])
            or set(receipts) != set(prepared['sinks'])):
        corrupt('Confirmed private output lost its original sink participants')
    if declaration.get('kind') == 'fixed_dataset':
        from pathlib import PurePosixPath
        target = declaration.get('target')
        if (set(declaration) != {'kind', 'input', 'target', 'source'}
                or any(type(declaration.get(key)) is not str or len(declaration[key]) != 64
                    or any(ch not in '0123456789abcdef' for ch in declaration[key]) for key in ('input', 'source'))
                or type(target) is not str or not PurePosixPath(target).is_absolute()
                or '..' in PurePosixPath(target).parts
                or PurePosixPath(target).parts[-3:] != ('materializations', 'fixed-datasets', declaration['input'])
                or intent.get('position') != dict(source_id=declaration['source'], next_ordinal=1)
                or set(prepared['sinks']) != {'lance'}):
            corrupt('Confirmed training input changed its original fixed publication')
    for sink_id, value in prepared['sinks'].items():
        identifier(sink_id)
        from .object_sink import is_object_write_preparation
        if is_object_write_preparation(value):
            if value['scope_id'] != action_id or value['parent_action_id'] == action_id:
                corrupt('Private row preparation changed its original object write scope')
            # Write-scope object envelopes preserve the native row receipt.
            # Their object custody is verified by write_material_roots first.
            value = value['rows']
        native = _confirmed_file_preparation(artifact, declaration=declaration,
            prepared=value, receipt=receipts[sink_id], commit_id=commit_id,
            action_id=action_id, sink_id=sink_id)
        if native is not None:
            return native
        native = _confirmed_lance_preparation(artifact, declaration=declaration,
            prepared=value, receipt=receipts[sink_id], commit_id=commit_id,
            action_id=action_id, sink_id=sink_id)
        if native is not None:
            return native
        path = 'materializations/dataflow-sinks/' + sink_id + '/.receipts/' + commit_id + '.json'
        if artifact.get('path') != path:
            continue
        # This closed native producer format, not its path, establishes what
        # bytes the original sink could have published for this exact ACK.
        if (not isinstance(value, Mapping)
                or set(value) != {'ref', 'sink_id', 'rows', 'bytes', 'manifest'}
                or not isinstance(value['manifest'], dict)
                or value['manifest'].get('schema') != COMBINED_SCHEMA):
            return None
        size, _ = _json_shape(value, bounds.max_control_bytes)
        admit_workspace(4096 + size * 8, bounds)
        manifest = value['manifest']
        validate_combined_manifest(manifest, action_id=action_id, sink_id=sink_id,
                                   bounds=bounds, kind='cumulative')
        if (value['sink_id'] != sink_id
                or type(value['rows']) is not int or type(value['bytes']) is not int
                or (value['rows'], value['bytes']) != (manifest['total_rows'], manifest['total_bytes'])):
            corrupt('Confirmed private output changed its original preparation')
        ref = ArtifactRef(**value['ref'])
        publication = document(dict(schema=PUBLICATION_SCHEMA, sink_id=sink_id,
            commit_id=commit_id, manifest=manifest), bounds.max_control_bytes)
        if (ref.media_type != PUBLICATION_MEDIA or ref.size_bytes != len(publication)
                or ref.digest != sha256(publication).hexdigest()):
            corrupt('Confirmed private receipt has another publication identity')
        expected = dict(commit_id=commit_id, sink_id=sink_id, status='committed',
                        data=dict(ref=value['ref'], rows=value['rows'], bytes=value['bytes']))
        if receipts[sink_id] != expected:
            corrupt('Confirmed private receipt differs from its original ACK')
        raw = document(expected, bounds.max_control_bytes)
        if type(artifact.get('bytes')) is not int or artifact['bytes'] != len(raw):
            corrupt('Confirmed private receipt changed its registered size')
        return dict(path=path, bytes=len(raw), sha256=sha256(raw).hexdigest())
    return None


def _confirmed_file_preparation(artifact, *, declaration, prepared, receipt,
                                commit_id, action_id, sink_id):
    """Project the exact published file's original private staging reference."""
    from pathlib import Path, PurePosixPath
    from demiflow.data.datasink import FileWriteTarget
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    target = declaration.get('target')
    if (declaration.get('schema') != 'demiflow.write.v1'
            or declaration.get('request', {}).get('scope') != 'whole' or sink_id != 'file'
            or not isinstance(target, Mapping) or set(target) != {'format', 'path', 'options'}
            or not isinstance(prepared, Mapping) or artifact.get('path') != prepared.get('path')):
        return None
    required = {'path', 'target', 'baseline', 'bytes', 'sha256', 'rows', 'device', 'inode'}
    if set(prepared) != required or type(prepared['path']) is not str:
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed file lost its original preparation')
    try:
        declared = FileWriteTarget.from_arguments(target)
    except (TypeError, ValueError, KeyError) as error:
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed file target declaration is invalid') from error
    path = PurePosixPath(prepared['path'])
    namespace = path.parts[1] if len(path.parts) == 5 else ''
    valid_digest = (type(prepared['sha256']) is str and len(prepared['sha256']) == 64
                    and all(ch in '0123456789abcdef' for ch in prepared['sha256']))
    expected = dict(commit_id=commit_id, sink_id='file', status='committed',
        data=dict(path=prepared['target'], format=declared.format, rows=prepared['rows'],
                  bytes=prepared['bytes'], sha256=prepared['sha256']))
    if (path.parts != ('materializations', namespace, 'files', action_id, commit_id + '.prepared')
            or not namespace.startswith('@objects-') or len(namespace) != 73
            or any(ch not in '0123456789abcdef' for ch in namespace[9:])
            or prepared['target'] != str(Path(declared.path).absolute()) or receipt != expected
            or not valid_digest
            or any(type(prepared[key]) is not int or not 0 <= prepared[key] < 2**63
                   for key in ('bytes', 'rows', 'device', 'inode'))
            or type(artifact.get('bytes')) is not int or artifact['bytes'] != prepared['bytes']):
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed file preparation differs from its original ACK')
    return {key: prepared[key] for key in ('path', 'bytes', 'sha256')}


def _confirmed_lance_preparation(artifact, *, declaration, prepared, receipt,
                                 commit_id, action_id, sink_id):
    """Read native IPC/marker identities from their exact confirmed write."""
    from pathlib import PurePosixPath
    from hashlib import sha256
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    target = declaration.get('target')
    scope = declaration.get('request', {}).get('scope')
    fixed_input = declaration.get('kind') == 'fixed_dataset'
    if fixed_input:
        scope = 'whole'
    elif (declaration.get('schema') != 'demiflow.write.v1'
            or not isinstance(target, Mapping) or target.get('type') != 'demiflow.lance.model.LanceWriteSpec'
            or scope not in ('batch', 'whole')):
        return None
    if not isinstance(prepared, Mapping):
        return None
    if scope == 'batch' and (set(prepared) != {'native', 'no_effect', 'reference', 'request_key'}
            or prepared['no_effect'] is not None):
        return None
    native = prepared['native'] if scope == 'batch' else prepared
    required = {'path', 'bytes', 'sha256', 'rows', 'schema_hash', 'base_version',
                'input_schema_hash', 'effect', 'target_rows_after'}
    if (not isinstance(native, Mapping) or not required <= native.keys()
            or set(native) - required - {'inferred_schema', 'schema_merge'}):
        return None
    marker = 'materializations/' + action_id + '/lance/' + commit_id + '.receipt.json'
    if artifact.get('path') not in (native['path'], marker):
        return None
    outer = receipt.get('data') if isinstance(receipt, Mapping) else None
    raw = (outer.get('native') if isinstance(outer, Mapping) else None) if scope == 'batch' else receipt
    valid = (isinstance(receipt, Mapping) and set(receipt) == {'commit_id', 'sink_id', 'status', 'data'}
        and (scope == 'whole' or isinstance(outer, Mapping)
            and set(outer) == {'reference', 'native', 'request_key', 'no_effect'}
            and all(outer[key] == prepared[key] for key in ('reference', 'request_key', 'no_effect')))
        and receipt.get('commit_id') == commit_id and receipt.get('sink_id') == sink_id
        and receipt.get('status') == 'committed' and isinstance(raw, Mapping)
        and set(raw) == {'commit_id', 'sink_id', 'status', 'data'}
        and raw.get('commit_id') == commit_id and raw.get('sink_id') == 'lance'
        and raw.get('status') == 'committed' and isinstance(raw.get('data'), Mapping))
    data = raw['data'] if valid else {}
    if type(native['path']) is not str:
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed Lance material has no original relative path')
    path = PurePosixPath(native['path'])
    if (not valid or scope == 'batch' and prepared['request_key'] != declaration.get('request_key')
            or path.is_absolute() or '..' in path.parts
            or path.parts[:3] != ('materializations', action_id, 'lance')
            or path.suffix != '.arrow' or len(path.parts) != 4
            or type(native['bytes']) is not int or native['bytes'] < 0
            or type(native['sha256']) is not str or len(native['sha256']) != 64
            or any(ch not in '0123456789abcdef' for ch in native['sha256'])
            or type(native['rows']) is not int or native['rows'] < 0
            or data.get('input_rows') != native['rows'] or data.get('schema_hash') != native['schema_hash']
            or data.get('input_schema_hash') != native['input_schema_hash']
            or data.get('uri') != (target if fixed_input else target.get('fields', {}).get('uri'))):
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed Lance preparation differs from its original ACK')
    from demiflow.lance.model import LanceWriteReceipt, LanceWriteSpec
    from .lance_sink import spec_from_identity
    try:
        parsed = LanceWriteReceipt.from_dict(data)
        spec = LanceWriteSpec(target, mode='create') if fixed_input else spec_from_identity(target)
    except (ValueError, TypeError, KeyError) as error:
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed Lance receipt has an invalid native format') from error
    if (parsed.status != 'committed' or parsed.request_hash != spec.content_hash
            or parsed.expected_version != spec.expected_version
            or parsed.effect != native['effect'] or parsed.target_rows_after != native['target_rows_after']):
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed Lance receipt changed its original target request')
    if artifact['path'] == marker:
        encoded = document(raw, 65536)  # LanceSink's original native marker format.
        proof = dict(path=marker, bytes=len(encoded), sha256=sha256(encoded).hexdigest())
    else:
        proof = {key: native[key] for key in ('path', 'bytes', 'sha256')}
    if type(artifact.get('bytes')) is not int or artifact['bytes'] != proof['bytes']:
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed Lance material changed its registered size')
    return proof


def write_history_target(declaration, *, bounds):
    """Project the original native location, or None for an opaque custom target."""
    _json_shape(declaration, bounds.max_state_bytes)
    if not isinstance(declaration, Mapping):
        raise PublicationMismatch('Write history has no original declaration')
    target = declaration.get('sink') if declaration.get('kind') == 'write_table' else declaration.get('target')
    if isinstance(target, Mapping) and target.get('type') == 'demiflow.lance.model.LanceWriteSpec':
        from .lance_sink import spec_from_identity
        spec = spec_from_identity(target)
        return dict(uri=spec.uri, mode=spec.mode, request_hash=spec.content_hash,
                    expected_version=spec.expected_version)
    if isinstance(target, Mapping) and set(target) == {'format', 'path', 'options'}:
        return dict(uri=target['path'], mode=declaration.get('write_options', {}).get('mode'),
                    request_hash=None, expected_version=None)
    return None


def create_absence_history_binding(run_id, action_id, declaration, intent, *, recorded=None):
    """Validate original create-absence history without inspecting a target.

    Only the original ``write_table`` action has the six-field absence marker.
    Current graph scopes use their own target binding and prepared F facts; an
    old absence marker cannot grant them a publication or a new attempt intent.
    ``recorded`` is independently checked against its original declaration,
    even when the selected current attempt has no eligible intent.
    """
    from demiflow.execution.contracts.recovery_contract import document, identifier, RecoveryContractError
    from demiflow.errors import DemiflowError
    from .lance_sink import create_target_absent_binding, spec_from_identity
    identifier(run_id)
    identifier(action_id)
    for value in (declaration, intent, recorded):
        if value is not None:
            document(value)
    result = create_target_absent_binding(run_id, action_id, declaration, intent)
    if recorded is not None:
        if (type(recorded) is not dict or type(declaration) is not dict
                or declaration.get('kind') != 'write_table'):
            raise PublicationMismatch('Create absence has no original native action')
        try:
            spec = spec_from_identity(declaration['sink'])
            expected = create_target_absent_binding(run_id, action_id, declaration,
                dict(kind='write_table', spec=spec.to_dict(),
                     request_hash=recorded.get('request_hash'), operation_id=recorded.get('operation_id')))
        except (KeyError, TypeError, ValueError, RecoveryContractError, DemiflowError) as error:
            raise PublicationMismatch('Create absence lost its original native declaration') from error
        if expected is None or recorded != expected:
            raise PublicationMismatch('Create absence binding differs from original action')
    return result


def _inspect_scoped_history(action, prepared, *, sink_ids, store, bounds, make_context, parent_action_id):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.recovery_contract import identity, validate_receipt, document
    from demiflow.execution.journal.dataflow_stage_facts import stream_scope
    from .material_roots import write_material_roots
    from .object_sink import is_object_write_preparation, object_rows_for_write_scope
    from demiflow.execution.pipeline.run_context import RunAction

    declaration = thaw_json(action.declaration)
    if (parent_action_id is None or parent_action_id == action.action_id
            or stream_scope(action.context.journal, parent_action_id, action.action_id) != declaration):
        raise PublicationMismatch('Write inspection lacks its original parent scope')
    parent = action.context.journal.execution_action(parent_action_id)
    if parent is None:
        raise PublicationMismatch('Write inspection lost its original parent action')
    context = make_context()
    fact = action.context.journal.execution_commit(context.commit_id)
    ids = tuple(sink_ids)
    if (len(ids) != 1 or set(prepared) != set(ids)
            or context.run_id != action.context.ref.run_id or context.action_id != action.action_id
            or fact is None or fact['action_id'] != action.action_id or fact['sequence'] != 1
            or context.commit_id != identity([context.run_id, action.action_id, 1])
            or tuple(fact['intent']['sinks']) != ids or fact['prepared'] is None
            or fact['prepared']['sinks'] != prepared):
        raise PublicationMismatch('Write inspection differs from its original prepared commit')
    sink_id, = ids
    original = prepared[sink_id]
    recorded = fact['receipts'].get(sink_id)
    if recorded is not None:
        _json_shape(recorded, bounds.max_state_bytes)
        validate_receipt(recorded, context, sink_id)
    # This validates only closed material slots; it never opens input bodies,
    # adopts caller dictionaries as roots, or reacquires retired ACKed inputs.
    write_material_roots(declaration=declaration, prepared=original, receipt=recorded, bounds=bounds)
    row_prepared = original['rows'] if is_object_write_preparation(original) else original
    if declaration['schema'] == 'demiflow.stream_lance.v3':
        from .lance_sink import _BatchSink
        sink = _BatchSink(action, declaration)
    elif declaration.get('request', {}).get('scope') == 'batch':
        from .lance_sink import _BatchSink
        if declaration.get('sink_id') != sink_id:
            raise PublicationMismatch('Write inspection changed its original participant')
        sink = _BatchSink(action, declaration, store=store, bounds=bounds, parent_action_id=parent_action_id)
    elif declaration.get('request', {}).get('scope') == 'whole':
        target, options = declaration['target'], declaration['options']
        if row_prepared.get('schema') == 'demiflow.empty-write-selection.v1':
            from .write_projection import NoEffectSink
            if options['mode'] in {'create', 'overwrite'}:
                raise PublicationMismatch('Empty selection cannot replace original target creation')
            sink = NoEffectSink(action, sink_id)
        elif target.get('type') == 'demiflow.lance.model.LanceWriteSpec':
            from .lance_sink import LanceSink, spec_from_identity
            from .sinks import _check_target_options
            spec = spec_from_identity(target)
            _check_target_options(spec, options)
            sink = LanceSink(action, spec)
        elif set(target) == {'format', 'path', 'options'}:
            from .file_sink import PreparedFileInspection
            if options.get('mode') not in {'create', 'overwrite'} or options.get('commit_scope') != 'whole':
                raise PublicationMismatch('File inspection differs from its original publication options')
            sink = PreparedFileInspection(target, check_stop=getattr(action.context, 'check_stop', None))
        else:
            # No import or reconstruction of opaque business target factories.
            # An original callback ACK remains inspectable from its closed
            # prepared identity and result without querying its external effect.
            expected = dict(schema='demiflow.callback-write.v1', run_id=context.run_id,
                action_id=context.action_id, commit_id=context.commit_id, sink_id=sink_id,
                target=target, scope=declaration)
            if row_prepared != expected:
                return None
            if recorded is None:
                from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
                raise UnresolvedCommit('Callback history has no original recorded publication')
            write_history_summary(declaration=declaration, receipt=recorded, bounds=bounds)
            # A read-only participant, not a reconstructed business target or
            # a durable publication implementation. The object envelope below
            # must still independently prove its original object receipts.
            class RecordedCallbackInspection:
                def inspect(self, value, current):
                    if value != expected or current != context:
                        raise PublicationMismatch('Callback inspection changed its original preparation')
                    return recorded
            sink = RecordedCallbackInspection()
            sink.sink_id = sink_id
    else:
        raise PublicationMismatch('Write inspection has an unknown original scope')
    native = sink
    parent = RunAction(action.context, parent_action_id, parent['declaration'])
    try:
        sink = object_rows_for_write_scope(parent, action, sink, prepared=original, status=fact['status'])
        check = getattr(action.context, 'check_stop', lambda: None)
        check()
        if recorded is not None and hasattr(sink, 'inspect_recorded'):
            result = sink.inspect_recorded(original, context, recorded)
            if sink is not native:
                # The object wrapper authenticates original object custody.
                # Its generic recorded-receipt path is not a physical target
                # inspection for every native rows participant.
                inspect_recorded = getattr(native, 'inspect_recorded', None)
                checked = (inspect_recorded(row_prepared, context, recorded)
                           if inspect_recorded is not None else native.inspect(row_prepared, context))
                if checked != result:
                    raise PublicationMismatch('Object write differs from its original native target')
        else:
            result = sink.inspect(original, context)
        if result is not None:
            validate_receipt(result, context, sink_id)
            if recorded is not None and document(result) != document(recorded):
                raise PublicationMismatch('Native inspection differs from its original recorded receipt')
        check()
        return result
    finally:
        close = getattr(native, 'close', None)
        if close is not None:
            import sys
            original_error = sys.exception()
            try:
                close()
            except BaseException as error:
                if original_error is None:
                    raise
                original_error.add_note('Original history inspection close failed: ' + str(error))


def inspect_write_history(action, prepared, *, sink_ids, store, bounds, make_context, parent_action_id=None):
    """Inspect one original preparation without importing a user sink factory.

    prepared is the original enclosing prepared.sinks mapping. A return value is
    original native receipt data for legacy actions and a full receipt for
    original scoped writes. ``parent_action_id`` is required for those scopes
    and must be selected from the original journal. None is inconclusive
    evidence, never permission to repeat the write.
    """
    _json_shape(action.declaration, bounds.max_state_bytes)
    _json_shape(prepared, bounds.max_state_bytes)
    if action.declaration.get('schema') in {'demiflow.write.v1', 'demiflow.stream_lance.v3'}:
        return _inspect_scoped_history(action, prepared, sink_ids=sink_ids, store=store,
            bounds=bounds, make_context=make_context, parent_action_id=parent_action_id)
    if tuple(sink_ids) == ('write_lance',) and set(prepared) == {'write_lance'}:
        from .sinks import inspect_native_publication
        return inspect_native_publication(action, prepared['write_lance'], store=store,
                                          bounds=bounds, make_context=make_context)
    if tuple(sink_ids) == ('lance',) and set(prepared) == {'lance'}:
        from .lance_sink import inspect_prepared_write, spec_from_identity
        spec = spec_from_identity(action.declaration['sink'])
        original = prepared['lance']
        receipt = inspect_prepared_write(action, spec, original, make_context=make_context)
        if receipt is None:
            return None
        composite = isinstance(original, Mapping) and {'objects', 'rows'} <= set(original)
        return receipt['data']['rows'] if composite else receipt['data']
    return None


def verify_write_history_receipt(receipt, declaration, intent, *, expected_uri,
                                 require_current_head, deadline, metadata_reader, check_deadline):
    """Verify the original fixed target; return its exact neutral metadata facts."""
    from demiflow.lance.model import LanceWriteReceipt
    from .lance_sink import verify_target_write_receipt
    parsed = LanceWriteReceipt.from_dict(receipt)
    return verify_target_write_receipt(parsed, declaration, intent, expected_uri=expected_uri,
        require_current_head=require_current_head, deadline=deadline,
        metadata_reader=metadata_reader, check_deadline=check_deadline)


def write_history_summary(*, declaration, receipt, bounds):
    """Project a selected original receipt; never inspect, publish or grant ACK.

    The journal authenticates the original scope/commit/sink and its status
    before calling. Rows count this scope's effect, never the table's total or
    a carried previous receipt. References remain immutable target facts.
    """
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.recovery_contract import identifier
    from demiflow.execution.contracts.write_material import MATERIAL_SCHEMA, material_reference
    from demiflow.lance.model import LanceWriteReceipt
    from demiflow.data.datasink import WriteResult, validate_write_result

    if receipt is None:
        return None
    for value in (declaration, receipt):
        _json_shape(value, bounds.max_state_bytes)
    value = thaw_json(receipt)
    if (not isinstance(declaration, Mapping) or type(value) is not dict
            or set(value) != {'commit_id', 'sink_id', 'status', 'data'}
            or value['status'] != 'committed'):
        raise PublicationMismatch('Write history requires an original closed committed receipt')
    identifier(value['commit_id'])
    identifier(value['sink_id'])
    target = declaration.get('target', declaration.get('spec', declaration.get('sink')))
    connector = ('lance' if isinstance(target, Mapping) and
                 target.get('type') == 'demiflow.lance.model.LanceWriteSpec' else
                 'file' if isinstance(target, Mapping) and set(target) == {'format', 'path', 'options'} else
                 'document_library' if isinstance(target, Mapping) and
                 target.get('schema') == 'demiflow.document-library-target.v1' else 'callback')

    def reference(item):
        if item is None:
            return None
        if type(item) is dict and item.get('schema') == MATERIAL_SCHEMA:
            material_reference(item)
            return item
        if (type(item) is dict and set(item) == {'uri', 'version'} and type(item['uri']) is str
                and type(item['version']) is int and item['version'] > 0):
            return item
        raise PublicationMismatch('Write history reference has an unknown original shape')

    def body(item, depth=0):
        if type(item) is not dict or depth > bounds.max_depth:
            raise PublicationMismatch('Write history body has an unknown original shape')
        if set(item) in ({'native', 'reference', 'request_key', 'no_effect'},
                         {'native', 'reference', 'request_key'}):
            legacy = 'no_effect' not in item
            if legacy and declaration.get('schema') != 'demiflow.stream_lance.v3':
                raise PublicationMismatch('Historical write wrapper belongs to another original scope')
            for key in ('request_key', 'no_effect'):
                if key in item and item[key] != declaration.get(key):
                    raise PublicationMismatch('Write history changed its original scope facts')
            held, effect = reference(item['reference']), item.get('no_effect')
            native = item['native']
            if effect is not None and (type(effect) is not dict or set(effect) != {
                    'reason', 'previous_scope_key', 'previous_commit_id', 'previous_sink_id'}
                    or effect['reason'] not in {'finish', 'empty_selection'}):
                raise PublicationMismatch('Batch history has an unknown no-effect shape')
            if native is None:
                if (not legacy and effect is None or legacy and declaration.get('spec') is not None
                        or held != declaration.get('reference')):
                    raise PublicationMismatch('Write history lost its original native receipt')
                return 0, held, effect
            if legacy:
                rows, current, _ = body(native, depth + 1)
            else:
                if (type(native) is not dict or set(native) != {'commit_id', 'sink_id', 'status', 'data'}
                        or native['status'] != 'committed'):
                    raise PublicationMismatch('Write history native receipt has an invalid closed shape')
                rows, current, _ = body(native['data'], depth + 1)
            return (0 if effect is not None else rows), held if effect is not None else current, effect
        if set(item) == {'no_effect', 'reference'}:
            if item['no_effect'] != {'reason': 'empty_selection'} or item['reference'] is not None:
                raise PublicationMismatch('Whole write no-effect receipt has an unknown original shape')
            return 0, None, item['no_effect']
        if 'rows' in item and 'objects' in item:
            return body(item['rows'], depth + 1)
        if item.get('schema') == MATERIAL_SCHEMA:
            material_reference(item)
            return item['rows'], item, None
        if str(item.get('schema_version', '')).startswith('demiflow_lance_write_receipt_v'):
            parsed = LanceWriteReceipt.from_dict(item)
            if parsed.status != 'committed':
                raise PublicationMismatch('Native history has no committed target version')
            return parsed.written_rows, dict(uri=parsed.uri, version=parsed.committed_version), (
                {'reason': 'native_no_effect'} if parsed.effect == 'none' else None)
        if set(item) == {'path', 'format', 'rows', 'bytes', 'sha256'}:
            if type(item['rows']) is not int or not 0 <= item['rows'] <= 2**63 - 1:
                raise PublicationMismatch('File history has an invalid original row count')
            return item['rows'], None, None
        if set(item) == {'written_rows', 'failed_rows', 'blocks_written', 'target', 'metadata'}:
            result = WriteResult(**item)
            validate_write_result(result)
            if result.failed_rows:
                raise PublicationMismatch('Write history includes unsuccessful rows')
            return result.written_rows, None, None
        raise PublicationMismatch('Write history needs a registered native receipt grammar')

    rows, ref, no_effect = body(value['data'])
    return dict(status=value['status'], rows=rows, reference=ref, connector=connector, no_effect=no_effect)
