"""Read-only output projections over the original selected journal records.

The journal owns record selection and fences. This module alone understands
native target and receipt grammars; these helpers never publish or recover a write.
"""
from collections.abc import Mapping

from demiflow.execution.contracts.errors import PublicationMismatch
from demiflow.execution.contracts.record_codec import _json_shape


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


def inspect_write_history(action, prepared, *, sink_ids, store, bounds, make_context):
    """Inspect one original preparation without importing a user sink factory.

    prepared is the original enclosing prepared.sinks mapping. A return value is
    original native receipt data, preserving old bytes and generation; None is
    absence of conclusive native evidence, never permission to repeat the write.
    """
    _json_shape(action.declaration, bounds.max_state_bytes)
    _json_shape(prepared, bounds.max_state_bytes)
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
