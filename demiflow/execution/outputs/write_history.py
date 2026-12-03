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
