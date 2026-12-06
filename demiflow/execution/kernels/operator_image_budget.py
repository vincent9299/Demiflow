"""Closed image formats including exact independent-checkpoint input tokens.

Only sealed declarations cross this query. No callable, live state or sample
record is constructed to infer a smaller checkpoint grant.
"""
from dataclasses import dataclass

from ..contracts import state_codec
from ..contracts.dataflow_errors import DataflowError


@dataclass(frozen=True)
class OperatorImageMemory:
    """Complete encoded image, transient codec peak and pending membership."""
    image_bytes: int
    workspace_bytes: int
    pending_inputs: int


def plain_operator_state(spec):
    """Recognize one drained plain-data owner from its sealed declaration.

    Factories are still validated by the original state policy after creation.
    This does not authorize hooks, native adapters, shared bindings or mutable
    concurrent calls. No business constructor runs during this passive query.
    """
    facts, config = spec.configuration.get('execution_contract', {}), spec.configuration
    return (spec.state == 'auto_json' and spec.effect == 'pure'
        and facts.get('state_ownership') == 'semantic_owner'
        and facts.get('snapshot_mode') == 'quiescent'
        and facts.get('batch_membership') == 'row'
        and facts.get('lifecycle', {}).get('resolution') == 'static'
        and not any(facts.get('lifecycle', {}).get('hooks', {}).values())
        and config.get('callable_scope') == 'stage'
        and config.get('concurrency') in (None, 1)
        and not config.get('task_batch_rows')
        and not config.get('shared_binding')
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'incremental'
        and operator_scalar_layout(spec))


def operator_scalar_layout(spec):
    """Prove preserved scalar block lineage from the original kernel adapter.

    Native prompt and embedding output use each original member's source
    position. Their trusted pending-image declarations bound matching input
    and output counts; they do not use the generic row_result setting.
    This proof neither admits arbitrary model providers nor changes old cuts.
    """
    from ..contracts.dataflow_kinds import kinds_with
    from ..operator_bindings.checkpoint import pending_image_capability
    from ..outputs.write_batches import write_batch_checkpoint_capability
    # Streaming union yields each input record separately and drops only its
    # incoming block identity. Scalar inputs therefore remain scalar outputs.
    if spec.kind == 'union':
        return True
    if write_batch_checkpoint_capability(spec) is not None:
        return True
    if spec.kind in kinds_with('keeps_layout') and spec.kind != 'RandomShuffleOp':
        return True
    pending = pending_image_capability(spec)
    return (pending is not None and (
        spec.kind == 'prompt' and pending['input_rows'] == pending['output_rows'] == 1
        or spec.kind == 'embedding' and pending['input_rows'] == pending['output_rows']))


def operator_image_memory(spec, *, occurrence_id, partition_id, bounds,
                          record_bytes, record_memory_bytes):
    """Prove a closed kernel image at its own legal boundary, or return None.

    Record bounds describe the complete escaped v3 Record fragment and its
    original retained/codec owners. Exact stream/ordinal tokens are counted
    in both partial business batches and unfinished calls. Unknown semantic
    state, native regions and worker/shared state need their original owner
    proof; they are never assigned a share of a neighbor's image limit.
    """
    from .operator import (
        PURE_IMAGE_VERSION, _fixed_batch_image_template, _pending_image_template,
        _pure_image_spec, pure_fixed_batch_image,
    )
    from ..operator_bindings.checkpoint import pending_image_capability
    from ..outputs.write_batches import write_batch_checkpoint_capability
    if (any(type(value) is not str or not 0 < len(value) <= 256
            for value in (occurrence_id, partition_id))
            or any(type(value) is not int or value <= 0 for value in (record_bytes, record_memory_bytes))):
        raise DataflowError('INVALID_CONTRACT', 'Operator image proof requires complete original identities and Record bounds')
    if plain_operator_state(spec):
        workspace = state_codec.plain_image_workspace_bound(bounds.max_state_bytes)
        if workspace > bounds.max_resident_bytes:
            return None
        return OperatorImageMemory(bounds.max_state_bytes, workspace, 0)
    facts = spec.configuration.get('execution_contract', {})
    if (spec.state != 'none' or facts.get('state_ownership') not in ('none', None)
            or spec.configuration.get('callable_scope') == 'worker'):
        return None
    maximum, members = 2**63 - 1, 0
    pending = _pending_image_template(spec)
    write = write_batch_checkpoint_capability(spec)
    token = ('f' * 64, maximum)
    if pending is not None:
        image, members = pending
        rows = pending_image_capability(spec)['input_rows']
        if members > bounds.max_pending_events:
            return None
        for call in image['inflight_calls']:
            call['input_tokens'] = tuple(token for _ in range(rows))
        image['operator_inputs'] = dict(version=1, batch=[token for _ in range(rows)])
    elif _pure_image_spec(spec):
        image = dict(schema_version=PURE_IMAGE_VERSION, output_cursor=maximum,
                     batch_ordinal=maximum, call_ordinal=maximum,
                     operator_inputs=dict(version=1, batch=[]))
    elif pure_fixed_batch_image(spec) or write is not None:
        members = spec.configuration['batch_size'] if write is None else write['input_rows']
        if members > bounds.max_pending_events:
            return None
        image = _fixed_batch_image_template()
        image['operator_inputs'] = dict(version=1, batch=[token for _ in range(members)])
    elif spec.kind == 'union':
        image = _fixed_batch_image_template()
        image['ports'] = {port.name: dict(refs=[], pending=[], eoi=False, count=maximum, bytes=maximum)
                          for port in spec.inputs}
        image['operator_inputs'] = dict(version=1, batch=[])
    else:
        return None
    image.update(kind=spec.kind, occurrence_id=occurrence_id, partition_id=partition_id,
                 config_digest='f' * 64, native_work_id='f' * 64)
    if spec.configuration.get('task_batch_rows'):
        image['task'] = dict(batch_rows=maximum, input_frontier=maximum, ordinal=maximum, origin=False)
    try:
        encoded = len(state_codec.dumps(image, max_bytes=bounds.max_state_bytes))
        encoded += members * (record_bytes + 1)
        workspace = state_codec.embedded_records_workspace_bound(image, max_bytes=bounds.max_state_bytes,
            record_count=members, record_bytes=record_bytes, record_memory_bytes=record_memory_bytes)
        # The original general capture preflights shallow descriptor ownership
        # separately from the packed codec tree. Its batch/call membership is
        # bounded by these same declarations.
        workspace = max(workspace, 1024 * (members + len(spec.inputs) + 1))
    except DataflowError as error:
        if error.code != 'BUDGET_EXCEEDED':
            raise
        return None
    if encoded > bounds.max_state_bytes or workspace > bounds.max_resident_bytes:
        return None
    return OperatorImageMemory(encoded, workspace, members)
