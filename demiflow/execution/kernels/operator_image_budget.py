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


def operator_scalar_layout(spec):
    """Prove preserved scalar block lineage from the original kernel adapter.

    Native prompt output uses the original input's source position, including
    its mapping result branch. Its trusted pending-image declaration bounds
    one input and one output; it does not use the generic row_result setting.
    This proof neither admits arbitrary model providers nor changes old cuts.
    """
    from ..contracts.dataflow_kinds import kinds_with
    from ..operator_bindings.checkpoint import pending_image_capability
    if spec.kind in kinds_with('keeps_layout') and spec.kind != 'RandomShuffleOp':
        return True
    pending = pending_image_capability(spec)
    return (spec.kind == 'prompt' and pending is not None
            and pending['input_rows'] == pending['output_rows'] == 1)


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
    if (any(type(value) is not str or not 0 < len(value) <= 256
            for value in (occurrence_id, partition_id))
            or any(type(value) is not int or value <= 0 for value in (record_bytes, record_memory_bytes))):
        raise DataflowError('INVALID_CONTRACT', 'Operator image proof requires complete original identities and Record bounds')
    facts = spec.configuration.get('execution_contract', {})
    if (spec.state != 'none' or facts.get('state_ownership') not in ('none', None)
            or spec.configuration.get('callable_scope') == 'worker'):
        return None
    maximum, members = 2**63 - 1, 0
    pending = _pending_image_template(spec)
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
    elif pure_fixed_batch_image(spec):
        members = spec.configuration['batch_size']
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
