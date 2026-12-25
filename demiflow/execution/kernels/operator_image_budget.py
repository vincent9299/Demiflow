"""Closed image formats including exact independent-checkpoint input tokens.

Only sealed declarations cross this query. No callable, live state or sample
record is constructed to infer a smaller checkpoint grant.
"""
from collections.abc import Mapping
from dataclasses import dataclass

from ..contracts import state_codec
from ..contracts.dataflow_errors import DataflowError


@dataclass(frozen=True)
class OperatorImageMemory:
    """Complete encoded image, transient codec peak and pending membership."""
    image_bytes: int
    workspace_bytes: int
    pending_inputs: int


def expanding_invocation_output(spec, *, bounds):
    """Bound original cumulative mapping outputs before their iterator exits.

    FlatMap and streaming map charge every result to _OutputBudget. Even an
    empty typed mapping occupies 18 bytes; this is a grammar bound, not a
    sample or a new business limit. Native/batch adapters retain their own
    independent declarations.
    """
    config = spec.configuration
    if not (spec.kind == 'FlatMapOp' or spec.kind in ('MapOp', 'BoundMapOp')
            and config.get('streaming_map') and config.get('row_result') != 'mapping'):
        return None
    size = spec.output_bound_bytes
    if size <= 0:
        raise DataflowError('UNSUPPORTED_CAPABILITY',
            'Expanding iterator requires its original cumulative output byte bound')
    return max(1, min(bounds.max_output_rows, size // 18)), size


def drained_stateless_calls(spec):
    """Prove an ordinary row/batch image after actual call exit.

    State-free callbacks still require their original call-slot permutation
    and progress counters. Active calls have no snapshot here; their exact
    inputs remain pending until the existing queue and callbacks drain.
    """
    facts, config = spec.configuration.get('execution_contract', {}), spec.configuration
    external = spec.effect == 'unknown_replay_forbidden'
    row = (facts.get('batch_membership') == 'row'
        and (facts.get('output_cardinality') in ('one', 'at_most_one') or external))
    fixed = (spec.kind == 'MapBatchesOp' and facts.get('batch_membership') == 'fixed'
        and type(config.get('batch_size')) is int and config['batch_size'] > 0)
    from ..contracts.dataflow_kinds import kinds_with
    # The original serial task adapter already records its exact input
    # frontier and task ordinal in this full image. A state-free external
    # callback needs that same framework image after the call has exited.
    task = (external and row and spec.kind in kinds_with('task')
        and type(config.get('task_batch_rows')) is int
        and 0 < config['task_batch_rows'] < 2**63
        and config.get('callable_scope') is None and not config.get('streaming_map')
        and config.get('concurrency') == 1)
    # An unknown external effect can still save a drained framework image
    # and its original output. This is no permission to invoke it again:
    # delivery-only recovery requires a complete original result before work.
    return (spec.state == 'none' and (spec.effect == 'pure' or external)
        and facts.get('state_ownership') == 'none' and facts.get('snapshot_mode') == 'none'
        and (row or fixed) and facts.get('instance_scope') == 'work'
        and type(config.get('concurrency')) is int and 1 <= config['concurrency'] <= 65536
        and (external or config['concurrency'] > 1 or fixed and config.get('flush_interval') is not None)
        and config.get('callable_scope') != 'worker'
        and (task or not config.get('task_batch_rows')) and not config.get('shared_actor')
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'incremental'
        and operator_scalar_layout(spec))


def measured_operator_state(spec):
    """One original drained semantic owner with runtime-measured state.

    The sealed window is a ceiling, not a guessed shape or a promise that
    every hook result fits. The original codec must admit the actual image
    before packing it. User hooks retain their original business lifecycle;
    neither active calls nor shared owners become snapshotable here.
    """
    facts, config = spec.configuration.get('execution_contract', {}), spec.configuration
    row = (facts.get('batch_membership') == 'row'
           and facts.get('output_cardinality') in ('one', 'at_most_one'))
    # The existing v3 image already owns this exact partial business batch,
    # its input tokens and the callable's state. Admitted invocations use
    # the same bounded output-only spool as the stateless batch path;
    # it cannot snapshot an active Python iterator or regroup the inputs.
    from ..outputs.write_batches import write_batch_checkpoint_capability
    fixed = ((spec.kind == 'MapBatchesOp' or write_batch_checkpoint_capability(spec) is not None)
        and facts.get('batch_membership') == 'fixed'
        and type(config.get('batch_size')) is int and config['batch_size'] > 0)
    # Serial private tasks already encode the owner, input frontier, reset
    # ordinal and invocation cursor in the same v3 image. A completed task
    # has no live owner; a partial task restores that exact owner. This is
    # independent of the async save cadence and does not regroup inputs.
    from ..contracts.dataflow_kinds import kinds_with
    task = (row and type(config.get('task_batch_rows')) is int
        and 0 < config['task_batch_rows'] < 2**63
        and config.get('callable_scope') is None
        and spec.kind in kinds_with('task') and not config.get('streaming_map')
        and type(config.get('concurrency', 1)) is int and config.get('concurrency', 1) == 1)
    return (spec.state in ('auto_json', 'adapter')
        and facts.get('state_ownership') in ('semantic_owner', 'partition')
        and facts.get('snapshot_mode') == 'quiescent'
        and (row or fixed)
        and facts.get('lifecycle', {}).get('resolution') == 'static'
        and (task or config.get('callable_scope') == 'stage'
             or row and config.get('callable_scope') == 'worker'
             or fixed and config.get('callable_scope') is None)
        and type(config.get('concurrency', 1)) is int
        and 0 < config.get('concurrency', 1) <= 65536
        and (task or not config.get('task_batch_rows'))
        # Shared semantic owners use this same image bound; placement and
        # the Saver require their original atomic shared_actor group.
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'incremental'
        and operator_scalar_layout(spec))


def semantic_image_workspace(spec, *, bounds):
    """Declared original codec subwindow, independent of an actual grant.

    Existing hooks use an explicit measured ceiling, like the original
    optional capture path; it also covers the original plain-state copy.
    Retained native parents and actual encoding/decoding must fit this same
    window. No business state limit is divided between neighboring units.
    """
    # All original worker-callable slots share this logical unit's full image.
    # Their detached states coexist before encoding; do not count one slot's
    # copy room as the capacity for all instances. The image's original total
    # state ceiling is still enforced by the codec.
    instances = spec.configuration.get('concurrency', 1) if spec.configuration.get('callable_scope') == 'worker' else 1
    return 65536 + 64 * bounds.max_state_bytes * instances


def streaming_group_state(spec):
    """Original online groups own copied rows, materials and a relative timer.

    Accepted inputs are represented by this semantic state, not pending
    callback tokens. The existing adapter emits one scalar Record per group
    and keeps its full row/byte/group bounds during capture and restoration.
    """
    return (spec.kind == 'StreamGroupBatchesOp' and spec.implementation_ref is None
        and spec.state == 'auto_json' and spec.effect == 'pure'
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'incremental')


def attempt_only_state(spec):
    """Existing opaque callback state: durable outputs, never partial resume."""
    from ..contracts.dataflow_kinds import kinds_with
    facts = spec.configuration.get('execution_contract', {})
    # Native deduplication already owns a durable external admission journal,
    # but no snapshot of its live delivered set. Keep ordinary execution and
    # confirmed-output replay; never claim that its partial state can resume.
    effect = spec.effect == 'pure' or spec.kind == 'DeduplicateOp' and spec.effect == 'committing'
    return (spec.state == 'nonrecoverable' and effect
        and spec.kind in kinds_with('instance') and facts.get('snapshot_mode') == 'unsupported'
        and facts.get('batch_membership') in ('row', 'fixed')
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'incremental')


def measured_operator_image(spec):
    """Existing local images that can use the complete measured codec window.

    This does not make an active call or shared semantic owner capturable.
    Each original adapter still decides readiness and exact pending inputs.
    """
    from .operator import _pure_image_spec, pure_fixed_batch_image
    from ..operator_bindings.checkpoint import pending_image_capability
    from ..outputs.write_batches import write_batch_checkpoint_capability
    if attempt_only_state(spec) or measured_operator_state(spec) or streaming_group_state(spec) or finite_spool_state(spec):
        # Finite folds own keyed business state only inside their active
        # finish iterator. Its readiness gate excludes that entire interval;
        # legal images contain the original finite input spool, not a live
        # reducer accumulator or an assumed repeatable callback.
        return True
    facts = spec.configuration.get('execution_contract', {})
    return (spec.state == 'none' and facts.get('state_ownership') in ('none', None)
        and spec.configuration.get('callable_scope') != 'worker'
        and (finite_spool_state(spec) or _pure_image_spec(spec) or pure_fixed_batch_image(spec)
             or drained_stateless_calls(spec) or spec.kind == 'union'
             or pending_image_capability(spec) is not None
             or write_batch_checkpoint_capability(spec) is not None))


def _image_capacity(encoded, workspace, *, bounds, format_capacity_bytes):
    if format_capacity_bytes is not None:
        if (type(format_capacity_bytes) is not int
                or not 0 < format_capacity_bytes <= bounds.max_resident_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Image requires its sealed positive codec window')
        workspace = min(workspace, format_capacity_bytes)
        encoded = min(encoded, bounds.max_state_bytes, state_codec.measured_image_byte_bound(workspace))
    return encoded, workspace


def operator_payload_growth(spec, *, allow_rename):
    """Maximum added scalar payload bytes per original row, or no proof."""
    if spec.kind in ('union', 'FilterOp', 'LimitOp', 'RandomSampleOp', 'SelectColumnsOp', 'DropColumnsOp'):
        return 0
    if not allow_rename or spec.kind != 'RenameColumnsOp':
        return None
    from ..contracts.record_codec import json_encoding_shape
    names = spec.configuration.get('names')
    if not isinstance(names, (Mapping, tuple, list)):
        return None
    # Record encoding changes only the JSON keys. An absent key adds nothing,
    # and a shorter key cannot pay for another column that may be absent.
    # A positional rename knows only the new names. Charge against empty keys.
    pairs = names.items() if isinstance(names, Mapping) else (('', name) for name in names)
    extra = 0
    for old, new in pairs:
        if type(old) is not str or type(new) is not str:
            return None
        extra += max(0, json_encoding_shape(new)[1] - json_encoding_shape(old)[1])
    return extra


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
    if spec.kind == 'union' or finite_spool_state(spec) or streaming_group_state(spec):
        return True
    if spec.kind in ('SearchWebOp', 'DeduplicateOp'):
        # Both original row adapters preserve the input Record's block
        # coordinates and emit one mapping. Domain state/effects are checked
        # separately; this proves only the existing output representation.
        return (spec.configuration.get('row_result') == 'mapping'
                and spec.configuration.get('execution_contract', {}).get('output_cardinality') == 'one')
    if write_batch_checkpoint_capability(spec) is not None:
        return True
    if spec.kind in kinds_with('keeps_layout') and spec.kind != 'RandomShuffleOp':
        return True
    pending = pending_image_capability(spec)
    return (pending is not None and (
        spec.kind in ('prompt', 'agent') and pending['input_rows'] == pending['output_rows'] == 1
        or spec.kind == 'embedding' and pending['input_rows'] == pending['output_rows']))


def finite_spool_state(spec):
    """Recognize original scalar finite spool images at legal boundaries.

    Their image contains original spool Records/references and the original
    finish cursor. Structural algorithms reconstruct their temporaries; whole
    writes reconcile their original target receipt. A user fold has no image
    while its iterator is active: the existing kernel rejects that boundary.
    Its spool is capturable before invocation and after complete physical exit.
    """
    from ..outputs.write_operator import whole_write_checkpoint_capability
    if whole_write_checkpoint_capability(spec):
        return True
    structural = (spec.kind in ('SortOp', 'join', 'AggregateOp', 'RepartitionOp', 'RandomShuffleOp', 'RandomizeBlockOrderOp', 'reduce')
                  and spec.implementation_ref is None)
    # AggregateOp folds its original immutable declarations over the saved
    # finite input; its temporary accumulator is not a mutable kernel owner.
    return (structural and spec.state == 'none'
        and spec.effect == 'pure' and bool(spec.inputs)
        and all(port.requirement == 'finite_complete' for port in spec.inputs)
        and not spec.configuration.get('shared_actor'))


def finite_operator_image_memory(spec, *, occurrence_id, partition_id, bounds,
                                 record_bytes, record_memory_bytes, input_rows, borrowed_ports=None,
                                 format_capacity_bytes=None, borrowed_metadata_proof=False):
    """Bound the original finite spool image using a proved complete row count.

    Every row may coexist with its own spill descriptor; accounting both is
    conservative for the original inline/spilled mixture. This proof admits
    incremental inputs and the original bounded borrowed finite descriptors.
    """
    from ..contracts.dataflow import ArtifactRef
    from .operator import _fixed_batch_image_template, IMAGE_MEDIA_TYPE
    borrowed_ports = {} if borrowed_ports is None else borrowed_ports
    if (not finite_spool_state(spec) or type(input_rows) is not int
            or not 0 <= input_rows <= bounds.max_pending_events):
        return None
    if (set(borrowed_ports) - {port.name for port in spec.inputs}
            or any(type(count) is not int or not 0 < count <= bounds.max_partitions
                   for count in borrowed_ports.values())):
        return None
    maximum = 2**63 - 1
    image = _fixed_batch_image_template()
    image.update(kind=spec.kind, occurrence_id=occurrence_id, partition_id=partition_id,
        config_digest='f' * 64, native_work_id='f' * 64,
        finish_cursor=dict(port=max((port.name for port in spec.inputs), key=len), emitted=maximum),
        operator_inputs=dict(version=1, batch=[]))
    reference = ArtifactRef(digest='f' * 64, size_bytes=maximum, store_id='s' * 128,
        key='\U0010ffff' * 1024, media_type=IMAGE_MEDIA_TYPE)
    if spec.kind == 'WriteOp' and spec.configuration.get('write_selection'):
        image['finish_cursor']['selection'] = reference
    image['ports'] = {port.name: dict(refs=[reference] * input_rows, pending=[],
        eoi=False, count=maximum, bytes=maximum) for port in spec.inputs}
    for port, count in borrowed_ports.items():
        from ..worker.finite_input import _SCHEMA
        image['ports'][port] = dict(refs=[], pending=[], eoi=False, count=maximum, bytes=maximum,
            borrowed=[dict(position=maximum, input=dict(schema=_SCHEMA, seal_ref=reference,
                manifest_ref=reference, edge_id='e' * 256, producer='p' * 256, target='t' * 256,
                rows=maximum, bytes=maximum, total_rows=maximum, total_bytes=maximum))] * count)
    try:
        encoded = len(state_codec.dumps(image, max_bytes=bounds.max_state_bytes))
        encoded += input_rows * (record_bytes + 16)
        workspace = state_codec.embedded_records_workspace_bound(image, max_bytes=bounds.max_state_bytes,
            record_count=input_rows, record_bytes=record_bytes + 16, record_memory_bytes=record_memory_bytes)
        workspace = max(workspace, 1024 * (2 * input_rows + len(spec.inputs) + 1))
    except DataflowError as error:
        if error.code != 'BUDGET_EXCEEDED':
            raise
        return None
    metadata_encoded, metadata_workspace = encoded, workspace
    if spec.kind == 'WriteOp' and spec.state == 'adapter':
        # A predicate's JSON/hook state has no static shape. Its existing
        # snapshot codec admits the whole image inside this measured window,
        # including the finite ports and original selection descriptor.
        if format_capacity_bytes is None:
            return None
        encoded = bounds.max_state_bytes
        workspace += semantic_image_workspace(spec, bounds=bounds)
    encoded, workspace = _image_capacity(encoded, workspace, bounds=bounds,
        format_capacity_bytes=format_capacity_bytes)
    if borrowed_metadata_proof:
        # The finite descriptors/selection cursor have a complete fixed
        # bound even when the predicate needs a measured JSON state window.
        # Keep that metadata floor; a small codec trial cannot shrink it.
        encoded = max(encoded, metadata_encoded)
        workspace = max(workspace, metadata_workspace)
    if encoded > bounds.max_state_bytes or workspace > bounds.max_resident_bytes:
        return None
    return OperatorImageMemory(encoded, workspace, 0)


def operator_image_memory(spec, *, occurrence_id, partition_id, bounds,
                          record_bytes, record_memory_bytes, format_capacity_bytes=None):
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
    if format_capacity_bytes is not None and (type(format_capacity_bytes) is not int
            or not 0 < format_capacity_bytes <= bounds.max_resident_bytes):
        raise DataflowError('INVALID_CONTRACT', 'State image requires its sealed positive codec window')
    if (any(type(value) is not str or not 0 < len(value) <= 256
            for value in (occurrence_id, partition_id))
            or any(type(value) is not int or value <= 0 for value in (record_bytes, record_memory_bytes))):
        raise DataflowError('INVALID_CONTRACT', 'Operator image proof requires complete original identities and Record bounds')
    if streaming_group_state(spec):
        # No static expansion by row_count * widest_row is needed: the
        # original bounded group owner already has a complete v3 image.
        # Admit its actual full codec before packing, just like semantic
        # actor state. A legacy query without measured capacity stays closed.
        if format_capacity_bytes is None:
            return None
        image, workspace = _image_capacity(bounds.max_state_bytes,
            semantic_image_workspace(spec, bounds=bounds), bounds=bounds,
            format_capacity_bytes=format_capacity_bytes)
        return OperatorImageMemory(image, workspace, 0)
    if measured_operator_state(spec) or attempt_only_state(spec):
        if attempt_only_state(spec) and format_capacity_bytes is None:
            return None
        workspace = semantic_image_workspace(spec, bounds=bounds)
        image = bounds.max_state_bytes
        if format_capacity_bytes is not None:
            # v9 borrows drained state only until the full image is encoded
            # under its unit lock. No intermediate detached JSON copy exists.
            # Encoding and cold reconstruction must fit this same window;
            # the original business state ceiling remains unchanged.
            workspace = min(workspace, format_capacity_bytes)
            # Encoding already needs ten wire-sized text/buffer copies.
            # Reserving a full workspace-sized immutable image again would
            # charge bytes that this very codec can never admit.
            image = min(image, state_codec.measured_image_byte_bound(workspace))
        members = (spec.configuration['batch_size']
            if spec.configuration['execution_contract']['batch_membership'] == 'fixed' else 1)
        pending = (spec.configuration.get('concurrency', 1) + 1) * members
        if workspace > bounds.max_resident_bytes or pending > bounds.max_pending_events:
            return None
        return OperatorImageMemory(image, workspace, pending)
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
    elif drained_stateless_calls(spec):
        calls = spec.configuration['concurrency']
        members = spec.configuration['batch_size'] if facts['batch_membership'] == 'fixed' else 0
        if (calls + 1) * max(1, members) > bounds.max_pending_events:
            return None
        image = _fixed_batch_image_template()
        image['call_slots'] = list(range(calls))
        image['operator_inputs'] = dict(version=1, batch=[token for _ in range(members)])
        if spec.configuration.get('flush_interval') is not None:
            # The original full image restores a relative wait, never an
            # old process's monotonic timestamp or new grouping policy.
            image['batch_remaining_ms'] = maximum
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
    # v10 measures the original full image before packing. Partial batches
    # retain their exact members; their physical window no longer assumes
    # every member simultaneously has the maximum legal business row size.
    encoded, workspace = _image_capacity(encoded, workspace, bounds=bounds,
        format_capacity_bytes=format_capacity_bytes)
    if encoded > bounds.max_state_bytes or workspace > bounds.max_resident_bytes:
        return None
    # Live input membership is bounded independently of the captured body.
    # Non-snapshotable calls still need exact tokens until they really exit
    # or are retained in an authenticated final demand-stop head.
    fact = pending_image_capability(spec)
    pending_inputs = members if fact is None else fact['input_rows'] * (fact['concurrent_calls'] + 1)
    if drained_stateless_calls(spec):
        pending_inputs = (spec.configuration['concurrency'] + 1) * max(1, members)
    return OperatorImageMemory(encoded, workspace, pending_inputs)
