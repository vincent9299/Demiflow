"""Channel lifecycle, routing, credit, durability and GC for the v3 exchange.

Module C (lane X) implementation of C05 over the frozen K4/K5 contracts. The
three handoff modes share one channel sequence space and one routing ledger;
memory_incremental sends when ready, durable_incremental publishes a verified
segment before consume, finite_sealed additionally requires a successful scope
seal. Every durable write goes through the ArtifactStore protocol (H031/H035);
no persistent state is created outside these functions and no runtime object is
written into a recovery image.
"""


from demiflow.execution.contracts.dataflow import stage_resident_bytes
import base64
import hashlib
import json
import time
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow import (
    ArtifactRef, Bounds, CutRequest, EncodedRecord, ExchangeSpec,
    ProducerCompletion, Record, RoutedRecord,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES, RecoveryContractError, document, identifier, identity
from demiflow.execution.contracts.record_codec import RECORD_ENCODING, SEAL_MEDIA_TYPE, SEGMENT_MEDIA_TYPE, STATE_MEDIA_TYPE, _codec_dumps, _decode_payload, _decode_record_document, _encode_payload, _encode_record_document, _encode_value, _ref_document, _validate_artifact_ref, _validate_record, _validate_tree
from demiflow.execution.exchange.dataflow_bridge import artifact_to_data_ref, record_to_envelope, to_channel_plan_v1
from demiflow.execution.exchange.dataflow_state import ChannelSetState, RoutingCounters, distribution_document

_ROUTINGS = frozenset({"forward", "hash", "rebalance", "broadcast", "target", "adaptive"})
_SEGMENT_SCHEMA = "demiflow.segment.v3"
_SEAL_SCHEMA = "demiflow.seal.v3"
_STATE_SCHEMA = "demiflow.channel_state.v3"
LEGACY_CHANNEL_COMPLETION_MEDIA = "application/vnd.demiflow.channel_completion.v1"
CHANNEL_COMPLETION_MEDIA = "application/vnd.demiflow.channel_completion.v2"
_LEGACY_COMPLETION_SCHEMA = "demiflow.channel_completion.v1"
_COMPLETION_SCHEMA = "demiflow.channel_completion.v2"
CHANNEL_COMPLETION_MEDIA_V3 = "application/vnd.demiflow.channel_completion.v3"
_COMPLETION_SCHEMA_V3 = "demiflow.channel_completion.v3"
CHANNEL_STATE_MEDIA_V5 = "application/vnd.demiflow.channel_state.v5"
_STATE_SCHEMA_V5 = "demiflow.channel_state.v5"
CHANNEL_STATE_MEDIA_V4 = "application/vnd.demiflow.channel_state.v4"
_STATE_SCHEMA_V4 = "demiflow.channel_state.v4"
CHANNEL_STATE_MEDIA_V6 = "application/vnd.demiflow.channel_state.v6"
_STATE_SCHEMA_V6 = "demiflow.channel_state.v6"
CHANNEL_COMPLETION_MEDIA_V4 = "application/vnd.demiflow.channel_completion.v4"
_COMPLETION_SCHEMA_V4 = "demiflow.channel_completion.v4"
CHANNEL_STATE_MEDIA_V7 = "application/vnd.demiflow.channel_state.v7"
_STATE_SCHEMA_V7 = "demiflow.channel_state.v7"
CHANNEL_STATE_MEDIA_V8 = "application/vnd.demiflow.channel_state.v8"
_STATE_SCHEMA_V8 = "demiflow.channel_state.v8"
CHANNEL_COMPLETION_MEDIA_V5 = "application/vnd.demiflow.channel_completion.v5"
_COMPLETION_SCHEMA_V5 = "demiflow.channel_completion.v5"
_LEGACY_FRONTIER_KEYS = frozenset({"closed_inputs", "emitted_eoi", "durable_deliveries", "consumed_deliveries"})
_FRONTIER_KEYS = _LEGACY_FRONTIER_KEYS | {"transport_tails"}
_STATE_KEYS = frozenset({
    "schema", "channel_id", "edge_id", "mode", "routing", "route_epoch", "sequence_next",
    "routing_ordinal", "readers", "eoi", "tombstone", "buffer_bytes", "resident_bytes",
    "lease_bytes", "leases", "buffer_segment", "seal_ref",
})
_STATE_OPTIONAL_KEYS = frozenset({"completions", "stopped", "demand_evidence"})
_LEGACY_DELIVERY_KEYS = frozenset({
    "delivery_id", "producer_partition", "target_partition", "edge_id", "record_id",
    "sequence", "route_epoch", "route_sequence", "ref",
})

_DELIVERY_KEYS = frozenset({'delivery_id', 'producer_partition', 'target_partition', 'edge_id',
    'route_epoch', 'block', 'first_route_sequence', 'last_route_sequence'})


def _durable_block(payload):
    from demiflow.execution.contracts.transport import validate_transfer_payload
    from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    block = validate_transfer_payload(payload)
    if block.artifact is None or block.artifact.media_type != RECORD_FRAMES_MEDIA_TYPE:
        _fail('CORRUPT_ARTIFACT', 'durable delivery requires original record frames artifact')
    return block



def _fail(code, message):
    raise DataflowError(code, message)


def _ident(value, label):
    try:
        return identifier(value)
    except Exception as exc:
        _fail("INVALID_CONTRACT", label + " is not a valid identifier")


def _nonneg_int(value, label):
    if type(value) is not int or value < 0:
        _fail("INVALID_CONTRACT", label + " must be a nonnegative int")
    return value


def _read_bounded(store, ref, *, max_bytes, frame_call=None, bounds=None):
    """Accumulate store chunks under an explicit ceiling before joining."""
    chunks = []
    total = 0
    try:
        from demiflow.execution.contracts.record_codec import admit_workspace, read_chunk_bytes
        options = {} if frame_call is None else {'chunk_bytes': read_chunk_bytes(bounds)}
        source = iter(store.read(ref, max_bytes=max_bytes, **options))
        try:
            while True:
                if frame_call is not None:
                    frame_call(admit_workspace, total + read_chunk_bytes(bounds) + 64 * (len(chunks) + 1), bounds)
                try:
                    chunk = next(source)
                except StopIteration:
                    break
                total += len(chunk)
                if total > max_bytes:
                    _fail("BUDGET_EXCEEDED", "artifact exceeds the read budget")
                chunks.append(chunk)
            if frame_call is not None:
                frame_call(admit_workspace, 2 * total + 64 * len(chunks), bounds)
        finally:
            close = getattr(source, 'close', None)
            if close is not None:
                close()
    except FileNotFoundError as exc:
        raise DataflowError("CORRUPT_ARTIFACT", "referenced artifact is missing") from exc
    return b"".join(chunks)


def _put_verified(store, raw, *, media_type):
    """One atomic content-addressed write; the returned ref must match reality."""
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=media_type)
    if (not isinstance(ref, ArtifactRef) or ref.size_bytes != len(raw)
            or ref.digest != hashlib.sha256(raw).hexdigest()
            or ref.store_id != store.store_id or ref.media_type != media_type):
        _fail("CORRUPT_ARTIFACT", "store returned a mismatched artifact ref")
    return ref


def _ref_from_doc(doc):
    from ..contracts.dataflow_codec import artifact_reference_from_fields
    return artifact_reference_from_fields(doc)


def _require_state(channels):
    if not isinstance(channels, ChannelSetState):
        _fail("INVALID_CONTRACT", "channels must be a ChannelSetState ledger")
    return channels


# -- X001 ---------------------------------------------------------------------

def open_channels(specs, *, services):
    """Assemble the worker-local channel set from settled v3 specs.

    The current ExchangeSpec owns membership and distribution validation. The
    bounded ledger is built once (X016) and a fresh routing ledger bound to the
    common route epoch is attached (X018). Nothing is opened against a stale
    plan: the caller's services carry the fence and the stop check.
    """
    if not isinstance(specs, tuple):
        _fail("INVALID_CONTRACT", "specs must be a tuple of ExchangeSpec")
    services.check_stop()
    state = ChannelSetState(specs, bounds=services.bounds)
    counters = RoutingCounters(values={}, route_epoch=state.route_epoch)
    state.bind_routing(counters)
    return state


# -- X002 ---------------------------------------------------------------------

def encode_record(record, *, bounds):
    """Encode one record into the versioned typed transfer document.

    The document is a self-contained provenance sidecar plus exactly one
    payload (inline tagged value or durable ref descriptor). Negative zero,
    tuple/list identity, bytes and numeric types survive the roundtrip; code
    objects are rejected. encoded_bytes is measured, never trusted.
    """
    if not isinstance(bounds, Bounds):
        _fail("INVALID_CONTRACT", "bounds must be a Bounds declaration")
    _validate_record(record)
    from demiflow.execution.contracts.record_codec import encode_document
    raw = encode_document(record, bounds)
    return EncodedRecord(record_id=record.record_id, encoding=RECORD_ENCODING, data=raw,
                         ref=None, encoded_bytes=len(raw),
                         decoded_upper_bytes=len(raw), sequence=record.sequence)


# -- X003 ---------------------------------------------------------------------

def resolve_record(encoded, *, store, bounds, frame_call=None):
    """Resolve an encoded record back to the original Record, verifying content.

    The declared decode ceiling is checked before any allocation. Inline
    documents must re-encode canonically (tamper detection); ref payloads are
    read bounded from the same store, size- and digest-checked, and decoded
    under the row budget. Provenance (source_position) travels in the sidecar.
    """
    if not isinstance(encoded, EncodedRecord):
        _fail("INVALID_CONTRACT", "encoded must be an EncodedRecord")
    if not isinstance(bounds, Bounds):
        _fail("INVALID_CONTRACT", "bounds must be a Bounds declaration")
    if encoded.encoding != RECORD_ENCODING:
        _fail("INVALID_CONTRACT", "unsupported record encoding")
    from demiflow.execution.contracts.record_codec import document_limit, decode_document
    from demiflow.execution.storage.streams import read_document
    if encoded.decoded_upper_bytes > document_limit(bounds):
        _fail("BUDGET_EXCEEDED", "decoded record exceeds the row byte budget")
    # EncodedRecord owns exactly one *transfer document*: inline bytes or a
    # reference to those bytes. A business payload ref lives inside that
    # document together with provenance; it is not a second EncodedRecord body.
    if frame_call is not None and encoded.data is None:
        from ..contracts.record_codec import admit_workspace
        frame_call(admit_workspace, 2 * encoded.ref.size_bytes + 512, bounds)
    raw = encoded.data if encoded.data is not None else read_document(encoded.ref, store, bounds)
    if len(raw) != encoded.encoded_bytes:
        _fail("CORRUPT_ARTIFACT", "encoded record size mismatch")
    options = dict(record_id=encoded.record_id, sequence=encoded.sequence, bounds=bounds)
    skeleton = (decode_document(raw, **options) if frame_call is None else
                frame_call(decode_document, raw, **options))
    ref = skeleton.payload_ref
    if ref is None:
        return skeleton
    _validate_artifact_ref(ref, "record payload ref")
    if ref.store_id != store.store_id:
        _fail("INVALID_CONTRACT", "record ref belongs to a different store domain")
    from demiflow.execution.contracts.record_codec import is_arrow_record
    from demiflow.execution.storage.arrow_payload import batch_cache
    if is_arrow_record(skeleton):
        batch_cache(store, bounds).locate(skeleton)
        return skeleton
    payload = _read_bounded(store, ref, max_bytes=bounds.max_row_bytes, frame_call=frame_call, bounds=bounds)
    if len(payload) != ref.size_bytes or hashlib.sha256(payload).hexdigest() != ref.digest:
        _fail("CORRUPT_ARTIFACT", "record payload size/digest mismatch")
    if frame_call is not None:
        from ..contracts.record_codec import raw_workspace, admit_workspace, retained_record_bytes
        frame_call(admit_workspace, raw_workspace(payload), bounds,
                   retained=len(raw) + retained_record_bytes(skeleton, bounds))
    _decode_payload(payload, max_bytes=bounds.max_row_bytes)
    return skeleton


# -- X004 ---------------------------------------------------------------------

def route_record(record, *, spec, state, producer_partition=None):
    """Select reader(s) for one record with a recoverable routing ordinal.

    The ordinal is drawn once per call for every routing kind so a resumed run
    continues the same rebalance/target suffix. Hash keys use the versioned
    stable codec digest (never Python hash); broadcast delivers to every reader
    with a per-(record, edge, reader, ordinal) delivery identity. The record is gated
    through the shared codec (X002 encoding) against the channel byte window
    before routing. K4 control envelopes remain a separate explicit bridge;
    routing never embeds business bytes in a discarded control document.
    """
    _, window = _route_context(record, spec=spec, state=state, advance=False)
    if record.inline is not None:
        payload_raw = _encode_payload(record.inline, max_bytes=window)
        if len(payload_raw) != record.encoded_bytes:
            _fail("INVALID_CONTRACT", "record encoded_bytes misreports the inline payload size")
    elif record.encoded_bytes > window:
        _fail("BUDGET_EXCEEDED", "record exceeds the channel byte window")
    # Routing validates the actual typed data record above. It must not copy
    # business payload into a legacy control envelope just to discard it: v3
    # sends bounded data bytes and small authenticated control locators. The
    # explicit frozen K4 bridge still validates its own inline/ref callers.
    if producer_partition is not None and producer_partition not in spec.producer_partitions:
        _fail('FENCED', 'routing producer is outside the sealed channel')
    ordinal = state.current_ordinal(spec.channel_id)
    targets = _route_targets(record, spec=spec, ordinal=ordinal, window=window,
                             producer_partition=producer_partition)
    if state.next_ordinal(spec.channel_id) != ordinal:
        _fail('FENCED', 'routing counter changed outside its original serial owner')
    return _routed_records(record, spec=spec, ordinal=ordinal, targets=targets)


def _route_record_document(record, *, spec, state, bounds, resident_bytes=None, retained=0,
                           producer_partition=None, encode=True, selected_target=None):
    """One authenticated payload encoding for routing and worker publication.

    The payload channel window and the full document row bound are distinct.
    Returned bytes belong only to this invocation and can be shared by its
    broadcast readers; there is no payload cache or alternate routing state.
    """
    if not isinstance(bounds, Bounds):
        _fail("INVALID_CONTRACT", "bounds must be a Bounds declaration")
    _, window = _route_context(record, spec=spec, state=state, advance=False, validate=False)
    if record.payload_ref is not None and record.encoded_bytes > window:
        _fail("BUDGET_EXCEEDED", "record exceeds the channel byte window")
    from demiflow.execution.contracts.record_codec import encode_document, _typed_shape, _admit, resident_limit
    if type(encode) is not bool:
        _fail('INVALID_CONTRACT', 'routing encode flag must be bool')
    if producer_partition is not None and producer_partition not in spec.producer_partitions:
        _fail('FENCED', 'routing producer is outside the sealed channel')
    if encode:
        raw = encode_document(record, bounds, payload_limit=window, resident_bytes=resident_bytes, retained=retained)
    else:
        _validate_record(record)
        if record.inline is not None:
            size, native, _ = _typed_shape(record.inline, min(window, bounds.max_row_bytes))
            if size != record.encoded_bytes:
                _fail('INVALID_CONTRACT', 'record encoded_bytes misreports the immutable payload size')
            _admit(retained + native, resident_limit(bounds, resident_bytes))
        raw = None
    # Codec admission can wait for original peer ACKs. A refused/retried
    # workspace must not consume a routing ordinal or change delivery identity.
    ordinal = state.current_ordinal(spec.channel_id)
    targets = _route_targets(record, spec=spec, ordinal=ordinal, window=window,
                             producer_partition=producer_partition, selected_target=selected_target)
    if state.next_ordinal(spec.channel_id) != ordinal:
        _fail('FENCED', 'routing counter changed outside its original serial owner')
    return _routed_records(record, spec=spec, ordinal=ordinal, targets=targets), raw


def _route_context(record, *, spec, state, advance=True, validate=True):
    if validate:
        _validate_record(record)
    elif not isinstance(record, Record):
        _fail("INVALID_CONTRACT", "value must be a Record")
    if not isinstance(spec, ExchangeSpec):
        _fail("INVALID_CONTRACT", "spec must be an ExchangeSpec")
    if not isinstance(state, RoutingCounters):
        _fail("INVALID_CONTRACT", "state must be a RoutingState ledger")
    if state.route_epoch != spec.route_epoch:
        _fail('FENCED', 'routing ledger belongs to another route_epoch')
    state.current_ordinal(spec.channel_id)
    if spec.chunk_domain_id is not None:
        _fail('FENCED', 'chunk domain cannot use per-record channel routing')
    if spec.routing not in _ROUTINGS:
        _fail("INVALID_CONTRACT", "unsupported routing kind")
    consumers = spec.consumer_partitions
    if not consumers:
        _fail("INVALID_CONTRACT", "channel has no reader")
    _ident(spec.channel_id, "channel_id")
    _nonneg_int(spec.route_epoch, "route_epoch")
    ordinal = state.next_ordinal(spec.channel_id) if advance else None
    window = spec.storage_bytes if spec.mode == "finite_sealed" else spec.credit_bytes
    return ordinal, window


def _routed_records(record, *, spec, ordinal, targets):
    return tuple(RoutedRecord(reader_id=target,
                              delivery_id=identity(["dataflow-delivery-v3", record.record_id,
                                                    spec.edge_id, target, ordinal]),
                              record=record)
                 for target in targets)


def _route_targets(record, *, spec, ordinal, window, producer_partition=None, selected_target=None):
    """Select original reader IDs after the caller authenticates the record.

    Live routing owns validation, the ordinal and delivery identities above.
    Reading an immutable finite input already verifies the complete canonical
    record, so it can check this same rule without encoding the payload again
    or creating delivery identities that will never be sent.
    """
    consumers = spec.consumer_partitions
    if spec.routing == 'adaptive':
        if producer_partition is None or type(selected_target) is not str or selected_target not in consumers:
            _fail('FENCED', 'Adaptive routing requires one selected reader of the original channel')
        return (selected_target,)
    if selected_target is not None:
        _fail('INVALID_CONTRACT', 'Only adaptive routing accepts a selected reader')
    if spec.routing == "forward":
        if producer_partition is None:
            if len(consumers) != 1:
                _fail("INVALID_CONTRACT", "Forward ordinal routing needs its original producer partition")
            targets = consumers
        else:
            from .streams import exchange_stream_targets
            targets = exchange_stream_targets(spec, producer_partition)
    elif spec.routing == "hash":
        if not spec.keys:
            _fail("INVALID_CONTRACT", "hash routing needs declared keys")
        if record.inline is None:
            _fail("INVALID_CONTRACT", "hash routing needs inline key values")
        distribution = spec.distribution
        if distribution is not None and distribution.key_encoding_version == 'relational-key-v1':
            from demiflow.operators.relational import group_key_row
            from demiflow.execution.contracts.relational_keys import group_key
            from demiflow.execution.contracts.dataflow import thaw_record_value
            selected = group_key_row(record.inline, spec.keys)
            _validate_tree(list(selected.values()), max_bytes=window)
            keys = {key: thaw_record_value(selected[key]) for key in spec.keys}
            raw = group_key(keys, spec.keys).encode('utf-8')
            digest = hashlib.sha256(raw).digest()
        else:
            # The typed-record distribution retains its original strict
            # declared-column rule. Grouping's NULL policy belongs to 10.
            values = [record.inline[key] for key in spec.keys]
            _validate_tree(values, max_bytes=window)
            raw = _codec_dumps([_encode_value(value) for value in values])
            digest = hashlib.sha256(RECORD_ENCODING.encode("utf-8") + b"\x00" + raw).digest()
        targets = (consumers[int.from_bytes(digest[:8], "big") % len(consumers)],)
    elif spec.routing == "rebalance":
        targets = (consumers[ordinal % len(consumers)],)
    elif spec.routing == "target":
        if not spec.keys:
            _fail("INVALID_CONTRACT", "target routing needs a declared key")
        if record.inline is None:
            _fail("INVALID_CONTRACT", "target routing needs an inline target value")
        try:
            value = record.inline[spec.keys[0]]
        except KeyError as exc:
            raise DataflowError("INVALID_CONTRACT", "record is missing the target key") from exc
        if type(value) is not str or value not in consumers:
            _fail("INVALID_CONTRACT", "target value is not a reader of this channel")
        targets = (value,)
    else:
        targets = consumers
    return targets


# -- X005 ---------------------------------------------------------------------

def reserve_credit(channel_id, reader_id, *, rows, size_bytes, operation_id, state):
    """Reserve one connection's credit window atomically (X016 ledger).

    Same operation_id with identical content is idempotent; a conflicting reuse
    is INVALID_CONTRACT. A single record larger than the window can never be
    admitted (BUDGET_EXCEEDED, non-retryable); window exhaustion is the waitable
    CAPACITY_PENDING. Credit is returned only by release after confirmation.
    """
    state = _require_state(state)
    return state.reserve(channel_id, reader_id, rows=rows, size_bytes=size_bytes,
                         operation_id=operation_id)


# -- X006 ---------------------------------------------------------------------

def publish_segment(records, *, spec, store, operation_id):
    """Durable write -> verify -> publish one bounded segment (no tiny files).

    The segment manifest binds channel/route_epoch/producer membership and the
    sequence interval to a content digest; its logical id is the frozen identity
    formula over that binding. Publication is content-addressed: a retry after a
    lost response (same operation_id, same records) yields the same physical
    artifact and never double-charges. Before the atomic put completes nothing
    is visible. Non-checkpoint incremental publication is legal.
    """
    _ident(operation_id, "operation_id")
    if not isinstance(spec, ExchangeSpec):
        _fail("INVALID_CONTRACT", "spec must be an ExchangeSpec")
    if not isinstance(records, tuple) or not records:
        _fail("INVALID_CONTRACT", "records must be a nonempty tuple of EncodedRecord")
    entries = []
    previous = -1
    for encoded in records:
        if not isinstance(encoded, EncodedRecord):
            _fail("INVALID_CONTRACT", "segment records must be EncodedRecord")
        if encoded.encoding != RECORD_ENCODING or type(encoded.data) is not bytes:
            _fail("INVALID_CONTRACT", "segment record encoding is unsupported")
        if len(encoded.data) != encoded.encoded_bytes:
            _fail("CORRUPT_ARTIFACT", "segment record size mismatch")
        if encoded.sequence <= previous:
            _fail("INVALID_CONTRACT", "segment sequences must be strictly increasing")
        previous = encoded.sequence
        entry = {"record_id": encoded.record_id, "sequence": encoded.sequence,
                 "encoded_bytes": encoded.encoded_bytes,
                 "data_b64": base64.b64encode(encoded.data).decode("ascii"),
                 "ref": None, "data_ref": None}
        if encoded.ref is not None:
            _validate_artifact_ref(encoded.ref, "segment record ref")
            entry["ref"] = _ref_document(encoded.ref)
            entry["data_ref"] = artifact_to_data_ref(encoded.ref, reader_domain=spec.read_domain,
                                                     owner=spec.channel_id)
        entries.append(entry)
    content_digest = hashlib.sha256(document(entries)).hexdigest()
    sequence_start = records[0].sequence
    sequence_end = records[-1].sequence
    segment_id = identity(["dataflow-segment-v3", spec.channel_id, spec.route_epoch,
                           list(spec.producer_partitions), sequence_start, sequence_end,
                           content_digest])
    manifest = {"schema": _SEGMENT_SCHEMA, "channel_id": spec.channel_id, "edge_id": spec.edge_id,
                "route_epoch": spec.route_epoch,
                "producer_partitions": list(spec.producer_partitions),
                "sequence_start": sequence_start, "sequence_end": sequence_end,
                "count": len(records), "segment_id": segment_id,
                "content_digest": content_digest, "records": entries}
    raw = document(manifest)
    if spec.mode == "finite_sealed" and len(raw) > spec.storage_bytes:
        _fail("BUDGET_EXCEEDED", "segment exceeds the sealed storage reservation")
    return _put_verified(store, raw, media_type=SEGMENT_MEDIA_TYPE)


# -- X007 ---------------------------------------------------------------------

def seal_scope(scope_id, producers, *, store):
    """Seal a scope only when every member succeeded with a complete manifest.

    Empty success scopes seal (zero-row producers carry last_sequence=-1 and an
    empty manifest); cancelled/failed/unknown members never seal. Each manifest
    must exist in the store. The seal artifact is content-addressed and
    idempotent for the same membership.
    """
    _ident(scope_id, "scope_id")
    if not isinstance(producers, tuple) or not producers:
        _fail("INVALID_CONTRACT", "producers must be a nonempty tuple of ProducerCompletion")
    if not isinstance(producers[0], ProducerCompletion):
        _fail("INVALID_CONTRACT", "producers must be ProducerCompletion values")
    seen = set()
    generation = producers[0].generation
    members = []
    for completion in producers:
        if not isinstance(completion, ProducerCompletion):
            _fail("INVALID_CONTRACT", "producers must be ProducerCompletion values")
        _ident(completion.partition_id, "producer partition_id")
        if completion.partition_id in seen:
            _fail("INVALID_CONTRACT", "duplicate producer partition in scope")
        seen.add(completion.partition_id)
        if completion.status != "succeeded":
            _fail("INVALID_CONTRACT", "scope member has not succeeded: " + completion.status)
        if completion.generation != generation:
            _fail("INVALID_CONTRACT", "scope members disagree on generation")
        _nonneg_int(generation, "generation")
        if completion.last_sequence < -1:
            _fail("INVALID_CONTRACT", "last_sequence must be >= -1")
        _validate_artifact_ref(completion.manifest_ref, "producer manifest_ref")
        if not store.inspect(completion.manifest_ref):
            _fail("CORRUPT_ARTIFACT", "producer manifest is missing from the store")
        members.append({"partition_id": completion.partition_id, "generation": completion.generation,
                        "status": completion.status, "last_sequence": completion.last_sequence,
                        "manifest_ref": _ref_document(completion.manifest_ref)})
    members.sort(key=lambda member: member["partition_id"])
    seal = {"schema": _SEAL_SCHEMA, "scope_id": scope_id, "generation": generation,
            "membership": [member["partition_id"] for member in members],
            "producers": members, "status": "success"}
    raw = document(seal)
    return _put_verified(store, raw, media_type=SEAL_MEDIA_TYPE)


# -- X008 ---------------------------------------------------------------------

def snapshot_channels(channels, *, cut, store, work_id=None, frontier=None, exact_coverage=None, demand_evidence=None):
    """Seal every channel's cut state into one durable document per channel.

    Buffered records are published as a durable segment (even in memory mode:
    cut-referenced rows must survive recovery) while the live buffer stays
    intact for the running data plane. The state document carries the sequence
    frontier, routing ordinal, reader windows, outstanding leases and lifecycle
    facts as plain Json. ``exact_coverage`` adds versioned original block ranges
    only for natural completion; omitted ranges never upgrade old evidence. A final cut over a fully succeeded finite_sealed scope
    also produces the scope seal. Nothing is released here - reclaim owns that.
    """
    state = _require_state(channels)
    if state.closed:
        _fail("FENCED", "channel set is closed")
    if cut is not None and any(state.spec(key).routing == 'adaptive' for key in state.channel_ids()):
        _fail('UNSUPPORTED_CAPABILITY', 'Adaptive streams require independent operator checkpoints')
    if demand_evidence is not None:
        state.record_demand_evidence(demand_evidence)
    if cut is None:
        return _snapshot_completion(state, store=store, work_id=work_id, frontier=frontier, exact_coverage=exact_coverage)
    if (not isinstance(cut, CutRequest) or exact_coverage is not None
            or (work_id is None) != (frontier is None)
            or work_id is not None and not _is_digest(work_id)):
        _fail("INVALID_CONTRACT", "live channel snapshots require their original CutRequest and paired work/frontier")
    by_channel = None if frontier is None else _frontier_projection(state, frontier)
    _ident(cut.cut_id, "cut_id")
    refs = {}
    remaining = min(state.bounds.max_control_bytes, state.bounds.max_state_bytes)
    for channel_id in state.channel_ids():
        spec = state.spec(channel_id)
        doc = _snapshot_channel(state, spec, store=store, operation_id=cut.cut_id)
        members = state.completions(channel_id) if spec.mode == 'finite_sealed' else {}
        if len(members) == 1 and next(iter(members.values())).status == 'succeeded':
            # A live work can seal an outgoing edge before the whole work
            # finishes. Preserve that actual producer fact in the already
            # versioned optional field, just as natural completion does.
            # Multi-producer scope state uses the full scope seal below.
            member, = members.values()
            doc['completions'] = [dict(partition_id=member.partition_id,
                generation=member.generation, status=member.status,
                last_sequence=member.last_sequence, manifest_ref=_ref_document(member.manifest_ref))]
        doc["cut_id"] = cut.cut_id
        doc["plan_revision"] = cut.plan_revision
        if by_channel is not None and spec.mode != 'memory_incremental':
            fields = by_channel[channel_id]
            _validate_frontier(fields, spec, doc, state.bounds)
            doc.update(work_id=work_id, exact_coverage=None, **fields)
        if cut.final and spec.mode == "finite_sealed":
            completions = state.completions(channel_id)
            if (set(completions) == set(spec.producer_partitions)
                    and all(c.status == "succeeded" for c in completions.values())):
                seal_ref = seal_scope(spec.scope_id,
                                      tuple(completions[p] for p in sorted(completions)),
                                      store=store)
                state.set_seal(channel_id, seal_ref)
                doc["seal_ref"] = _ref_document(seal_ref)
        raw = _completion_document(doc, remaining)
        refs[channel_id] = _put_verified(store, raw, media_type=CHANNEL_STATE_MEDIA_V8 if 'demand_evidence' in doc else CHANNEL_STATE_MEDIA_V6)
        remaining -= len(raw)
    return refs


def _snapshot_channel(state, spec, *, store, operation_id):
    channel_id = spec.channel_id
    items = state.buffer_items(channel_id)
    segment_ref = None
    if items:
        segment_ref = publish_segment(tuple(encoded for _, encoded in items), spec=spec,
                                      store=store, operation_id=operation_id)
    doc = state.snapshot_document(channel_id)
    seal_ref = state.seal_ref(channel_id)
    doc["buffer_segment"] = _ref_document(segment_ref) if segment_ref is not None else None
    doc["seal_ref"] = _ref_document(seal_ref) if seal_ref is not None else None
    return doc


def _frontier_projection(state, frontier):
    """Split one bounded runner frontier by its real physical channels."""
    if not isinstance(frontier, Mapping) or set(frontier) != _FRONTIER_KEYS:
        _fail("INVALID_CONTRACT", "whole channel v2 completion requires all five frontier fields")
    from demiflow.execution.contracts.dataflow import thaw_json

    specs = {spec.edge_id: spec.channel_id for spec in state.specs}
    values = {channel_id: {"closed_inputs": [], "emitted_eoi": [],
                           "durable_deliveries": {}, "consumed_deliveries": {}, "transport_tails": {}}
              for channel_id in state.channel_ids()}
    for name in ("closed_inputs", "emitted_eoi"):
        edges = frontier[name]
        if type(edges) not in (tuple, list) or any(type(edge) is not str for edge in edges):
            _fail("INVALID_CONTRACT", "channel EOI frontier must be an edge sequence")
        if len(edges) > len(specs) or len(edges) != len(set(edges)) or set(edges) - specs.keys():
            _fail("INVALID_CONTRACT", "channel EOI frontier names an unowned or repeated edge")
        for edge in sorted(edges):
            values[specs[edge]][name].append(edge)
    for name in ("durable_deliveries", "consumed_deliveries"):
        deliveries = frontier[name]
        if not isinstance(deliveries, Mapping):
            _fail("INVALID_CONTRACT", "channel delivery frontier must be a mapping")
        if len(deliveries) > state.bounds.max_pending_events:
            _fail("BUDGET_EXCEEDED", "channel delivery frontier exceeds the original control window")
        for delivery_id, item in deliveries.items():
            _ident(delivery_id, "delivery_id")
            channel_id = item
            if name == "durable_deliveries":
                if not isinstance(item, Mapping) or set(item) != _DELIVERY_KEYS or type(item["edge_id"]) is not str:
                    _fail("INVALID_CONTRACT", "durable channel frontier requires its original delivery facts")
                channel_id = specs.get(item["edge_id"])
            if type(channel_id) is not str or channel_id not in values:
                _fail("INVALID_CONTRACT", "delivery frontier names an unowned channel")
            values[channel_id][name][delivery_id] = thaw_json(item)
    tails = frontier['transport_tails']
    if not isinstance(tails, Mapping) or set(tails) - specs.keys():
        _fail('INVALID_CONTRACT', 'completion tails name an unowned edge')
    for edge, targets in tails.items():
        if not isinstance(targets, Mapping):
            _fail('INVALID_CONTRACT', 'completion tails must carry bounded target ordinals')
        values[specs[edge]]['transport_tails'][edge] = thaw_json(targets)
    return values


def _snapshot_completion(state, *, store, work_id, frontier, exact_coverage=None):
    if not _is_digest(work_id):
        _fail("INVALID_CONTRACT", "channel completion requires its original whole work id")
    by_channel = _frontier_projection(state, frontier)
    exact = None
    if exact_coverage is not None:
        from .completion_coverage import project_completion_coverage
        exact = project_completion_coverage(exact_coverage, specs=state.specs, bounds=state.bounds)
    metadata_limit = min(state.bounds.max_state_bytes, state.bounds.max_control_bytes)
    saved = {}
    used = 0
    for spec in state.specs:
        fields = by_channel[spec.channel_id]
        _validate_frontier(fields, spec, state.snapshot_document(spec.channel_id), state.bounds)
        channel_state = _snapshot_channel(state, spec, store=store, operation_id=work_id)
        completions = state.completions(spec.channel_id)
        if completions:
            channel_state["completions"] = [
                {"partition_id": part, "generation": item.generation, "status": item.status,
                 "last_sequence": item.last_sequence, "manifest_ref": _ref_document(item.manifest_ref)}
                for part, item in sorted(completions.items())]
        unused = exact is not None and "unused_inputs" in exact[spec.channel_id]
        doc = {"schema": _COMPLETION_SCHEMA_V5 if unused else _COMPLETION_SCHEMA_V4, "work_id": work_id, **fields,
               "channel_state": channel_state,
               "exact_coverage": None if exact is None else exact[spec.channel_id]}
        raw = _completion_document(doc, metadata_limit - used)
        saved[spec.channel_id] = _put_verified(store, raw, media_type=CHANNEL_COMPLETION_MEDIA_V5 if unused else CHANNEL_COMPLETION_MEDIA_V4)
        used += len(raw)
    return saved


def _is_digest(value):
    return type(value) is str and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _bounded_integer(value, minimum=0):
    return type(value) is int and minimum <= value < 2**63


def _completion_document(doc, maximum):
    try:
        return document(doc, maximum)
    except RecoveryContractError as exc:
        raise DataflowError("BUDGET_EXCEEDED", "channel completion exceeds its bounded metadata") from exc


def _read_verified_json(ref, *, store, media_type, max_bytes, frame_call=None, bounds=None):
    if ref.media_type != media_type:
        _fail("CORRUPT_ARTIFACT", "channel evidence has an unexpected media type")
    if ref.size_bytes > max_bytes:
        _fail("BUDGET_EXCEEDED", "channel evidence exceeds its read bound")
    raw = _read_bounded(store, ref, max_bytes=max_bytes, frame_call=frame_call, bounds=bounds)
    if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
        _fail("CORRUPT_ARTIFACT", "channel evidence differs from its content identity")
    try:
        if frame_call is None:
            doc = json.loads(raw)
        else:
            from demiflow.execution.contracts.record_codec import decode_metadata, admit_workspace, json_copy_workspace, metadata_bytes
            doc = frame_call(decode_metadata, raw, bounds)
            frame_call(admit_workspace, len(raw) + json_copy_workspace(doc), bounds, retained=metadata_bytes(doc))
        canonical = type(doc) is dict and document(doc, max_bytes) == raw
    except (ValueError, RecoveryContractError):
        canonical = False
    if not canonical:
        _fail("CORRUPT_ARTIFACT", "channel evidence is not a canonical object")
    return doc


def _validate_completion_state(doc, spec, bounds):
    current = type(doc) is dict and doc.get('schema') in (_STATE_SCHEMA_V6, _STATE_SCHEMA_V7, _STATE_SCHEMA_V8)
    keys = _STATE_KEYS | ({'distribution'} if current else set())
    if (type(doc) is not dict or set(doc) - _STATE_OPTIONAL_KEYS != keys
            or doc["schema"] not in (_STATE_SCHEMA, _STATE_SCHEMA_V4, _STATE_SCHEMA_V5, _STATE_SCHEMA_V6, _STATE_SCHEMA_V7, _STATE_SCHEMA_V8)
            or (doc["channel_id"], doc["edge_id"], doc["mode"], doc["routing"])
            != (spec.channel_id, spec.edge_id, spec.mode, spec.routing)):
        _fail("CORRUPT_ARTIFACT", "saved completion belongs to a different channel spec")
    if ('demand_evidence' in doc) != (doc['schema'] == _STATE_SCHEMA_V8):
        _fail('CORRUPT_ARTIFACT', 'Demand evidence requires original channel-state-v8')
    if 'demand_evidence' in doc:
        from .demand_evidence import read_evidence
        proof = read_evidence(doc['demand_evidence'], bounds=bounds)
        from .streams import exchange_stream_targets
        direct = [e for e in proof['demand_edges'] if e['stream']['edge_id'] == spec.edge_id]
        if not direct or any(e['stream']['route_epoch'] != spec.route_epoch or
                e['stream']['target_partition'] not in exchange_stream_targets(spec, e['stream']['producer_partition']) for e in direct):
            _fail('FENCED', 'Channel demand proof changes its original stream')
    if current and doc['distribution'] != distribution_document(spec):
        _fail('FENCED', 'saved channel changes its original sealed distribution')
    if not _bounded_integer(doc["route_epoch"]) or doc["route_epoch"] != spec.route_epoch:
        _fail("FENCED", "saved completion belongs to another route epoch")
    if any(not _bounded_integer(doc[key]) for key in (
            "sequence_next", "routing_ordinal", "buffer_bytes", "resident_bytes", "lease_bytes")):
        _fail("CORRUPT_ARTIFACT", "channel completion has an invalid sequence or budget")
    if (doc["buffer_bytes"] > doc["resident_bytes"]
            or doc["resident_bytes"] > bounds.max_resident_bytes):
        _fail("CORRUPT_ARTIFACT", "channel completion exceeds its recorded resident window")
    eoi = doc["eoi"]
    if (type(eoi) is not list or any(type(part) is not str for part in eoi)
            or eoi != sorted(set(eoi)) or set(eoi) - set(spec.producer_partitions)):
        _fail("CORRUPT_ARTIFACT", "channel completion contains foreign EOI members")
    if "stopped" in doc:
        stops = doc["stopped"]
        if (type(stops) is not list or any(type(part) is not str for part in stops)
                or stops != sorted(set(stops)) or set(stops) - set(spec.producer_partitions)
                or set(stops) & set(eoi)):
            _fail("CORRUPT_ARTIFACT", "channel completion contains a foreign stopped producer")
    readers = doc["readers"]
    if type(readers) is not dict or set(readers) != set(spec.consumer_partitions):
        _fail("CORRUPT_ARTIFACT", "channel completion differs from the sealed reader set")
    leases = doc["leases"]
    if type(leases) is not list or len(leases) > bounds.max_pending_events:
        _fail("CORRUPT_ARTIFACT", "channel completion has an invalid lease table")
    outstanding = {reader: [0, 0] for reader in readers}
    operation_ids = set()
    for lease in leases:
        if (type(lease) is not dict or set(lease) != {"operation_id", "reader_id", "rows", "size_bytes"}
                or type(lease["reader_id"]) is not str or lease["reader_id"] not in readers
                or not _is_digest(lease["operation_id"]) or lease["operation_id"] in operation_ids
                or not _bounded_integer(lease["rows"], 1) or not _bounded_integer(lease["size_bytes"])):
            _fail("CORRUPT_ARTIFACT", "channel completion contains an invalid outstanding lease")
        operation_ids.add(lease["operation_id"])
        costs = outstanding[lease["reader_id"]]
        costs[0] += lease["rows"]
        costs[1] += lease["size_bytes"]
    if sum(cost[1] for cost in outstanding.values()) > doc["lease_bytes"]:
        _fail("CORRUPT_ARTIFACT", "channel completion omits original lease bytes")
    for reader, saved in readers.items():
        rows, size = outstanding[reader]
        if (type(saved) is not dict or set(saved) != {"cursor", "rows_left", "bytes_left", "tombstone"}
                or not _bounded_integer(saved["cursor"], -1) or not _bounded_integer(saved["rows_left"])
                or not _bounded_integer(saved["bytes_left"])
                or saved["rows_left"] + rows != spec.credit_rows
                or saved["bytes_left"] + size != spec.credit_bytes
                or (saved["tombstone"] is not None and type(saved["tombstone"]) is not str)):
            _fail("CORRUPT_ARTIFACT", "channel completion reader credit does not conserve its original grant")
    if doc["tombstone"] is not None and type(doc["tombstone"]) is not str:
        _fail("CORRUPT_ARTIFACT", "channel completion has an invalid tombstone")


def _validate_frontier(fields, spec, doc, bounds, *, legacy=False):
    if not legacy:
        tails = fields.get('transport_tails')
        if type(tails) is not dict or set(tails) - {spec.edge_id}:
            _fail('CORRUPT_ARTIFACT', 'v2 completion lacks exact target tail facts')
        targets = tails.get(spec.edge_id, {})
        if (type(targets) is not dict or set(targets) - set(spec.consumer_partitions)
                or any(not _bounded_integer(last) or last >= doc['routing_ordinal'] for last in targets.values())):
            _fail('CORRUPT_ARTIFACT', 'completion target tail exceeds actual route frontier')
    for name in ("closed_inputs", "emitted_eoi"):
        if fields[name] not in ([], [spec.edge_id]):
            _fail("CORRUPT_ARTIFACT", "channel completion names another edge frontier")
    deliveries, consumed = fields["durable_deliveries"], fields["consumed_deliveries"]
    if (type(deliveries) is not dict or type(consumed) is not dict
            or any(not _is_digest(key) or ch != spec.channel_id for key, ch in consumed.items())):
        _fail("CORRUPT_ARTIFACT", "channel completion has an invalid delivery frontier")
    if max(len(deliveries), len(consumed)) > bounds.max_pending_events:
        _fail("BUDGET_EXCEEDED", "channel completion delivery window is full")
    if (deliveries or consumed) and spec.mode != "durable_incremental":
        _fail("CORRUPT_ARTIFACT", "only durable delivery ids belong in completion")
    leases = {lease["operation_id"]: lease for lease in doc["leases"]}
    if set(leases) != set(deliveries):
        _fail("CAPACITY_PENDING", "whole channel has an unproven or non-durable outstanding delivery")
    for delivery_id, payload in deliveries.items():
        if not legacy:
            block = _durable_block(payload)
            lease = leases[delivery_id]
            if (payload['delivery_id'] != delivery_id or payload['edge_id'] != spec.edge_id
                    or payload['producer_partition'] not in spec.producer_partitions
                    or payload['target_partition'] != lease['reader_id']
                    or payload['route_epoch'] != spec.route_epoch
                    or block.row_count != lease['rows'] or block.encoded_bytes != lease['size_bytes']
                    or payload['last_route_sequence'] is not None and payload['last_route_sequence'] >= doc['routing_ordinal']):
                _fail('CORRUPT_ARTIFACT', 'completion block changed its original route/credit binding')
            continue
        if (type(payload) is not dict or set(payload) != _LEGACY_DELIVERY_KEYS
                or payload["delivery_id"] != delivery_id or not _is_digest(delivery_id)
                or not _is_digest(payload["record_id"]) or payload["edge_id"] != spec.edge_id
                or payload["producer_partition"] not in spec.producer_partitions
                or payload["target_partition"] != leases[delivery_id]["reader_id"]
                or not _bounded_integer(payload["sequence"]) or not _bounded_integer(payload["route_epoch"])
                or payload["route_epoch"] != spec.route_epoch or not _bounded_integer(payload["route_sequence"])
                or payload["route_sequence"] >= doc["routing_ordinal"] or leases[delivery_id]["rows"] != 1):
            _fail("CORRUPT_ARTIFACT", "channel completion changed an original delivery binding")
        routed_id = identity(["dataflow-delivery-v3", payload["record_id"], spec.edge_id,
                              payload["target_partition"], payload["route_sequence"]])
        if delivery_id != identity(["producer-delivery-v3", payload["producer_partition"], routed_id]):
            _fail("CORRUPT_ARTIFACT", "channel completion changed a routed delivery identity")
        if _ref_from_doc(payload["ref"]).media_type != "application/x-demiflow-record-v3":
            _fail("CORRUPT_ARTIFACT", "channel completion delivery has no durable record ref")


def _segment_members(manifest, *, bounds):
    """Validate the original segment grammar for both recovery and typed GC."""
    required = {"schema", "channel_id", "edge_id", "route_epoch", "producer_partitions",
                "sequence_start", "sequence_end", "count", "segment_id", "content_digest", "records"}
    if (type(manifest) is not dict or set(manifest) != required or manifest['schema'] != _SEGMENT_SCHEMA
            or not _bounded_integer(manifest['route_epoch']) or not _is_digest(manifest['edge_id'])):
        _fail('CORRUPT_ARTIFACT', 'invalid original segment fields')
    _ident(manifest['channel_id'], 'segment channel')
    producers, records = manifest['producer_partitions'], manifest['records']
    if (type(producers) is not list or not producers or len(producers) > bounds.max_partitions
            or any(type(part) is not str for part in producers) or len(producers) != len(set(producers))
            or type(records) is not list or not records or len(records) > bounds.max_pending_events
            or not _bounded_integer(manifest['count'], 1) or manifest['count'] != len(records)
            or not _bounded_integer(manifest['sequence_start']) or not _bounded_integer(manifest['sequence_end'])):
        _fail('CORRUPT_ARTIFACT', 'invalid original segment membership or range')
    for producer in producers:
        _ident(producer, 'segment producer')
    from ..contracts.record_codec import document_limit, admit_workspace, metadata_bytes
    previous, size, encoded_size = -1, 0, 0
    for index, entry in enumerate(records):
        if (type(entry) is not dict or set(entry) != {'record_id', 'sequence', 'encoded_bytes', 'data_b64', 'ref', 'data_ref'}
                or not _is_digest(entry['record_id']) or not _bounded_integer(entry['encoded_bytes'], 1)
                or not _bounded_integer(entry['sequence']) or entry['sequence'] <= previous
                or index == 0 and entry['sequence'] != manifest['sequence_start']):
            _fail('CORRUPT_ARTIFACT', 'segment has an invalid original record interval')
        # This v3 producer always embeds the transfer document. A second body
        # reference would violate the original EncodedRecord exclusive payload.
        if entry['ref'] is not None or entry['data_ref'] is not None:
            _fail('CORRUPT_ARTIFACT', 'inline segment cannot carry a second transfer body')
        text = entry['data_b64']
        if (type(text) is not str or not text.isascii() or entry['encoded_bytes'] > document_limit(bounds)
                or len(text) != 4 * ((entry['encoded_bytes'] + 2) // 3)):
            _fail('BUDGET_EXCEEDED', 'segment record exceeds its original document bound')
        encoded_size += len(text)
        if encoded_size > min(MAX_DOCUMENT_BYTES, bounds.max_spill_bytes):
            _fail('BUDGET_EXCEEDED', 'segment exceeds its original bounded carrier')
        previous, size = entry['sequence'], size + entry['encoded_bytes']
    if previous != manifest['sequence_end']:
        _fail('CORRUPT_ARTIFACT', 'segment sequence tail differs from its records')
    admit_workspace(2 * metadata_bytes(manifest) + encoded_size, bounds)
    digest = hashlib.sha256(document(records)).hexdigest()
    expected = identity(['dataflow-segment-v3', manifest['channel_id'], manifest['route_epoch'], producers,
                         manifest['sequence_start'], manifest['sequence_end'], digest])
    if (manifest['content_digest'], manifest['segment_id']) != (digest, expected):
        _fail('CORRUPT_ARTIFACT', 'segment changed its original content identity')
    return records, size


def _seal_members(seal, *, bounds):
    if (type(seal) is not dict or set(seal) != {'schema', 'scope_id', 'generation', 'membership', 'producers', 'status'}
            or seal['schema'] != _SEAL_SCHEMA or seal['status'] != 'success'
            or not _bounded_integer(seal['generation'])):
        _fail('CORRUPT_ARTIFACT', 'invalid original finite seal')
    _ident(seal['scope_id'], 'finite seal scope')
    partitions, members = seal['membership'], seal['producers']
    if (type(partitions) is not list or not partitions or len(partitions) > bounds.max_partitions
            or any(type(part) is not str for part in partitions) or partitions != sorted(set(partitions))
            or type(members) is not list or len(members) != len(partitions)):
        _fail('CORRUPT_ARTIFACT', 'finite seal membership is not canonical')
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    admit_workspace(2 * metadata_bytes(seal), bounds)
    result = []
    for part, member in zip(partitions, members):
        if (type(member) is not dict or set(member) != {'partition_id', 'generation', 'status', 'last_sequence', 'manifest_ref'}
                or member['partition_id'] != part or member['generation'] != seal['generation']
                or not _bounded_integer(member['generation']) or member['status'] != 'succeeded'
                or not _bounded_integer(member['last_sequence'], -1)):
            _fail('CORRUPT_ARTIFACT', 'finite seal lacks its original succeeded member')
        result.append(ProducerCompletion(part, member['generation'], member['status'], member['last_sequence'],
                                         _ref_from_doc(member['manifest_ref'])))
    return tuple(result)


def _segment_record(entry, *, bounds=None):
    if bounds is not None:
        from ..contracts.record_codec import document_limit, admit_workspace
        encoded, size = entry['data_b64'], entry['encoded_bytes']
        if (type(encoded) is not str or size > document_limit(bounds)
                or len(encoded) != 4 * ((size + 2) // 3)):
            _fail('BUDGET_EXCEEDED', 'segment record exceeds its declared bounded document')
        admit_workspace(size + 64, bounds)
    try:
        data = base64.b64decode(entry["data_b64"], validate=True)
    except (ValueError, TypeError) as exc:
        raise DataflowError("CORRUPT_ARTIFACT", "buffer segment record is not valid base64") from exc
    if len(data) != entry['encoded_bytes']:
        _fail('CORRUPT_ARTIFACT', 'segment record differs from its declared length')
    ref = _ref_from_doc(entry["ref"]) if entry["ref"] is not None else None
    return EncodedRecord(record_id=entry["record_id"], encoding=RECORD_ENCODING,
                         data=data, ref=ref, encoded_bytes=entry["encoded_bytes"],
                         decoded_upper_bytes=len(data), sequence=entry["sequence"])


def _verify_completion_buffer(doc, spec, *, store, bounds, frame_call=None):
    if doc["buffer_segment"] is None:
        if doc["buffer_bytes"]:
            _fail("CORRUPT_ARTIFACT", "channel completion omitted its buffer segment")
        return
    ref = _ref_from_doc(doc["buffer_segment"])
    manifest = _read_verified_json(ref, store=store, media_type=SEGMENT_MEDIA_TYPE,
                                   max_bytes=min(MAX_DOCUMENT_BYTES, bounds.max_spill_bytes), frame_call=frame_call, bounds=bounds)
    if frame_call is not None:
        from demiflow.execution.contracts.record_codec import admit_workspace, json_copy_workspace
        frame_call(admit_workspace, 2 * json_copy_workspace(manifest), bounds)
    records, size = _segment_members(manifest, bounds=bounds)
    if ((manifest['channel_id'], manifest['edge_id'], manifest['route_epoch'], manifest['producer_partitions'])
            != (spec.channel_id, spec.edge_id, spec.route_epoch, list(spec.producer_partitions))
            or manifest['sequence_end'] >= doc['sequence_next']):
        _fail('CORRUPT_ARTIFACT', 'completion buffer differs from its sealed channel and sequence frontier')
    for entry in records:
        encoded = _segment_record(entry, bounds=bounds)
        def call(function, *args, retained=0, **kwargs):
            from ..contracts.record_codec import metadata_bytes
            return frame_call(function, *args, retained=metadata_bytes(manifest) + retained, **kwargs)
        resolve_record(encoded, store=store, bounds=bounds, frame_call=call if frame_call is not None else None)
    buffer_limit = spec.storage_bytes if spec.mode == "finite_sealed" else spec.credit_bytes
    if size != doc["buffer_bytes"] or size > buffer_limit:
        _fail("CORRUPT_ARTIFACT", "completion buffer does not conserve its original rows and bytes")
    return manifest


def _verify_completion_seal(doc, spec, *, store, bounds, frame_call=None):
    if doc["seal_ref"] is None:
        return
    if spec.mode != "finite_sealed":
        _fail("CORRUPT_ARTIFACT", "incremental completion cannot carry a finite seal")
    ref = _ref_from_doc(doc["seal_ref"])
    seal = _read_verified_json(ref, store=store, media_type=SEAL_MEDIA_TYPE, max_bytes=bounds.max_control_bytes,
                               frame_call=frame_call, bounds=bounds)
    if frame_call is not None:
        from demiflow.execution.contracts.record_codec import admit_workspace, json_copy_workspace
        frame_call(admit_workspace, json_copy_workspace(seal), bounds)
    members = _seal_members(seal, bounds=bounds)
    if (seal['scope_id'] != spec.scope_id or seal['membership'] != sorted(spec.producer_partitions)
            or any(not store.inspect(member.manifest_ref) for member in members)):
        _fail('CORRUPT_ARTIFACT', 'completion seal differs from its original finite scope or material')
    return members


def read_finite_seal_members(seal_ref, *, spec, store, bounds, frame_call=None):
    """Read the original complete finite membership without granting confirmation."""
    if type(seal_ref) is not ArtifactRef or spec.mode != 'finite_sealed':
        _fail('INVALID_CONTRACT', 'Finite membership requires the original sealed scope')
    members = _verify_completion_seal({'seal_ref': _ref_document(seal_ref)}, spec, store=store, bounds=bounds, frame_call=frame_call)
    if any(member.generation != spec.route_epoch for member in members):
        _fail('FENCED', 'Finite member generation differs from its sealed exchange')
    return members


def _whole_input_specs(work, physical, bounds):
    """Sealed boundary inputs, in their original physical order."""
    from dataclasses import fields
    from ..contracts.dataflow import Bounds, PartitionWork, PhysicalDataflow
    if (type(work) is not PartitionWork or type(physical) is not PhysicalDataflow
            or type(bounds) is not Bounds
            or any(getattr(bounds, field.name) > getattr(physical.bounds, field.name) for field in fields(bounds))):
        _fail('FENCED', 'Whole inputs require their original work, plan and bounds')
    stage = next((s for s in physical.stages if s.stage_id == work.stage_id), None)
    if work.chunk is not None or stage is None or work.partition_id not in stage.partitions:
        _fail('FENCED', 'Reliable input projection requires its original whole work')
    return tuple(spec for spec in physical.exchanges if work.partition_id in spec.consumer_partitions
                 and not set(stage.partitions).intersection(spec.producer_partitions))


def project_whole_input_refs(work, *, physical, channel_refs, store, bounds):
    """Project existing input carriers in sealed input order, without IO writes.

    channel_refs maps each channel to one ArtifactRef or a tuple of original
    typed refs. A finite input has exactly one complete seal; a durable input
    may have multiple producer channel images. 13 authenticates these original
    images and their restore ranges before 03 freezes the refs in PartitionWork.
    Streaming inputs without saved carriers never delay dispatch.
    """
    return _project_whole_input_refs(work, physical=physical, channel_refs=channel_refs,
                                    store=store, bounds=bounds)[0]


def _project_whole_input_refs(work, *, physical, channel_refs, store, bounds):
    """Keep the already verified facts for 11's original parked-owner check."""
    from dataclasses import replace
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    inputs = _whole_input_specs(work, physical, bounds)
    if not isinstance(channel_refs, Mapping) or not set(channel_refs) <= {s.channel_id for s in inputs}:
        _fail('FENCED', 'Reliable input projection names another sealed channel')
    admit_workspace(2 * metadata_bytes(channel_refs) + 512, bounds)
    refs = []
    for spec in inputs:
        values = channel_refs.get(spec.channel_id, ())
        if type(values) is ArtifactRef:
            values = (values,)
        if type(values) is not tuple or any(type(ref) is not ArtifactRef for ref in values):
            _fail('INVALID_CONTRACT', 'Whole inputs require original reliable references')
        if spec.mode == 'durable_incremental' and len(values) > len(spec.producer_partitions):
            _fail('FENCED', 'Whole durable input exceeds its original producer image membership')
        if spec.mode == 'finite_sealed' and len(values) != 1:
            _fail('CAPACITY_PENDING', 'Whole work is waiting for one complete finite input seal')
        if len(refs) + len(values) > bounds.max_pending_events:
            _fail('BUDGET_EXCEEDED', 'Whole input carriers exceed the bounded input window')
        refs.extend(values)
    projected = replace(work, input_refs=tuple(refs))
    facts = validate_whole_input_refs(projected, physical=physical, store=store, bounds=bounds)
    expected = tuple(spec.channel_id for spec in inputs for _ in
                     ((channel_refs[spec.channel_id],) if type(channel_refs.get(spec.channel_id)) is ArtifactRef
                      else channel_refs.get(spec.channel_id, ())))
    if tuple(spec.channel_id for spec, _, _, _ in facts) != expected:
        _fail('FENCED', 'Whole input carrier differs from its declared channel')
    return projected.input_refs, facts


def validate_whole_input_refs(work, *, physical, store, bounds):
    """Return ordered (ExchangeSpec, ArtifactRef, complete, members) facts.

    Complete finite members are original ProducerCompletions. Partial members
    are original durable delivery payloads, never EOI or a new credit grant.
    The caller must authenticate work/cut/epoch and apply 13's original restore
    cursors; this proof does not authorize replay of processed rows or a second
    finite_input/redelivery for an already frozen input.
    """
    from dataclasses import asdict
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from .finite_boundary import verify_finite_manifest
    from .streams import exchange_stream_targets
    inputs = _whole_input_specs(work, physical, bounds)
    if (len(work.input_refs) > bounds.max_pending_events
            or any(type(ref) is not ArtifactRef for ref in work.input_refs)):
        _fail('INVALID_CONTRACT', 'Whole inputs require bounded original reliable references')
    result, seen_refs, seen_deliveries, finite = [], set(), set(), set()
    durable_counts = {}
    available, last_index = min(bounds.max_control_bytes, bounds.max_state_bytes), -1
    held = [metadata_bytes(work.input_refs)]
    def frame_call(fn, *args, retained=0, **kwargs):
        return fn(*args, retained=held[0] + retained, **kwargs)
    state_media = (STATE_MEDIA_TYPE, CHANNEL_STATE_MEDIA_V4, CHANNEL_STATE_MEDIA_V5, CHANNEL_STATE_MEDIA_V6, CHANNEL_STATE_MEDIA_V7, CHANNEL_STATE_MEDIA_V8)
    for ref in work.input_refs:
        if ref in seen_refs:
            _fail('FENCED', 'Whole input repeats one original carrier')
        if ref.media_type not in (SEAL_MEDIA_TYPE, *state_media):
            _fail('FENCED', 'Whole input is not an original typed channel carrier')
        value = _read_verified_json(ref, store=store, media_type=ref.media_type,
                                   max_bytes=available, bounds=bounds, frame_call=frame_call)
        available -= ref.size_bytes
        current_bytes = metadata_bytes(value)
        held[0] += current_bytes
        admit_workspace(held[0], bounds)
        if ref.media_type == SEAL_MEDIA_TYPE:
            members = _seal_members(value, bounds=bounds)
            matches = [(i, s) for i, s in enumerate(inputs) if s.mode == 'finite_sealed'
                       and s.scope_id == value['scope_id']]
            if len(matches) != 1:
                _fail('FENCED', 'Finite seal does not identify one original input')
            index, spec = matches[0]
            if (spec.channel_id in finite or value['membership'] != sorted(spec.producer_partitions)
                    or any(m.generation != spec.route_epoch for m in members)):
                _fail('FENCED', 'Finite input differs from all original successful producers')
            held[0] += metadata_bytes(tuple(asdict(m) for m in members))
            for member in members:
                total = member.last_sequence + 1
                verify_finite_manifest(spec=spec, producer_partition=member.partition_id,
                    manifest_ref=member.manifest_ref, total_frames=total,
                    selections={target: [[0, total]] if total else []
                                for target in exchange_stream_targets(spec, member.partition_id)},
                    store=store, bounds=bounds, frame_call=frame_call)
            finite.add(spec.channel_id)
            complete = True
        else:
            state = _channel_evidence_state(value, ref.media_type)
            matches = [(i, s) for i, s in enumerate(inputs) if s.channel_id == state['channel_id']]
            if len(matches) != 1 or matches[0][1].mode != 'durable_incremental':
                _fail('FENCED', 'Partial input differs from its original durable channel')
            index, spec = matches[0]
            durable_counts[spec.channel_id] = durable_counts.get(spec.channel_id, 0) + 1
            if durable_counts[spec.channel_id] > len(spec.producer_partitions):
                _fail('FENCED', 'Whole durable input exceeds its original producer image membership')
            _validate_completion_state(state, spec, bounds)
            if value['plan_revision'] != physical.plan_revision:
                _fail('FENCED', 'Partial input belongs to another sealed revision')
            channel_material_refs(value, media_type=ref.media_type, bounds=bounds)
            payloads = value.get('durable_deliveries', {})
            if payloads and any('block' not in p for p in payloads.values()):
                _fail('UNSUPPORTED_CAPABILITY', 'Whole input requires original typed block coordinates')
            if 'work_id' in value:
                _validate_frontier(value, spec, state, bounds, legacy=ref.media_type == STATE_MEDIA_TYPE)
            elif payloads or state['leases']:
                _fail('FENCED', 'Partial input lacks its original producer frontier')
            held[0] += metadata_bytes(state)
            for producer in spec.producer_partitions:
                selection_bytes = 256 + 128 * len(payloads)
                frame_call(admit_workspace, selection_bytes, bounds)
                selected = {key: payload for key, payload in payloads.items() if payload['producer_partition'] == producer}
                held[0] += selection_bytes
                try:
                    _verify_completion_deliveries(selected, state, spec, store=store, bounds=bounds,
                                                 partition=producer, frame_call=frame_call)
                finally:
                    del selected
                    held[0] -= selection_bytes
            members = tuple(sorted((p for p in payloads.values() if p['target_partition'] == work.partition_id),
                key=lambda p: (spec.producer_partitions.index(p['producer_partition']), p['first_route_sequence'])))
            for payload in members:
                key = payload['delivery_id']
                if key in seen_deliveries:
                    _fail('FENCED', 'Whole input repeats an original delivery range')
                seen_deliveries.add(key)
                if payload['target_partition'] not in exchange_stream_targets(spec, payload['producer_partition']):
                    _fail('FENCED', 'Partial input changes its original target')
            held[0] += metadata_bytes(members) - metadata_bytes(state)
            complete = False
            del state
        if index < last_index:
            _fail('FENCED', 'Whole input carriers reorder the sealed inputs')
        last_index = index
        seen_refs.add(ref)
        held[0] -= current_bytes
        held[0] += 512  # Original result/set slots retained for this carrier.
        admit_workspace(held[0], bounds)
        result.append((spec, ref, complete, members))
        del value
    if finite != {spec.channel_id for spec in inputs if spec.mode == 'finite_sealed'}:
        _fail('CAPACITY_PENDING', 'Whole work is waiting for its complete finite input seals')
    return tuple(result)


def _verify_completion_deliveries(deliveries, state, spec, *, store, bounds, partition, frame_call=None):
    if not deliveries:
        return
    from demiflow.execution.contracts.record_codec import decode_document
    from demiflow.execution.storage.streams import read_document

    credits = {lease["operation_id"]: lease["size_bytes"] for lease in state["leases"]}
    for delivery_id, payload in deliveries.items():
        if 'block' in payload:
            from demiflow.execution.contracts.record_codec import iter_record_frames
            block = _durable_block(payload)
            ref = block.artifact
            if payload['producer_partition'] != partition:
                _fail('CORRUPT_ARTIFACT', 'completion block has a different original producer')
            observed_bytes = observed_rows = encoded = 0
            digest = hashlib.sha256()
            def chunks():
                nonlocal observed_bytes
                from ..contracts.record_codec import read_chunk_bytes, admit_workspace
                options = {} if frame_call is None else {'chunk_bytes': read_chunk_bytes(bounds)}
                source = iter(store.read(ref, max_bytes=ref.size_bytes, **options))
                try:
                    while True:
                        if frame_call is not None:
                            frame_call(admit_workspace, read_chunk_bytes(bounds), bounds)
                        try:
                            piece = next(source)
                        except StopIteration:
                            return
                        observed_bytes += len(piece)
                        digest.update(piece)
                        yield piece
                        del piece
                finally:
                    close = getattr(source, 'close', None)
                    if close is not None:
                        close()
            for record in iter_record_frames(chunks(), bounds, max_bytes=ref.size_bytes, max_rows=block.row_count,
                                             frame_call=frame_call):
                observed_rows += 1
                encoded += record.encoded_bytes

                # Per-row route ordinals are deliberately not invented from a
                # block envelope: target rows may have holes in route sequence.
                # Key-based/forward routes can still verify membership exactly.
                if spec.routing != 'rebalance':
                    targets = _route_targets(record, spec=spec, ordinal=payload['first_route_sequence'], window=spec.credit_bytes, producer_partition=partition)
                    if payload['target_partition'] not in targets:
                        _fail('CORRUPT_ARTIFACT', 'completion block contains a foreign routed record')
            if (observed_bytes != ref.size_bytes or digest.hexdigest() != ref.digest
                    or observed_rows != block.row_count or encoded != block.encoded_bytes
                    or encoded != credits[delivery_id]):
                _fail('CORRUPT_ARTIFACT', 'completion block differs from actual artifact/credit facts')
            continue
        ref = _ref_from_doc(payload["ref"])
        if payload["producer_partition"] != partition or ref.media_type != "application/x-demiflow-record-v3":
            _fail("CORRUPT_ARTIFACT", "completion delivery lacks its original producer and record ref")
        if frame_call is not None:
            from ..contracts.record_codec import admit_workspace
            frame_call(admit_workspace, 2 * ref.size_bytes + 512, bounds)
        raw = read_document(ref, store, bounds)
        options = dict(record_id=payload["record_id"], sequence=payload["sequence"], bounds=bounds)
        record = (decode_document(raw, **options) if frame_call is None else
                  frame_call(decode_document, raw, **options))
        targets = _route_targets(record, spec=spec, ordinal=payload["route_sequence"], window=spec.credit_bytes, producer_partition=partition)
        if payload["target_partition"] not in targets or record.encoded_bytes != credits[delivery_id]:
            _fail("CORRUPT_ARTIFACT", "completion delivery differs from its route or charged size")


def _completion_specs(completion, physical, bounds):
    from dataclasses import fields
    from demiflow.execution.contracts.dataflow import Bounds, PhysicalDataflow, WorkCompletion

    # A resumed host intersects its remaining limits with the sealed plan.
    # Keep that smaller read/validation budget, while forbidding any enlarged
    # ceiling or a different logical/physical completion identity below.
    if (type(completion) is not WorkCompletion or not isinstance(physical, PhysicalDataflow)
            or type(bounds) is not Bounds
            or any(getattr(bounds, field.name) > getattr(physical.bounds, field.name)
                   for field in fields(physical.bounds))):
        _fail("INVALID_CONTRACT", "completion validation requires the original whole work and bounded physical ceilings")
    if completion.schema == 'demiflow.work_completion.v5':
        from ..contracts.work_satisfaction import validate_work_completion_satisfactions
        validate_work_completion_satisfactions(completion, completion.work_satisfactions, bounds=bounds)
    if (completion.plan_id, completion.plan_revision) != (physical.plan_id, physical.plan_revision):
        _fail("FENCED", "channel completion belongs to another physical plan")
    stage = next((item for item in physical.stages if item.stage_id == completion.stage_id), None)
    partition = completion.partition_id
    if stage is None or partition not in stage.partitions:
        _fail("FENCED", "channel completion partition is not owned by its stage")
    stage_partitions = set(stage.partitions)
    # The original assignment opens the stage boundary on each worker.
    # Physically co-resident edges never enter its exchange ledger.
    specs = {spec.channel_id: spec for spec in physical.exchanges
             if bool(stage_partitions.intersection(spec.producer_partitions))
             != bool(stage_partitions.intersection(spec.consumer_partitions))}
    if any(spec.chunk_domain_id is not None for spec in specs.values()):
        # An independent SourceChunkReader owns its source cursor and domain
        # handoffs, not ordinary routed channel ledgers. Authenticate this
        # exact sealed source role before excluding its domain output edges.
        source = next((item for item in physical.sources
                       if stage.occurrences == (item.source_id,)), None)
        policies = [policy for policy in physical.chunk_policies.values()
                    if source is not None and policy.occurrences[0] == source.source_id]
        split = next((item for item in physical.splits if len(completion.sources) == 1
                      and item.split_id == completion.sources[0].split_id), None)
        policy = policies[0] if len(policies) == 1 else None
        if (completion.chunk is not None or source is None or policy is None or split is None
                or split.source_id != source.source_id or split.split_id not in policy.source_split_ids
                or completion.completion_reason not in ('source_exhausted', 'terminal_satisfied')
                or completion.operator_states or completion.buffers or completion.effects or completion.sinks
                or any(spec.chunk_domain_id != policy.domain_id or spec.mode != policy.handoff_mode
                       or partition not in spec.producer_partitions
                       or stage_partitions.intersection(spec.consumer_partitions) for spec in specs.values())):
            _fail('FENCED', 'Domain source completion differs from its independent sealed source work')
        if completion.completion_reason == 'terminal_satisfied':
            from ..contracts.local_boundary import COMPLETED_SOURCE_BOUNDARY_MEDIA_V2, source_completion_satisfaction_ids
            if completion.boundary_ref is None or completion.boundary_ref.media_type != COMPLETED_SOURCE_BOUNDARY_MEDIA_V2:
                _fail('FENCED', 'Stopped domain source requires its explicit current source boundary')
            source_completion_satisfaction_ids(completion)
        specs = {}
    if specs.keys() != completion.channels.keys():
        _fail("CORRUPT_ARTIFACT", "channel completion must cover every owned input and output")
    return specs


def _channel_evidence_state(value, media_type):
    if type(value) is not dict:
        _fail("CORRUPT_ARTIFACT", "channel evidence must be an object")
    current = media_type in (CHANNEL_COMPLETION_MEDIA_V4, CHANNEL_COMPLETION_MEDIA_V5, CHANNEL_STATE_MEDIA_V6, CHANNEL_STATE_MEDIA_V7, CHANNEL_STATE_MEDIA_V8)
    keys = _STATE_KEYS | ({'distribution'} if current else set())
    completions = {LEGACY_CHANNEL_COMPLETION_MEDIA: _LEGACY_COMPLETION_SCHEMA,
        CHANNEL_COMPLETION_MEDIA: _COMPLETION_SCHEMA, CHANNEL_COMPLETION_MEDIA_V3: _COMPLETION_SCHEMA_V3,
        CHANNEL_COMPLETION_MEDIA_V4: _COMPLETION_SCHEMA_V4, CHANNEL_COMPLETION_MEDIA_V5: _COMPLETION_SCHEMA_V5}
    states = {STATE_MEDIA_TYPE: _STATE_SCHEMA, CHANNEL_STATE_MEDIA_V4: _STATE_SCHEMA_V4,
              CHANNEL_STATE_MEDIA_V5: _STATE_SCHEMA_V5, CHANNEL_STATE_MEDIA_V6: _STATE_SCHEMA_V6, CHANNEL_STATE_MEDIA_V7: _STATE_SCHEMA_V7, CHANNEL_STATE_MEDIA_V8: _STATE_SCHEMA_V8}
    if media_type in completions:
        frontier_keys = (_LEGACY_FRONTIER_KEYS if media_type == LEGACY_CHANNEL_COMPLETION_MEDIA
                         else _FRONTIER_KEYS | ({"exact_coverage"} if media_type in
                               (CHANNEL_COMPLETION_MEDIA_V3, CHANNEL_COMPLETION_MEDIA_V4, CHANNEL_COMPLETION_MEDIA_V5) else set()))
        if (set(value) != frontier_keys | {"schema", "work_id", "channel_state"}
                or value["schema"] != completions[media_type] or not _is_digest(value["work_id"])):
            _fail("CORRUPT_ARTIFACT", "artifact is not an unbound channel completion")
        state = value["channel_state"]
        expected = _STATE_SCHEMA_V8 if current and state.get('schema') == _STATE_SCHEMA_V8 else _STATE_SCHEMA_V6 if current else _STATE_SCHEMA
    elif media_type in states:
        state_keys = keys | {"cut_id", "plan_revision"}
        frontier_keys = (_LEGACY_FRONTIER_KEYS if media_type == STATE_MEDIA_TYPE else
                         _FRONTIER_KEYS | ({"exact_coverage"} if media_type in
                               (CHANNEL_STATE_MEDIA_V5, CHANNEL_STATE_MEDIA_V6, CHANNEL_STATE_MEDIA_V7, CHANNEL_STATE_MEDIA_V8) else set()))
        wrapped_keys = state_keys | frontier_keys | {'work_id'}
        permitted = (state_keys, wrapped_keys) if media_type in (STATE_MEDIA_TYPE, CHANNEL_STATE_MEDIA_V6, CHANNEL_STATE_MEDIA_V7, CHANNEL_STATE_MEDIA_V8) else (wrapped_keys,)
        if (set(value) - _STATE_OPTIONAL_KEYS not in permitted
                or not _is_digest(value["cut_id"]) or not _bounded_integer(value["plan_revision"])
                or "work_id" in value and not _is_digest(value["work_id"])):
            _fail("CORRUPT_ARTIFACT", "artifact is not a recognized channel cut state")
        state = {key: value[key] for key in keys | _STATE_OPTIONAL_KEYS if key in value}
        expected = states[media_type]
    else:
        _fail("CORRUPT_ARTIFACT", "artifact media does not carry channel evidence")
    if type(state) is not dict or set(state) - _STATE_OPTIONAL_KEYS != keys or state['schema'] != expected:
        _fail('CORRUPT_ARTIFACT', 'artifact has an invalid channel state version')
    if ('demand_evidence' in state) != (state['schema'] == _STATE_SCHEMA_V8):
        _fail('CORRUPT_ARTIFACT', 'Demand evidence requires original channel-state-v8')
    exact = value.get('exact_coverage')
    if (isinstance(exact, dict) and 'unused_inputs' in exact
            and media_type not in (CHANNEL_COMPLETION_MEDIA_V5, CHANNEL_STATE_MEDIA_V7, CHANNEL_STATE_MEDIA_V8)):
        _fail('CORRUPT_ARTIFACT', 'Historical channel evidence cannot acquire unused finite inputs')
    if current and state['distribution'] is not None:
        from ..contracts.dataflow import Distribution
        dist = state['distribution']
        fields = {'schema', 'kind', 'partitions', 'keys', 'key_encoding_version',
                  'partition_function', 'order', 'boundaries_ref'}
        if type(dist) is not dict or set(dist) != fields:
            _fail('CORRUPT_ARTIFACT', 'saved distribution is not a closed neutral value')
        try:
            Distribution(**{**dist, 'boundaries_ref': None if dist['boundaries_ref'] is None
                            else _ref_from_doc(dist['boundaries_ref'])})
        except (TypeError, ValueError, DataflowError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'saved distribution is invalid') from exc
    return state


def completion_has_exact_coverage(doc):
    """A current nullable field alone never grants an exact coverage proof."""
    return (doc.get('schema') in (_COMPLETION_SCHEMA_V3, _COMPLETION_SCHEMA_V4, _COMPLETION_SCHEMA_V5)
            and doc.get('exact_coverage') is not None)


def channel_producer_completions(state):
    """Read the finite producer facts stored in the original channel evidence."""
    entries = state.get("completions", [])
    if type(entries) is not list or ("completions" in state and len(entries) != 1):
        _fail("CORRUPT_ARTIFACT", "whole channel has an invalid finite completion table")
    result = []
    for item in entries:
        if (type(item) is not dict or set(item) != {"partition_id", "generation", "status", "last_sequence", "manifest_ref"}
                or type(item["partition_id"]) is not str or not _bounded_integer(item["generation"])
                or not _bounded_integer(item["last_sequence"], -1) or item["status"] != "succeeded"
                or state["mode"] != "finite_sealed"):
            _fail("CORRUPT_ARTIFACT", "whole channel lacks a successful finite producer")
        result.append(ProducerCompletion(partition_id=item["partition_id"], generation=item["generation"],
            status=item["status"], last_sequence=item["last_sequence"], manifest_ref=_ref_from_doc(item["manifest_ref"])))
    return tuple(result)


def channel_material_refs(value, *, media_type, bounds=None):
    """Project only declared children; business JSON never introduces roots."""
    if media_type in (SEGMENT_MEDIA_TYPE, SEAL_MEDIA_TYPE):
        if type(bounds) is not Bounds:
            _fail('INVALID_CONTRACT', 'segment and seal projection require original bounds')
        if media_type == SEAL_MEDIA_TYPE:
            return tuple(member.manifest_ref for member in _seal_members(value, bounds=bounds))
        from ..contracts.record_codec import _decode_record_dependencies, metadata_bytes, admit_workspace
        records, _ = _segment_members(value, bounds=bounds)
        refs = []
        retained = metadata_bytes(value)
        for entry in records:
            # The base64 source and decoded bytes coexist; admit before decode.
            admit_workspace(retained + entry['encoded_bytes'] + 64, bounds)
            encoded = _segment_record(entry, bounds=bounds)
            original, materials, legacy, _ = _decode_record_dependencies(encoded.data,
                record_id=encoded.record_id, sequence=encoded.sequence, bounds=bounds,
                retained=retained + metadata_bytes(refs))
            children = [*original, *materials]
            if legacy is not None:
                # This is the explicit historical provenance slot, never an
                # arbitrary business string that happens to resemble JSON.
                if len(legacy) > bounds.max_control_bytes:
                    _fail('BUDGET_EXCEEDED', 'legacy provenance reference exceeds its original bound')
                admit_workspace(retained + metadata_bytes(refs) + 4 * len(legacy) + 64, bounds)
                try:
                    children.append(_ref_from_doc(json.loads(legacy)))
                except (ValueError, TypeError) as exc:
                    raise DataflowError('CORRUPT_ARTIFACT', 'invalid original legacy provenance reference') from exc
            for child in children:
                if child not in refs:
                    if len(refs) >= bounds.max_pending_events:
                        _fail('BUDGET_EXCEEDED', 'segment children exceed the original metadata window')
                    admit_workspace(retained + metadata_bytes(refs) + metadata_bytes(child) + 64, bounds)
                    refs.append(child)
            del encoded
        return tuple(refs)
    state = _channel_evidence_state(value, media_type)
    refs = [_ref_from_doc(state[key]) for key in ("buffer_segment", "seal_ref") if state[key] is not None]
    refs.extend(item.manifest_ref for item in channel_producer_completions(state))
    if 'demand_evidence' in state:
        if type(bounds) is not Bounds:
            _fail('INVALID_CONTRACT', 'Demand root projection requires original bounds')
        from .demand_evidence import read_evidence, evidence_roots
        refs.extend(evidence_roots(read_evidence(state['demand_evidence'], bounds=bounds), bounds=bounds))
    distribution = state.get('distribution')
    if distribution is not None and distribution['boundaries_ref'] is not None:
        refs.append(_ref_from_doc(distribution['boundaries_ref']))
    deliveries = value.get("durable_deliveries", {})
    if type(deliveries) is not dict:
        _fail("CORRUPT_ARTIFACT", "channel evidence has an invalid durable delivery table")
    legacy = media_type in (LEGACY_CHANNEL_COMPLETION_MEDIA, STATE_MEDIA_TYPE)
    for delivery, payload in deliveries.items():
        if (type(payload) is not dict or not _is_digest(delivery)
                or set(payload) != (_LEGACY_DELIVERY_KEYS if legacy else _DELIVERY_KEYS)
                or payload['delivery_id'] != delivery):
            _fail('CORRUPT_ARTIFACT', 'channel evidence does not carry its versioned typed delivery')
        refs.append(_ref_from_doc(payload['ref']) if legacy else _durable_block(payload).artifact)
    return tuple(refs)


def read_completion_frontiers(completion, *, physical, store, bounds, frame_call=None):
    """Read and verify the no-cut evidence of each channel owned by a finished work."""
    from ..contracts.record_codec import admit_workspace, json_copy_workspace
    specs = _completion_specs(completion, physical, bounds)
    docs = {}
    current = [None]
    def call(function, *args, retained=0, **kwargs):
        from ..contracts.record_codec import metadata_bytes
        return frame_call(function, *args, retained=metadata_bytes((docs, current[0])) + retained, **kwargs)
    actual_call = call if frame_call is not None else None
    remaining = min(bounds.max_control_bytes, bounds.max_state_bytes)
    partition = completion.partition_id
    observed_totals = set()
    buffer_bytes = lease_bytes = 0
    for channel_id, spec in specs.items():
        ref = _ref_from_doc(dict(completion.channels[channel_id]["state_ref"]))
        if ref.media_type not in (CHANNEL_COMPLETION_MEDIA, LEGACY_CHANNEL_COMPLETION_MEDIA, CHANNEL_COMPLETION_MEDIA_V3, CHANNEL_COMPLETION_MEDIA_V4, CHANNEL_COMPLETION_MEDIA_V5):
            _fail('CORRUPT_ARTIFACT', 'unsupported channel completion media')
        current[0] = None
        doc = _read_verified_json(ref, store=store, media_type=ref.media_type, max_bytes=remaining,
                                  frame_call=actual_call, bounds=bounds)
        current[0] = doc
        if actual_call is not None:
            from ..contracts.record_codec import admit_workspace, json_copy_workspace
            actual_call(admit_workspace, 2 * json_copy_workspace(doc), bounds)
        state = _channel_evidence_state(doc, ref.media_type)
        if doc["work_id"] != completion.work_id:
            _fail("FENCED", "channel completion belongs to another work")
        _validate_completion_state(state, spec, bounds)
        _validate_frontier(doc, spec, state, bounds, legacy=ref.media_type == LEGACY_CHANNEL_COMPLETION_MEDIA)
        if completion_has_exact_coverage(doc):
            from .completion_coverage import validate_completion_coverage
            exact = validate_completion_coverage(doc["exact_coverage"], spec=spec, partition=partition, bounds=bounds)
            if partition in spec.producer_partitions and spec.mode == 'finite_sealed':
                members = channel_producer_completions(state)
                if len(members) != 1:
                    _fail('CORRUPT_ARTIFACT', 'Finite exact output lacks its original producer manifest')
                member = members[0]
                ranges = [[0, member.last_sequence + 1]] if member.last_sequence >= 0 else []
                for item in exact['outputs']:
                    if (item['coverage']['manifest_ref'] != _ref_document(member.manifest_ref)
                            or item['coverage']['ranges'] != ranges):
                        _fail('CORRUPT_ARTIFACT', 'Finite exact output differs from its actual original manifest')
            elif partition in spec.producer_partitions:
                for item in exact['outputs']:
                    for block in item['coverage']['blocks']:
                        if block['rows'] != [[0, block['row_count']]]:
                            _fail('CORRUPT_ARTIFACT', 'Natural output omits members of its original block')
                from ..contracts.local_boundary import checkpoint_stream_id
                prefixes = {checkpoint_stream_id(item['stream']): item['rows'] for item in exact['prefix']['outputs']}
                counts = [sum(block['row_count'] for block in item['coverage']['blocks'])
                          + prefixes.get(checkpoint_stream_id(item['stream']), 0) for item in exact['outputs']]
                if (any(count != state['routing_ordinal'] for count in counts) if spec.routing == 'broadcast'
                        else sum(counts) != state['routing_ordinal']):
                    _fail('CORRUPT_ARTIFACT', 'Natural output ranges differ from its original issued rows')
        input_owned = partition in spec.consumer_partitions
        output_owned = partition in spec.producer_partitions
        if ((doc["closed_inputs"] or doc["consumed_deliveries"]) and not input_owned
                or (doc["emitted_eoi"] or doc["durable_deliveries"] or doc.get('transport_tails')) and not output_owned):
            _fail("CORRUPT_ARTIFACT", "whole completion frontier has the wrong channel direction")
        if input_owned and not doc["closed_inputs"]:
            from .streams import exchange_stream_producers
            if not set(exchange_stream_producers(spec, partition)) <= set(state["eoi"]):
                _fail("CAPACITY_PENDING", "whole completion is missing authenticated input EOI or closure")
        if output_owned and completion.completion_reason == "source_exhausted" and not doc["emitted_eoi"]:
            _fail("CAPACITY_PENDING", "whole completion is missing its original output EOI")
        stopped = state.get("stopped", [])
        if (stopped and (not output_owned or stopped != [partition] or doc["emitted_eoi"]
                         or completion.completion_reason != "terminal_satisfied")
                or output_owned and not doc["emitted_eoi"] and not stopped):
            _fail("CORRUPT_ARTIFACT", "whole completion lacks its original output tail")
        finite = channel_producer_completions(state)
        if bool(finite) != (spec.mode == "finite_sealed" and output_owned and bool(doc["emitted_eoi"])):
            _fail("CORRUPT_ARTIFACT", "finite output EOI and its original producer evidence must agree")
        for item in finite:
            from demiflow.execution.contracts.dataflow_codec import RECORDS_MEDIA
            from demiflow.execution.storage.segments import block_totals
            if (item.partition_id != partition or item.generation != spec.route_epoch
                    or item.manifest_ref not in completion.buffers):
                _fail("CORRUPT_ARTIFACT", "finite producer completion differs from its original bound output")
            rows, size = block_totals(store, item.manifest_ref, bounds, frame_call=actual_call)
            if rows is None and size == 0 and item.manifest_ref.media_type == RECORDS_MEDIA and store.inspect(item.manifest_ref):
                rows = 0  # An empty original SegmentForest seals as an empty records artifact.
            if rows != item.last_sequence + 1 or size > spec.storage_bytes:
                _fail("CORRUPT_ARTIFACT", "finite producer manifest disagrees with its original range")
        _verify_completion_buffer(state, spec, store=store, bounds=bounds, frame_call=actual_call)
        sealed_members = _verify_completion_seal(state, spec, store=store, bounds=bounds, frame_call=actual_call)
        if spec.mode == 'finite_sealed' and input_owned and completion_has_exact_coverage(doc):
            if sealed_members is None:
                _fail('CORRUPT_ARTIFACT', 'Finite exact input lacks its original scope seal')
            by_producer = {item.partition_id: item for item in sealed_members}
            for item in exact['inputs']:
                member = by_producer[item['stream']['producer_partition']]
                from .finite_unused import validate_finite_completed_input
                validate_finite_completed_input(item, unused_inputs=exact.get('unused_inputs', ()),
                    member=member, completion=completion, bounds=bounds)
        _verify_completion_deliveries(doc["durable_deliveries"], state, spec,
                                      store=store, bounds=bounds, partition=partition, frame_call=actual_call)
        observed_totals.add((state["resident_bytes"], state["lease_bytes"]))
        buffer_bytes += state["buffer_bytes"]
        lease_bytes += sum(entry["size_bytes"] for entry in state["leases"])
        docs[channel_id] = doc
        remaining -= ref.size_bytes
    if docs and observed_totals != {(buffer_bytes, lease_bytes)}:
        _fail("CORRUPT_ARTIFACT", "whole completion does not conserve the shared channel ledger")
    current[0] = None
    if actual_call is not None:
        actual_call(admit_workspace, 2 * json_copy_workspace(docs), bounds)
    exact_docs = [doc['exact_coverage'] for doc in docs.values() if completion_has_exact_coverage(doc)]
    if exact_docs:
        from .completion_coverage import decode_completion_coverage
        from ..contracts.local_boundary import checkpoint_stream_id
        decode_completion_coverage({**{name: [item for value in exact_docs for item in value[name]]
                                    for name in ('inputs', 'outputs')},
                                    **({'unused_inputs': [item for value in exact_docs for item in value.get('unused_inputs', ())]}
                                       if any('unused_inputs' in value for value in exact_docs) else {}), 'prefix': {
                                    **{name: sorted((item for value in exact_docs for item in value['prefix'][name]),
                                                   key=lambda item: checkpoint_stream_id(item['stream']))
                                       for name in ('inputs', 'outputs')}, 'output_positions': []}}, bounds=bounds)
    return docs


def read_cut_output_stops(contribution, *, partition, physical, store, bounds, material_roots):
    """Read verified stopped output tails from this original ordinary cut owner."""
    stopped = []
    available = min(bounds.max_control_bytes, bounds.max_state_bytes)
    for spec in physical.exchanges:
        if partition not in spec.producer_partitions or spec.channel_id not in contribution.channels:
            continue
        ref = _ref_from_doc(dict(contribution.channels[spec.channel_id]))
        if ref not in material_roots:
            _fail("CORRUPT_ARTIFACT", "Original cut does not protect the stopped output evidence")
        if ref.media_type not in (STATE_MEDIA_TYPE, CHANNEL_STATE_MEDIA_V4, CHANNEL_STATE_MEDIA_V5, CHANNEL_STATE_MEDIA_V6, CHANNEL_STATE_MEDIA_V7, CHANNEL_STATE_MEDIA_V8):
            _fail('CORRUPT_ARTIFACT', 'unsupported channel state media')
        value = _read_verified_json(ref, store=store, media_type=ref.media_type, max_bytes=available)
        state = _channel_evidence_state(value, ref.media_type)
        _validate_completion_state(state, spec, bounds)
        if (value["cut_id"], value["plan_revision"]) != (contribution.cut_id, physical.plan_revision):
            _fail("FENCED", "Stopped output channel differs from the original cut")
        if "stopped" in state:
            if state["stopped"] != [partition]:
                _fail("FENCED", "Stopped output differs from the original producer")
            stopped.append(spec.channel_id)
        available -= ref.size_bytes
    return tuple(stopped)


def read_cut_finite_outputs(contribution, *, work, physical, store, bounds):
    """Read successful seals or still-open saved spools from an active cut.

    13 supplies its authenticated saved contribution. Producer EOI lives in
    the original worker frontier; channel ``eoi`` records received input EOI
    and cannot substitute for it. Returned manifests still require the normal
    finite routing, row-count and complete consumer-coverage proof. A saved
    spool without EOI remains open and cannot authorize a consumer or final cut.
    """
    from ..contracts.recovery_contract import identity
    from ..contracts.worker_frontier import worker_frontier_roots
    from ..storage.reading import read_json_artifact
    stage = next((item for item in physical.stages if item.stage_id == work.stage_id), None)
    if stage is None or work.partition_id not in stage.partitions:
        _fail('FENCED', 'Finite capture lost its original stage membership')
    outgoing = tuple(spec for spec in physical.exchanges if spec.mode == 'finite_sealed'
        and work.partition_id in spec.producer_partitions
        and not set(stage.partitions).intersection(spec.consumer_partitions))
    if not outgoing:
        return (), ()
    available = min(bounds.max_control_bytes, bounds.max_state_bytes)
    frontier_ref = contribution.operator_states.get(identity(['worker-frontier', work.partition_id]))
    if frontier_ref is None or frontier_ref.media_type != 'application/json':
        _fail('CAPACITY_PENDING', 'Finite capture lacks its original saved output frontier')
    if frontier_ref.size_bytes > available:
        _fail('BUDGET_EXCEEDED', 'Finite capture frontier exceeds its original metadata window')
    from ..contracts.control_memory import owned_control_memory
    from ..contracts.record_codec import admit_workspace, json_copy_workspace
    def held(value):
        return owned_control_memory(value, maximum=bounds.max_resident_bytes, unique=True)
    retained = held((contribution, work))
    def read(ref, retained):
        if available <= 0 or ref.size_bytes > available:
            _fail('BUDGET_EXCEEDED', 'Finite evidence exceeds its remaining metadata budget')
        value = read_json_artifact(store, ref, max_bytes=available, bounds=bounds,
            resident_bytes=bounds.max_resident_bytes, retained=retained)
        # Preserve the existing canonical identity proof after the public
        # budgeted reader. Encoding workspace coexists with the decoded value.
        admit_workspace(json_copy_workspace(value) + ref.size_bytes, bounds,
                        retained=retained + held(value))
        raw = document(value, available)
        if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
            _fail('CORRUPT_ARTIFACT', 'Finite evidence differs from its canonical content identity')
        return value
    frontier = read(frontier_ref, retained)
    worker_frontier_roots(frontier, bounds=bounds)
    available -= frontier_ref.size_bytes
    result, pending = [], []
    for spec in outgoing:
        encoded = contribution.channels.get(spec.channel_id)
        if encoded is None:
            _fail('CORRUPT_ARTIFACT', 'Finite capture omits its original producer channel')
        ref = _ref_from_doc(dict(encoded))
        if ref.media_type not in (STATE_MEDIA_TYPE, CHANNEL_STATE_MEDIA_V4,
                                  CHANNEL_STATE_MEDIA_V5, CHANNEL_STATE_MEDIA_V6, CHANNEL_STATE_MEDIA_V7, CHANNEL_STATE_MEDIA_V8):
            _fail('CORRUPT_ARTIFACT', 'Finite capture requires original channel state material')
        value = read(ref, retained + held((frontier, result, pending)))
        state = _channel_evidence_state(value, ref.media_type)
        _validate_completion_state(state, spec, bounds)
        if (value['cut_id'], value['plan_revision']) != (contribution.cut_id, physical.plan_revision):
            _fail('FENCED', 'Finite channel belongs to another original captured cut')
        members = channel_producer_completions(state)
        available -= ref.size_bytes
        if spec.edge_id not in frontier['emitted_eoi']:
            # The existing worker saver records this exact descriptor from
            # its frozen RecordBlocks. It is resumable output state, never a
            # successful producer completion or a consumer-visible seal.
            if members or state['seal_ref'] is not None:
                _fail('FENCED', 'Finite successful seal lacks its original sent EOI')
            spool_ref = contribution.operator_states.get(identity(['finite-spool', spec.channel_id]))
            if spool_ref is None or spool_ref.media_type != 'application/json':
                _fail('CAPACITY_PENDING', 'Open finite producer lacks its original saved spool')
            spool = read(spool_ref, retained + held((frontier, result, pending, value, state)))
            if (set(spool) != {'ref', 'count', 'bytes'}
                    or not _bounded_integer(spool['count']) or spool['count'] > bounds.max_output_rows
                    or not _bounded_integer(spool['bytes']) or spool['bytes'] > spec.storage_bytes):
                _fail('CORRUPT_ARTIFACT', 'Open finite spool changes its original bounded descriptor')
            pending.append((spec, work.partition_id, _ref_from_doc(spool['ref']), spool['count'], spool['bytes']))
            available -= spool_ref.size_bytes
            del spool, value, state
            continue
        if not members and state['seal_ref'] is not None:
            seal_ref = _ref_from_doc(state['seal_ref'])
            if seal_ref.size_bytes > available:
                _fail('BUDGET_EXCEEDED', 'Finite seal exceeds its remaining metadata budget')
            def frame_call(fn, *args, retained=0, **kwargs):
                return fn(*args, retained=held((contribution, work, frontier, result, pending, value, state))
                          + retained, **kwargs)
            members = tuple(member for member in read_finite_seal_members(
                seal_ref, spec=spec, store=store, bounds=bounds, frame_call=frame_call)
                if member.partition_id == work.partition_id)
            available -= seal_ref.size_bytes
        if (len(members) != 1 or members[0].partition_id != work.partition_id
                or members[0].generation != spec.route_epoch):
            _fail('FENCED', 'Finite capture lacks its original successful producer manifest')
        result.append((spec, members[0]))
        del value, state
    return tuple(result), tuple(pending)


def bind_completion_channels(completion, *, cut, physical, store, bounds):
    """Verify original work evidence; only whole channels need cut wrappers."""
    from demiflow.execution.contracts.dataflow import WorkCompletion

    if (type(completion) is not WorkCompletion or not isinstance(cut, CutRequest)
            or getattr(cut, "schema", None) not in ("demiflow.dataflow_cut_request.v4", "demiflow.dataflow_cut_request.v5")):
        _fail("INVALID_CONTRACT", "binding channel completion requires an explicit logical-work cut")
    work = cut.work_specs.get(completion.work_id)
    if (work is None or (work.stage_id, work.partition_id, work.chunk)
            != (completion.stage_id, completion.partition_id, completion.chunk)
            or cut.work_assignments.get(completion.work_id)
            != (completion.allocation_id, completion.boot_id, completion.assignment_epoch)
            or completion.participant_id not in cut.participants or completion.plan_revision != cut.plan_revision
            or completion.plan_id != physical.plan_id or completion.plan_revision != physical.plan_revision):
        _fail("FENCED", "channel completion does not belong to a frozen cut owner")
    if work.chunk is not None:
        from ..contracts.chunk_work import validate_chunk_work
        from ..contracts.chunk_boundary import completed_identity
        from ..storage.segments import block_totals, block_chunks
        policy = validate_chunk_work(work, action_id=completion.action_id, plan_revision=physical.plan_revision,
            stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies, bounds=physical.bounds)
        completed_identity(work, completion, bounds=bounds)
        expected = {spec.channel_id: spec for spec in physical.exchanges
                    if work.partition_id in spec.producer_partitions}
        if (set(completion.channels) != set(expected) or completion.buffers
                or any(spec.chunk_domain_id != work.chunk.domain_id or spec.route_epoch != cut.route_epoch
                       for spec in expected.values())):
            _fail('FENCED', 'chunk completion differs from its original domain output channels')
        for output in completion.channels.values():
            root = output['root_ref']
            if (type(root) is not ArtifactRef or root.store_id != store.store_id
                    or output['rows'] > bounds.max_pending_events
                    or output['encoded_bytes'] > bounds.max_spill_bytes
                    or policy.handoff_mode == 'durable_incremental'
                       and output['encoded_bytes'] > policy.max_chunk_spill_bytes):
                _fail('FENCED', 'chunk completion lacks its original bounded reliable output')
            rows, size = block_totals(store, root, bounds)
            rows = 0 if rows is None and size == 0 else rows
            if (rows, size) != (output['rows'], output['encoded_bytes']):
                _fail('CORRUPT_ARTIFACT', 'chunk root differs from its original output totals')
            actual = 0
            for part in block_chunks(store, root, bounds):
                actual += len(part)
                if actual > size:
                    _fail('CORRUPT_ARTIFACT', 'chunk root exceeds its original output bytes')
            if actual != size:
                _fail('CORRUPT_ARTIFACT', 'chunk root omits original output bytes')
        return {}
    docs = read_completion_frontiers(completion, physical=physical, store=store, bounds=bounds)
    if any(doc["channel_state"]["route_epoch"] != cut.route_epoch for doc in docs.values()):
        _fail("FENCED", "channel completion differs from the cut route epoch")
    remaining = min(bounds.max_control_bytes, bounds.max_state_bytes)
    refs = {}
    for channel_id, doc in docs.items():
        state = doc["channel_state"]
        demand = 'demand_evidence' in state
        unused = doc['schema'] == _COMPLETION_SCHEMA_V5
        current = unused or doc['schema'] == _COMPLETION_SCHEMA_V4
        exact = doc['schema'] == _COMPLETION_SCHEMA_V3
        new = current or exact or doc['schema'] == _COMPLETION_SCHEMA
        keys = (_FRONTIER_KEYS if new else _LEGACY_FRONTIER_KEYS) | ({'exact_coverage'} if exact or current else set())
        wrapper = {**state, **{name: doc[name] for name in keys}, 'work_id': completion.work_id,
                   'cut_id': cut.cut_id, 'plan_revision': cut.plan_revision,
                   'schema': _STATE_SCHEMA_V8 if demand else _STATE_SCHEMA_V7 if unused else _STATE_SCHEMA_V6 if current else _STATE_SCHEMA_V5 if exact else _STATE_SCHEMA_V4 if new else _STATE_SCHEMA}
        raw = _completion_document(wrapper, remaining)
        refs[channel_id] = _put_verified(store, raw, media_type=CHANNEL_STATE_MEDIA_V8 if demand else CHANNEL_STATE_MEDIA_V7 if unused else CHANNEL_STATE_MEDIA_V6 if current else CHANNEL_STATE_MEDIA_V5 if exact else CHANNEL_STATE_MEDIA_V4 if new else STATE_MEDIA_TYPE)
        remaining -= len(raw)
    return refs


# -- X009 ---------------------------------------------------------------------

def restore_channels(specs, refs, *, services):
    """Rebuild the channel set from saved cut documents of the same plan/epoch.

    Only the matching plan revision and route epoch are accepted (FENCED
    otherwise). The sequence frontier, routing ordinals, reader cursors and
    credit windows are restored as recorded - the suffix never routes from zero
    and credit is never re-granted. Buffered records are re-resolved through
    X003 (integrity verified) and re-enqueued, re-charging the resident window.
    """
    if not isinstance(specs, tuple):
        _fail("INVALID_CONTRACT", "specs must be a tuple of ExchangeSpec")
    services.check_stop()
    store = services.store
    bounds = services.bounds
    state = ChannelSetState(specs, bounds=bounds)
    if any(spec.routing == 'adaptive' for spec in specs):
        _fail('UNSUPPORTED_CAPABILITY', 'Adaptive streams cannot be restored from a channel cut')
    expected = {spec.channel_id for spec in specs}
    if set(refs) != expected:
        _fail("INVALID_CONTRACT", "saved refs must cover exactly the declared channels")
    docs = {}
    remaining = min(bounds.max_control_bytes, bounds.max_state_bytes)
    for spec in specs:
        ref = refs[spec.channel_id]
        doc = _read_verified_json(ref, store=store, media_type=ref.media_type, max_bytes=remaining)
        remaining -= ref.size_bytes
        expected_schema = (_STATE_SCHEMA_V8 if refs[spec.channel_id].media_type == CHANNEL_STATE_MEDIA_V8 else
                           _STATE_SCHEMA_V7 if refs[spec.channel_id].media_type == CHANNEL_STATE_MEDIA_V7 else
                           _STATE_SCHEMA_V6 if refs[spec.channel_id].media_type == CHANNEL_STATE_MEDIA_V6 else
                           _STATE_SCHEMA_V5 if refs[spec.channel_id].media_type == CHANNEL_STATE_MEDIA_V5 else
                           _STATE_SCHEMA_V4 if refs[spec.channel_id].media_type == CHANNEL_STATE_MEDIA_V4 else _STATE_SCHEMA)
        if doc.get('schema') != expected_schema:
            _fail('CORRUPT_ARTIFACT', 'channel state document schema is unsupported')
        state_doc = _channel_evidence_state(doc, refs[spec.channel_id].media_type)
        if (doc["channel_id"] != spec.channel_id or doc["edge_id"] != spec.edge_id
                or doc["mode"] != spec.mode or doc["routing"] != spec.routing):
            _fail("INVALID_CONTRACT", "saved channel state belongs to a different spec")
        if doc["route_epoch"] != spec.route_epoch:
            _fail("FENCED", "saved channel state belongs to another route_epoch")
        if doc["plan_revision"] != services.assignment.plan_revision:
            _fail("FENCED", "saved channel state belongs to another plan revision")
        _validate_completion_state(state_doc, spec, bounds)
        docs[spec.channel_id] = doc
    totals = {(doc["resident_bytes"], doc["lease_bytes"]) for doc in docs.values()}
    actual = (sum(doc["buffer_bytes"] for doc in docs.values()),
              sum(lease["size_bytes"] for doc in docs.values() for lease in doc["leases"]))
    if docs and totals != {actual}:
        _fail("CORRUPT_ARTIFACT", "saved channels do not conserve the shared physical and logical ledgers")
    counters = RoutingCounters(values={ch: doc["routing_ordinal"] for ch, doc in docs.items()},
                               route_epoch=state.route_epoch)
    state.bind_routing(counters)
    for spec in specs:
        channel_id = spec.channel_id
        doc = docs[channel_id]
        state.restore_channel(channel_id, _channel_evidence_state(doc, refs[channel_id].media_type))
        if doc["seal_ref"] is not None:
            _verify_completion_seal(doc, spec, store=store, bounds=bounds)
            state.set_seal(channel_id, _ref_from_doc(doc["seal_ref"]))
        manifest = _verify_completion_buffer(doc, spec, store=store, bounds=bounds)
        if manifest is not None:
            for entry in manifest["records"]:
                encoded = _segment_record(entry, bounds=bounds)
                state.enqueue(channel_id, entry["sequence"], encoded)
    return state


# X010's synthetic channel-owner release has been retired. Actual snapshot
# holds leave through SnapshotHandle/GapCapture, and original checkpoint
# material retires through 14/15 generation GC. A cut ordinal is not a row
# frontier and publish_segment never acquired a channel_id owner.


# -- X011 ---------------------------------------------------------------------

def close_channels(channels, *, reason, deadline_ms):
    """Terminate the channel set: fence late data, drain bounded, close carriers.

    Every channel and reader is tombstoned so late sends fail explicitly. The
    drain runs within the deadline; on timeout the remaining buffered data keeps
    its recorded (unknown) ownership instead of being fake-released. Carrier
    shutdown is idempotent and one failure never skips the others (X017).
    """
    state = _require_state(channels)
    if type(reason) is not str:
        _fail("INVALID_CONTRACT", "reason must be a string")
    if type(deadline_ms) is not int or deadline_ms <= 0:
        _fail("INVALID_CONTRACT", "deadline_ms must be a positive int")
    if state.closed:
        # Fencing new traffic does not prove that every carrier has exited.
        # State retains failed carriers so the original cleanup can retry.
        state.close()
        return
    deadline = time.monotonic() + deadline_ms / 1000.0
    for channel_id in state.channel_ids():
        state.cancel_channel(channel_id, reason)
    for channel_id in state.channel_ids():
        if time.monotonic() > deadline:
            break
        state.drain_buffer(channel_id)
    state.close()



def finite_scope_members(ref, spec, *, target, store, bounds, frame_call=None):
    from demiflow.execution.contracts.record_codec import decode_metadata
    from demiflow.execution.storage.streams import read_document

    if spec.mode != 'finite_sealed' or target not in spec.consumer_partitions:
        raise DataflowError('FENCED', 'finite input differs from assigned consumer')
    if frame_call is None:
        raw = b''.join(store.read(ref, max_bytes=bounds.max_control_bytes))
        try:
            seal = json.loads(raw)
        except (ValueError, UnicodeError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid finite input JSON') from exc
    else:
        raw = frame_call(read_document, ref, store, bounds,
                         _maximum=bounds.max_control_bytes)
        try:
            seal = frame_call(decode_metadata, raw, bounds)
        except (ValueError, UnicodeError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid finite input JSON') from exc
    del raw
    if (type(seal) is not dict or set(seal) != {
            'schema', 'scope_id', 'generation', 'membership', 'producers', 'status'}
            or seal['schema'] != 'demiflow.seal.v3' or seal['scope_id'] != spec.scope_id
            or type(seal['generation']) is not int or seal['generation'] != spec.route_epoch
            or seal['status'] != 'success' or type(seal['membership']) is not list
            or seal['membership'] != sorted(spec.producer_partitions)
            or type(seal['producers']) is not list
            or len(seal['producers']) != len(spec.producer_partitions)):
        raise DataflowError('FENCED', 'finite scope seal differs from physical membership')
    members = []
    for expected, member in zip(seal['membership'], seal['producers']):
        if (type(member) is not dict or set(member) != {'partition_id','generation','status',
                'last_sequence','manifest_ref'} or member['partition_id'] != expected
                or type(member['generation']) is not int or member['generation'] != spec.route_epoch
                or member['status'] != 'succeeded' or type(member['last_sequence']) is not int
                or member['last_sequence'] < -1):
            raise DataflowError('CORRUPT_ARTIFACT', 'finite producer membership or completion differs from seal')
        members.append(member)
    return members


def completed_boundary_material_refs(value, *, bounds):
    """Project original natural-boundary typed children for the storage owner.

    The canonical neutral grammar validates field roles; this never grants
    recovery authority or discovers references inside business JSON.
    """
    from ..contracts.local_boundary import completed_boundary_roots
    return completed_boundary_roots(value, bounds=bounds)


def read_cut_demand_evidence(contribution, *, physical, store, bounds, material_roots):
    """Project only channel-v8 evidence retained by the authenticated original cut.

    13 supplies current-ACK roots. Older closed_inputs/stopped sets yield no
    authorization, and a missing root or changed plan fails before projection.
    """
    from .demand_evidence import read_evidence, validate_sealed_evidence, merge_evidence
    result = []
    remaining = min(bounds.max_control_bytes, bounds.max_state_bytes)
    specs = {s.channel_id:s for s in physical.exchanges}
    if contribution.completion_ref is not None:
        # A retired work contributes its original completion root instead of
        # newly invented live channel state. The current ACK protects that
        # root and its typed closure, not necessarily each nested child here.
        ref = contribution.completion_ref
        if ref not in material_roots:
            _fail('FENCED', 'Current ACK does not protect demand completion')
        from ..contracts.dataflow import WORK_COMPLETION_MEDIA
        if ref.media_type != WORK_COMPLETION_MEDIA:
            _fail('FENCED', 'Demand completion changed its original typed media')
        raw = _read_verified_json(ref, store=store, media_type=ref.media_type, max_bytes=remaining)
        from ..contracts.dataflow_codec import decode_wire_document
        completion = decode_wire_document(raw, type_name='WorkCompletion', bounds=bounds)
        if (completion.work_id, completion.participant_id, completion.allocation_id,
                completion.boot_id, completion.assignment_epoch) != (contribution.work_id,
                contribution.participant_id, contribution.allocation_id, contribution.boot_id,
                contribution.assignment_epoch):
            _fail('FENCED', 'Demand completion changed its original retired owner')
        docs = ({} if completion.chunk is not None else
                read_completion_frontiers(completion, physical=physical, store=store, bounds=bounds))
        for doc in docs.values():
            state = doc['channel_state']
            if 'demand_evidence' in state:
                proof = read_evidence(state['demand_evidence'], bounds=bounds)
                result.append(validate_sealed_evidence(proof, physical=physical, bounds=bounds))
        # Chunk completions have no whole-channel state:16's new v5 proof
        # is the same flat evidence and its typed roots belong to this ACK.
        if completion.schema == 'demiflow.work_completion.v5':
            from ..contracts.work_satisfaction import validate_work_completion_satisfactions
            for fact in validate_work_completion_satisfactions(completion, completion.work_satisfactions, bounds=bounds):
                if fact['kind'] == 'downstream_satisfied':
                    proof = dict(origins=fact['origins'], demand_edges=fact['demand_edges'])
                    result.append(validate_sealed_evidence(proof, physical=physical, bounds=bounds))
    for key, value in contribution.channels.items():
        if key not in specs: _fail('FENCED', 'Demand channel is outside original plan')
        ref = _ref_from_doc(dict(value))
        if ref.media_type != CHANNEL_STATE_MEDIA_V8: continue
        if ref not in material_roots: _fail('FENCED', 'Current ACK does not protect demand evidence')
        doc = _read_verified_json(ref, store=store, media_type=ref.media_type, max_bytes=remaining)
        remaining -= ref.size_bytes
        state = _channel_evidence_state(doc, ref.media_type)
        _validate_completion_state(state, specs[key], bounds)
        if (doc['cut_id'] != contribution.cut_id or doc['plan_revision'] != physical.plan_revision):
            _fail('FENCED', 'Demand evidence changed its original cut or plan')
        if 'demand_evidence' in state:
            proof = read_evidence(state['demand_evidence'], bounds=bounds)
            result.append(validate_sealed_evidence(proof, physical=physical, bounds=bounds))
    return merge_evidence(result, bounds=bounds)
