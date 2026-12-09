"""Finite checkpoint ranges over the original sealed manifest frame stream.

Frame positions include records for other targets. This proof validates those
frames and derives actual target row counts; positions never become delivery or
routing identities. No body is copied into a second recovery carrier.
"""
from collections.abc import Mapping
from dataclasses import dataclass, asdict
import hashlib
from types import MappingProxyType

from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts import local_boundary as contract
from ..contracts.record_codec import decode_frame, decode_document, line_limit, read_chunk_bytes, admit_workspace, retained_record_bytes
from ..storage.segments import (block_totals, range_segments, tree_refs, FINITE_RECORDS_MEDIA,
                                RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, SEGMENTS_MEDIA)
from ..storage.streams import frame_stream
from .streams import exchange_stream_targets


def _fail(message, code='CORRUPT_ARTIFACT'):
    raise DataflowError(code, 'Finite boundary proof: ' + message)


FINITE_SPOOL_DOCUMENT_BYTES = 8192


def decode_finite_spool(raw, *, bounds, resident_bytes=None, retained=0):
    """Decode the original three-field spool within its closed reference grammar.

    The canonical descriptor contains one ArtifactRef (1024 key characters,
    128 identifier characters), fixed media and three int63 values. Even six
    bytes per escaped key character fit this bound before reading/parsing.
    """
    from ..contracts.record_codec import decode_metadata
    if type(raw) is not bytes or len(raw) > FINITE_SPOOL_DOCUMENT_BYTES:
        _fail('finite descriptor exceeds its original format bound', 'BUDGET_EXCEEDED')
    value = decode_metadata(raw, bounds, resident_bytes=resident_bytes, retained=retained)
    if (type(value) is not dict or set(value) != {'ref', 'count', 'bytes'}
            or any(type(value[name]) is not int or not 0 <= value[name] < 2**63
                   for name in ('count', 'bytes'))):
        _fail('finite spool lost its original descriptor')
    try:
        reference = ArtifactRef(**value['ref'])
    except (TypeError, ValueError) as error:
        raise DataflowError('CORRUPT_ARTIFACT', 'Finite spool has an invalid original reference') from error
    if reference.media_type not in (SEGMENTS_MEDIA, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, FINITE_RECORDS_MEDIA):
        _fail('finite spool changed its original frame format')
    return value


class _VerifiedReads:
    def __init__(self, store, *, finish_leaf=False):
        self.store, self.finish_leaf = store, finish_leaf

    def read(self, ref, *, max_bytes, chunk_bytes=None):
        if ref.size_bytes > max_bytes:
            _fail('artifact exceeds the original read bound', 'BUDGET_EXCEEDED')
        options = {} if chunk_bytes is None else {'chunk_bytes': chunk_bytes}
        source = iter(self.store.read(ref, max_bytes=max_bytes, **options))
        count, digest = 0, hashlib.sha256()
        try:
            for chunk in source:
                if type(chunk) is not bytes or count + len(chunk) > ref.size_bytes:
                    _fail('artifact bytes exceed their original identity')
                count += len(chunk); digest.update(chunk)
                yield chunk
            if count != ref.size_bytes or digest.hexdigest() != ref.digest:
                _fail('artifact differs from its original content identity')
        finally:
            # An authorized stop may end inside a physical leaf. Authenticate
            # that already-open leaf without decoding its unused business rows;
            # never open the following leaf merely to prove an unused suffix.
            try:
                if self.finish_leaf:
                    for chunk in source:
                        if type(chunk) is not bytes or count + len(chunk) > ref.size_bytes:
                            _fail('artifact bytes exceed their original identity')
                        count += len(chunk); digest.update(chunk)
                    if count != ref.size_bytes or digest.hexdigest() != ref.digest:
                        _fail('artifact differs from its original content identity')
            finally:
                close = getattr(source, 'close', None)
                if close is not None: close()


@dataclass(frozen=True)
class FiniteManifestProof:
    """Process-local counts from a complete bounded manifest scan."""
    manifest_ref: ArtifactRef
    total_frames: int
    target_rows: Mapping
    selected_rows: Mapping
    verified_frames: int | None = None


def _finite_records(*, spec, producer_partition, manifest_ref, total_frames, store, bounds,
                    frame_call=None, on_retained=None, stop_at=None, start_at=0, prefix_bytes=0):
    """Scan original finite frames, yielding (Record, global index, target)."""
    if (spec.mode != 'finite_sealed' or type(total_frames) is not int or total_frames < 0
            or total_frames > bounds.max_output_rows or type(manifest_ref) is not ArtifactRef):
        _fail('missing original finite producer/count', 'INVALID_CONTRACT')
    targets = exchange_stream_targets(spec, producer_partition)
    if (type(start_at) is not int or not 0 <= start_at <= total_frames
            or type(prefix_bytes) is not int or prefix_bytes < 0
            or spec.routing == 'broadcast' and start_at % len(targets)):
        _fail('finite continuation lacks its original complete routed prefix')
    if manifest_ref.media_type not in (FINITE_RECORDS_MEDIA, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, SEGMENTS_MEDIA):
        _fail('manifest uses an unrecognized finite representation')
    verified = _VerifiedReads(store, finish_leaf=stop_at is not None)
    index_bytes = [0]
    line_bytes = [0]
    broadcast = None
    stream = None
    def call(function, *args, retained=0, **kwargs):
        held = index_bytes[0] + line_bytes[0] + (len(broadcast[2]) + 512 if broadcast is not None else 0)
        if frame_call is not None:
            return frame_call(function, *args, retained=held + retained, **kwargs)
        return function(*args, retained=held + retained, **kwargs)
    def index_call(function, *args, retained=0, **kwargs):
        return call(function, *args, retained=retained + (stream.buffered_bytes if stream is not None else 0), **kwargs)
    declared, size = block_totals(verified, manifest_ref, bounds, frame_call=index_call)
    if (size > spec.storage_bytes or size > bounds.max_spill_bytes
            or declared is not None and declared != total_frames):
        _fail('manifest totals differ from original storage/member facts')
    def lines():
        nonlocal stream
        end = total_frames if stop_at is None else stop_at
        if start_at == end and (total_frames or stop_at is not None):
            return
        if manifest_ref.media_type != SEGMENTS_MEDIA:
            leaves = iter(((manifest_ref, 0, total_frames),))
        else:
            options = dict(frame_call=index_call, on_retained=lambda size: index_bytes.__setitem__(0, size))
            leaves = (tree_refs(verified, manifest_ref, bounds, leaves_only=True, with_offsets=True, **options)
                if start_at == 0 and stop_at is None else
                range_segments(verified, manifest_ref, bounds, start=start_at, end=end, **options))
        next_offset = None
        try:
            for ref, offset, rows in leaves:
                if (next_offset is None and offset > start_at
                        or next_offset is not None and offset != next_offset):
                    _fail('finite leaves lost their original contiguous frame range')
                if ref.media_type not in (FINITE_RECORDS_MEDIA, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA):
                    _fail('finite leaf changed its original frame format')
                stream = frame_stream(verified.read(ref, max_bytes=max(1, ref.size_bytes),
                    chunk_bytes=read_chunk_bytes(bounds)), bounds,
                    check_workspace=lambda size: call(admit_workspace, size, bounds))
                count = 0
                while True:
                    line = stream.readline(line_limit(bounds))
                    if not line:
                        break
                    if count >= rows:
                        _fail('finite leaf exceeds its original indexed frame count')
                    index, count = offset + count, count + 1
                    if index >= start_at:
                        line_bytes[0] = len(line)
                        yield line, index
                        line_bytes[0] = 0
                        if stop_at is not None and index + 1 >= stop_at:
                            return
                    del line
                if count != rows:
                    _fail('finite leaf differs from its original indexed frame count')
                next_offset = offset + rows
                stream.close()
                stream = None
        finally:
            if stream is not None:
                stream.close()
            close = getattr(leaves, 'close', None)
            if close is not None:
                close()
    original_lines = lines()
    frames, byte_count = start_at, prefix_bytes
    from .dataflow_channels import _route_targets
    try:
        for line, index in original_lines:
            if index != frames:
                _fail('finite continuation lost its original frame position')
            if spec.routing == 'broadcast' and frames % len(targets) == 0:
                broadcast = None
            byte_count += len(line)
            raw, metadata = call(decode_frame, line, bounds, finite=True, retained=stream.buffered_bytes)
            del line
            record = call(decode_document, raw, record_id=metadata['record_id'], sequence=metadata['sequence'],
                          bounds=bounds, retained=stream.buffered_bytes)
            if spec.routing == 'forward':
                expected = targets[0]
            elif spec.routing == 'rebalance':
                expected = spec.consumer_partitions[frames % len(spec.consumer_partitions)]
            elif spec.routing == 'broadcast':
                index = frames % len(spec.consumer_partitions)
                current = metadata['record_id'], metadata['sequence'], raw
                if index == 0: broadcast = current
                elif current != broadcast: _fail('broadcast copies differ from their original record')
                expected = spec.consumer_partitions[index]
                del current
            else:
                expected, = _route_targets(record, spec=spec, ordinal=frames, window=spec.storage_bytes)
            if metadata['target'] != expected or expected not in targets:
                _fail('actual frame target differs from original routing')
            if frames >= total_frames or byte_count > size:
                _fail('manifest exceeds its original frame/byte count')
            if record.payload_ref is not None:
                # Original external payloads remain under their owner; verify
                # their immutable bytes without materializing another Record.
                chunk_size = read_chunk_bytes(bounds)
                payload = iter(verified.read(record.payload_ref, max_bytes=bounds.max_row_bytes, chunk_bytes=chunk_size))
                try:
                    while True:
                        call(admit_workspace, chunk_size, bounds,
                             retained=stream.buffered_bytes + len(raw) + retained_record_bytes(record, bounds))
                        try: chunk = next(payload)
                        except StopIteration: break
                        del chunk
                finally:
                    payload.close()
            del raw, metadata
            if on_retained is not None:
                on_retained(index_bytes[0] + line_bytes[0] + stream.buffered_bytes
                            + (len(broadcast[2]) + 512 if broadcast is not None else 0))
            yield record, frames, expected
            frames += 1
            del record
        if (frames != (total_frames if stop_at is None else stop_at)
                or stop_at is None and (byte_count != size or spec.routing == 'broadcast' and frames % len(targets))):
            _fail('manifest did not complete its exact original range')
    finally:
        original_lines.close()
        if on_retained is not None:
            on_retained(0)


def verify_finite_manifest(*, spec, producer_partition, manifest_ref, total_frames,
                           selections, store, bounds, frame_call=None):
    """Read actual finite frames, authenticating content, routing and ranges.

    ``selections`` maps each reachable target to its finite global-frame ranges.
    Returned target counts use decoded targets, never range length arithmetic.
    No business operator is invoked and no new material is published.
    """
    if (spec.mode != 'finite_sealed' or type(total_frames) is not int or not 0 <= total_frames <= bounds.max_output_rows
            or type(manifest_ref) is not ArtifactRef):
        _fail('missing original finite producer/count', 'INVALID_CONTRACT')
    targets = exchange_stream_targets(spec, producer_partition)
    if not isinstance(selections, Mapping) or set(selections) != set(targets):
        _fail('selection differs from reachable sealed targets', 'FENCED')
    ranges = {}
    for target, values in selections.items():
        normalized = contract.decode_checkpoint_coverage(dict(kind='finite',
            manifest_ref=asdict(manifest_ref), ranges=values), bounds=bounds)
        ranges[target] = normalized['ranges']
        if any(end > total_frames for _, end in ranges[target]):
            _fail('selection exceeds its original manifest frame count')
    return _scan_finite_ranges(spec=spec, producer_partition=producer_partition, manifest_ref=manifest_ref,
        total_frames=total_frames, ranges=ranges, store=store, bounds=bounds, frame_call=frame_call)


def confirmed_finite_prefix_rows(*, spec, producer_partition, target_partition, manifest_ref,
                                total_frames, position, store, bounds, frame_call=None):
    """Count one target's prefix of an already authenticated final spool.

    The caller owns the confirmed immutable producer head. Deterministic
    routing needs only its sealed frame position; value-dependent routing
    reads the original prefix through the existing bounded verifier. This
    query creates neither an input completion nor authority to discard a tail.
    """
    project_finite_input_boundary(spec=spec, producer_partition=producer_partition,
        target_partition=target_partition, manifest_ref=manifest_ref,
        total_frames=total_frames, position=position, bounds=bounds)
    targets = exchange_stream_targets(spec, producer_partition)
    if not position or len(targets) == 1:
        return position
    if spec.routing in ('rebalance', 'broadcast'):
        return (position + len(targets) - 1 - targets.index(target_partition)) // len(targets)
    proof = _scan_finite_ranges(spec=spec, producer_partition=producer_partition,
        manifest_ref=manifest_ref, total_frames=total_frames,
        ranges={target: ((0, position),) if target == target_partition else () for target in targets},
        store=store, bounds=bounds, frame_call=frame_call, stop_at=position)
    return proof.selected_rows[target_partition]


def verify_finite_spool_prefix(previous, current, *, store, bounds, frame_call=None):
    """Prove that append-only finite saving preserves original frame bytes.

    Reuse the original subtree comparison. Only an extended boundary leaf is
    read twice; immutable complete subtrees remain authenticated by identity.
    The literal frame comparison also preserves original targets and IDs.
    """
    from ..storage.segment_prefix import verify_segment_prefix
    def boundary(old, old_rows, new, new_rows):
        retained, row = [0, 0], [0]
        def admit(index, size):
            retained[index] = size
            amount = sum(retained) + row[0]
            if frame_call is None:
                admit_workspace(amount, bounds)
            else:
                frame_call(admit_workspace, amount, bounds)
        verified = _VerifiedReads(store, finish_leaf=True)
        streams = [frame_stream(verified.read(ref, max_bytes=max(1, ref.size_bytes),
            chunk_bytes=read_chunk_bytes(bounds)), bounds,
            check_workspace=lambda size, index=index: admit(index, size)) for index, ref in enumerate((old, new))]
        try:
            for _ in range(old_rows):
                left = streams[0].readline(line_limit(bounds))
                row[0] = len(left)
                right = streams[1].readline(line_limit(bounds))
                if not left or left != right:
                    _fail('finite continuation changed already confirmed original frames')
                del left, right
                row[0] = 0
            if streams[0].readline(line_limit(bounds)):
                _fail('finite prefix has more frames than its original descriptor')
        finally:
            for stream in streams:
                stream.close()
    verify_segment_prefix(store, ArtifactRef(**previous['ref']), ArtifactRef(**current['ref']), bounds,
        previous_rows=previous['count'], previous_bytes=previous['bytes'],
        current_rows=current['count'], current_bytes=current['bytes'], compare_boundary=boundary)


def verify_finite_append(previous, current, *, previous_counts, spec, producer_partition,
                         store, bounds, frame_call=None):
    """Verify new original frames after an authenticated immutable prefix.

    The caller supplies the preceding confirmed head's exact target counts.
    Old subtrees are compared by identity; only new leaves and an extended
    boundary leaf are read. This operation creates no receipt or authority.
    """
    targets = exchange_stream_targets(spec, producer_partition)
    if (set(previous_counts) != set(targets)
            or any(type(count) is not int or count < 0 for count in previous_counts.values())
            or sum(previous_counts.values()) != previous['count']):
        _fail('finite continuation lost its confirmed per-target counts')
    verify_finite_spool_prefix(previous, current, store=store, bounds=bounds, frame_call=frame_call)
    counts = dict(previous_counts)
    records = _finite_records(spec=spec, producer_partition=producer_partition,
        manifest_ref=ArtifactRef(**current['ref']), total_frames=current['count'],
        store=store, bounds=bounds, frame_call=frame_call,
        start_at=previous['count'], prefix_bytes=previous['bytes'])
    try:
        for record, _, target in records:
            counts[target] += 1
            del record
    finally:
        records.close()
    return counts


def _scan_finite_ranges(*, spec, producer_partition, manifest_ref, total_frames, ranges, store, bounds,
                        frame_call=None, stop_at=None):
    targets = exchange_stream_targets(spec, producer_partition)
    counts = dict.fromkeys(targets, 0)
    selected = dict.fromkeys(targets, 0)
    records = _finite_records(spec=spec,producer_partition=producer_partition,manifest_ref=manifest_ref,
        total_frames=total_frames,store=store,bounds=bounds,frame_call=frame_call,stop_at=stop_at)
    try:
        for record, index, target in records:
            counts[target] += 1
            if any(start <= index < end for start,end in ranges[target]): selected[target] += 1
            del record
    finally:
        records.close()
    return FiniteManifestProof(manifest_ref,total_frames,MappingProxyType(counts),MappingProxyType(selected),
        total_frames if stop_at is None else stop_at)


def _verify_complete_members(members, *, spec, store, bounds, frame_call=None):
    """Validate original success facts and authenticate their complete bodies."""
    for member in members.values():
        if (member.partition_id not in spec.producer_partitions
                or member.generation != spec.route_epoch or member.status != 'succeeded'):
            _fail('finite producer completion differs from its sealed member/generation', 'FENCED')
        total = member.last_sequence + 1
        verify_finite_manifest(spec=spec, producer_partition=member.partition_id,
            manifest_ref=member.manifest_ref, total_frames=total,
            selections={target: ([[0, total]] if total else [])
                for target in exchange_stream_targets(spec, member.partition_id)},
            store=store, bounds=bounds, frame_call=frame_call)


def project_finite_input_boundary(*, spec, producer_partition, target_partition,
        manifest_ref, total_frames, position, bounds):
    """Format the original finite owner's authenticated global-frame cursor.

    The caller owns the original adopted seal and complete scan. This pure
    projection creates no completion, ACK, new material or target-row count.
    13 independently authenticates the same manifest before confirming a cut.
    """
    if (spec.mode != 'finite_sealed' or producer_partition not in spec.producer_partitions
            or target_partition not in exchange_stream_targets(spec, producer_partition)
            or type(manifest_ref) is not ArtifactRef
            or type(total_frames) is not int or not 0 <= total_frames <= bounds.max_output_rows
            or type(position) is not int or not 0 <= position <= total_frames):
        _fail('input projection differs from its original sealed cursor '
              f'(mode={spec.mode}, producer_member={producer_partition in spec.producer_partitions}, '
              f'target_member={target_partition in exchange_stream_targets(spec, producer_partition)}, '
              f'manifest_type={type(manifest_ref).__name__}, total={total_frames}, position={position})', 'FENCED')
    stream = dict(kind='edge', edge_id=spec.edge_id, producer_partition=producer_partition,
                  target_partition=target_partition, route_epoch=spec.route_epoch)
    ref = asdict(manifest_ref)
    processed = dict(kind='finite', manifest_ref=ref, ranges=[[0, position]] if position else [])
    remaining = None if position == total_frames else dict(stream=stream,
        coverage=dict(kind='finite', manifest_ref=ref, ranges=[[position, total_frames]]),
        recovery=dict(kind='material', materials=[dict(kind='finite', data_ref=ref,
            frame_start=position, frame_end=total_frames)]))
    contract.decode_checkpoint_coverage(processed, bounds=bounds)
    return stream, processed, remaining


def project_finite_completion_coverage(*, spec, partition, channel_state,
        consumed_positions=None, store, bounds, frame_call=None, work_satisfactions=()):
    """Project actual full finite processing before WorkCompletion exists.

    The channel owner supplies its original successful producer completion or
    received scope seal. For a consumer, 09 additionally supplies its original
    consumed global-frame cursors after business/borrow exit. Adoption, routing
    counters, input_satisfied and a closed edge alone prove no processing.
    A partial cursor returns CAPACITY_PENDING; it is never advanced here.

    This function reads/authenticates the original manifests but publishes no
    material, completion, receipt or EOI. The returned value uses the existing
    completion_coverage format and still needs the caller's work/epoch proof.
    """
    from .dataflow_state import ChannelSetState
    from .dataflow_channels import read_finite_seal_members
    from .completion_coverage import validate_completion_coverage
    from .streams import exchange_stream_producers
    if (spec.mode != 'finite_sealed' or type(channel_state) is not ChannelSetState
            or channel_state.spec(spec.channel_id) != spec
            or partition not in (*spec.producer_partitions, *spec.consumer_partitions)):
        _fail('completion projection differs from its original finite owner', 'FENCED')
    members, directions = {}, {}
    if partition in spec.producer_partitions:
        own = channel_state.completions(spec.channel_id).get(partition)
        if own is None:
            _fail('finite output lacks its original successful producer', 'CAPACITY_PENDING')
        members[partition] = own
        directions['outputs'] = [(partition, target) for target in exchange_stream_targets(spec, partition)]
    if partition in spec.consumer_partitions:
        seal = channel_state.seal_ref(spec.channel_id)
        if seal is None:
            _fail('finite input lacks its original complete seal', 'CAPACITY_PENDING')
        sealed = read_finite_seal_members(seal, spec=spec, store=store, bounds=bounds, frame_call=frame_call)
        by_producer = {member.partition_id: member for member in sealed}
        reachable = exchange_stream_producers(spec, partition)
        if consumed_positions is None:
            _fail('finite input has no original consumed frame cursors', 'CAPACITY_PENDING')
        if not isinstance(consumed_positions, Mapping) or set(consumed_positions) != set(reachable):
            _fail('finite consumed cursors differ from sealed reachable producers', 'FENCED')
        for producer in reachable:
            total = by_producer[producer].last_sequence + 1
            position = consumed_positions[producer]
            if type(position) is not int or not 0 <= position <= total:
                _fail('finite consumed cursor exceeds its original manifest', 'FENCED')
            if position != total and not work_satisfactions:
                _fail('finite input is adopted but not completely processed', 'CAPACITY_PENDING')
        for producer, member in by_producer.items():
            if producer in members and members[producer] != member:
                _fail('one channel changes its original producer manifest', 'FENCED')
            members[producer] = member
        directions['inputs'] = [(producer, partition) for producer in reachable]
    # Producer completion still proves its whole output. A satisfied consumer
    # only authenticates the fixed seal/manifest metadata here; never reads its
    # unused business tail to manufacture completion.
    verify = {p: member for p, member in members.items() if p == partition or
        consumed_positions is None or consumed_positions.get(p) == member.last_sequence + 1}
    _verify_complete_members(verify, spec=spec, store=store, bounds=bounds, frame_call=frame_call)
    result = dict(inputs=[], outputs=[], prefix=dict(inputs=[], outputs=[], output_positions=[]))
    for direction, pairs in directions.items():
        for producer, target in pairs:
            member = members[producer]
            total = member.last_sequence + 1
            position = consumed_positions[producer] if direction == 'inputs' else total
            stream = dict(kind='edge', edge_id=spec.edge_id, producer_partition=producer,
                target_partition=target, route_epoch=spec.route_epoch)
            result[direction].append(dict(stream=stream, coverage=dict(kind='finite',
                manifest_ref=asdict(member.manifest_ref), ranges=[[0, position]] if position else [])))
            if position != total:
                from .finite_unused import authorization_for_tail
                digest = authorization_for_tail(stream=stream, manifest_ref=asdict(member.manifest_ref),
                    position=position, work_satisfactions=work_satisfactions, bounds=bounds)
                result.setdefault('unused_inputs', []).append(dict(stream=stream, proof_digest=digest,
                    coverage=dict(kind='finite', manifest_ref=asdict(member.manifest_ref), ranges=[[position, total]])))
    return validate_completion_coverage(result, spec=spec, partition=partition, bounds=bounds)


def project_completed_streams(completion, *, physical, store, bounds, frame_call=None, output_streams=None):
    """Read exact completed channel ranges for gap consumers; never fake capture.

    Finite ranges come from actual successful manifests/seals, not the routing
    ordinal. Incremental ranges require the original v3 exact completion form.
    13 still validates/owns the WorkCompletion and confirmation authority.
    An existing gap receiver can select its exact original output streams;
    unrelated finite inputs are then neither projected nor scanned. Selection
    grants no authority and never substitutes for the completion owner checks.
    """
    from .dataflow_channels import read_completion_frontiers, channel_producer_completions, read_finite_seal_members
    from .completion_coverage import decode_completion_coverage
    from .streams import exchange_stream_producers
    result = dict(inputs=[],outputs=[],prefix=dict(inputs=[],outputs=[],output_positions=[]))
    specs = {spec.channel_id:spec for spec in physical.exchanges}
    selected = None
    if output_streams is not None:
        selected = tuple(contract.decode_checkpoint_stream(value, bounds=bounds) for value in output_streams)
        if (not selected or len(selected) > bounds.max_pending_events
                or any(value['kind'] != 'edge' or value['producer_partition'] != completion.partition_id
                       for value in selected)):
            _fail('selected outputs differ from the original completed producer', 'FENCED')
        for stream in selected:
            spec = next((value for value in physical.exchanges if value.edge_id == stream['edge_id']), None)
            if (spec is None or stream['route_epoch'] != spec.route_epoch
                    or stream['target_partition'] not in exchange_stream_targets(spec, completion.partition_id)):
                _fail('selected output lacks its original sealed stream', 'FENCED')
    docs = read_completion_frontiers(completion,physical=physical,store=store,bounds=bounds,frame_call=frame_call)
    def call(function, *args, retained=0, **kwargs):
        from ..contracts.record_codec import metadata_bytes
        return frame_call(function,*args,retained=metadata_bytes((docs,result)) + retained,**kwargs)
    actual_call = call if frame_call is not None else None
    for channel,doc in docs.items():
        spec = specs[channel]
        if selected is not None and not any(stream['edge_id'] == spec.edge_id for stream in selected):
            continue
        from .dataflow_channels import completion_has_exact_coverage
        if spec.mode != 'finite_sealed' or completion_has_exact_coverage(doc):
            if not completion_has_exact_coverage(doc):
                _fail('older completion lacks exact stream ranges','UNSUPPORTED_CAPABILITY')
            if spec.mode == 'finite_sealed':
                state = doc['channel_state']
                members = {m.partition_id: m for m in channel_producer_completions(state)}
                if selected is None and completion.partition_id in spec.consumer_partitions:
                    unused = {contract.checkpoint_stream_id(v['stream']) for v in doc['exact_coverage'].get('unused_inputs', ())}
                    full_producers = {v['stream']['producer_partition'] for v in doc['exact_coverage']['inputs']
                        if contract.checkpoint_stream_id(v['stream']) not in unused}
                    members.update((m.partition_id, m) for m in read_finite_seal_members(
                        ArtifactRef(**state['seal_ref']), spec=spec, store=store, bounds=bounds, frame_call=actual_call)
                        if m.partition_id in full_producers)
                _verify_complete_members(members, spec=spec, store=store, bounds=bounds, frame_call=actual_call)
            if selected is None and 'unused_inputs' in doc['exact_coverage']:
                result.setdefault('unused_inputs', []).extend(doc['exact_coverage']['unused_inputs'])
            for direction in (('inputs','outputs') if selected is None else ('outputs',)):
                result[direction].extend(item for item in doc['exact_coverage'][direction]
                    if selected is None or item['stream'] in selected)
                result['prefix'][direction].extend(item for item in doc['exact_coverage']['prefix'][direction]
                    if selected is None or item['stream'] in selected)
            continue
        state = doc['channel_state']
        members = {}
        directions = {}
        if completion.partition_id in spec.producer_partitions:
            own, = channel_producer_completions(state)
            members[own.partition_id] = own
            directions['outputs'] = [(own.partition_id,target) for target in exchange_stream_targets(spec,own.partition_id)]
        if selected is None and completion.partition_id in spec.consumer_partitions:
            if state['seal_ref'] is None: _fail('completed finite input lacks its original seal','CAPACITY_PENDING')
            sealed = read_finite_seal_members(ArtifactRef(**state['seal_ref']),spec=spec,store=store,bounds=bounds,frame_call=actual_call)
            for member in sealed:
                if member.partition_id in members and members[member.partition_id] != member:
                    _fail('one completed channel changes its original manifest','FENCED')
                members[member.partition_id] = member
            directions['inputs'] = [(producer,completion.partition_id)
                for producer in exchange_stream_producers(spec,completion.partition_id)]
        _verify_complete_members(members, spec=spec, store=store, bounds=bounds, frame_call=actual_call)
        for direction,pairs in directions.items():
            for producer,target in pairs:
                member = members[producer]; total = member.last_sequence + 1
                stream = dict(kind='edge',edge_id=spec.edge_id,
                    producer_partition=producer,target_partition=target,route_epoch=spec.route_epoch)
                if selected is not None and stream not in selected:
                    continue
                result[direction].append(dict(stream=stream,
                    coverage=dict(kind='finite',manifest_ref=asdict(member.manifest_ref),ranges=[[0,total]] if total else [])))
    if selected is not None and any(not any(item['stream'] == stream for item in result['outputs'])
                                    for stream in selected):
        _fail('completion omits a selected original output stream', 'FENCED')
    if actual_call is not None:
        from ..contracts.record_codec import json_copy_workspace
        actual_call(admit_workspace, 2 * json_copy_workspace(result), bounds)
    canonical = decode_completion_coverage(result,bounds=bounds)
    return MappingProxyType({direction: tuple(MappingProxyType(dict(
        stream=contract.decode_checkpoint_stream(item['stream'],bounds=bounds),
        coverage=contract.decode_checkpoint_coverage(item['coverage'],bounds=bounds))) for item in canonical[direction])
        for direction in ('inputs','outputs')} | {'prefix': contract.decode_checkpoint_prefix(canonical['prefix'],bounds=bounds)}
        | ({'unused_inputs': tuple(MappingProxyType(dict(stream=contract.decode_checkpoint_stream(item['stream'], bounds=bounds),
            coverage=contract.decode_checkpoint_coverage(item['coverage'], bounds=bounds), proof_digest=item['proof_digest']))
            for item in canonical['unused_inputs'])} if 'unused_inputs' in canonical else {}))


class FiniteBoundaryVerifier:
    """Join original finite completion facts to candidate consumer ranges."""
    def __init__(self, *, specs, store, bounds):
        self.specs = {spec.edge_id: spec for spec in specs if spec.mode == 'finite_sealed'}
        self.store, self.bounds = store, bounds
        self.producers, self.finished_consumers, self.coverages, self.pending = {}, {}, {}, {}
        self.unused = {}

    def _admit_metadata(self):
        # Original candidate/window bounds apply to the proof too; no history
        # survives the call and no table is allowed to grow with total rows.
        if (len(self.producers) + len(self.finished_consumers) + len(self.coverages) + len(self.pending)
                > self.bounds.max_pending_events):
            _fail('finite proof exceeds its original metadata window', 'BUDGET_EXCEEDED')
        from ..contracts.record_codec import metadata_bytes
        member_fields = lambda member: (member.partition_id, member.generation, member.last_sequence, member.manifest_ref)
        closed = ([(key,member_fields(value)) for key,value in self.producers.items()],
            [(key,tuple(member_fields(member) for member in values.values()))
                for key,values in self.finished_consumers.items()], self.coverages, self.pending, self.unused)
        if metadata_bytes(closed) > min(self.bounds.max_control_bytes,self.bounds.max_resident_bytes):
            _fail('finite proof metadata exceeds original byte budget', 'BUDGET_EXCEEDED')

    def producer(self, spec, member):
        """Adopt an already authenticated successful seal, without work EOF."""
        if (self.specs.get(spec.edge_id) != spec or member.partition_id not in spec.producer_partitions
                or member.generation != spec.route_epoch or member.status != 'succeeded'):
            _fail('finite producer differs from its original sealed scope', 'FENCED')
        key = spec.edge_id, member.partition_id
        if key in self.pending or key in self.producers and self.producers[key] != member:
            _fail('one producer changes its original manifest', 'FENCED')
        self.producers[key] = member
        self._admit_metadata()

    def open_producer(self, spec, partition, ref, rows, size):
        """Keep one original saved spool open, without publishing a finite seal."""
        key = spec.edge_id, partition
        value = ref, rows, size
        if (self.specs.get(spec.edge_id) != spec or partition not in spec.producer_partitions
                or key in self.producers or key in self.pending and self.pending[key] != value):
            _fail('open finite output changes its original producer', 'FENCED')
        self.pending[key] = value
        self._admit_metadata()

    def completion(self, completed, doc):
        """Adopt only a channel document already verified from WorkCompletion."""
        from .dataflow_channels import channel_producer_completions
        state = doc['channel_state']; spec = self.specs[state['edge_id']]
        if completed.partition_id in spec.producer_partitions:
            members = channel_producer_completions(state)
            if len(members) != 1 or members[0].partition_id != completed.partition_id:
                _fail('finite output lacks its original successful producer')
            self.producer(spec, members[0])
        if completed.partition_id in spec.consumer_partitions:
            from .dataflow_channels import read_finite_seal_members
            if state['seal_ref'] is None:
                _fail('finite completed consumer lacks its original seal', 'CAPACITY_PENDING')
            members = read_finite_seal_members(ArtifactRef(**state['seal_ref']), spec=spec,
                store=self.store, bounds=self.bounds)
            self.finished_consumers[spec.edge_id, completed.partition_id] = {
                member.partition_id: member for member in members}
            from .dataflow_channels import completion_has_exact_coverage
            if completion_has_exact_coverage(doc):
                for item in doc['exact_coverage']['inputs']:
                    member = self.finished_consumers[spec.edge_id, completed.partition_id][item['stream']['producer_partition']]
                    from .finite_unused import validate_finite_completed_input
                    position = validate_finite_completed_input(item, unused_inputs=doc['exact_coverage'].get('unused_inputs', ()),
                        member=member, completion=completed, bounds=self.bounds)
                    if position != member.last_sequence + 1:
                        self.unused[spec.edge_id, member.partition_id, completed.partition_id] = position
        self._admit_metadata()

    def coverage(self, stream, coverage):
        """Add fixed processed/pending/gap frames without implying completion."""
        spec = self.specs.get(stream['edge_id'])
        if (spec is None or stream['route_epoch'] != spec.route_epoch
                or stream['target_partition'] not in exchange_stream_targets(spec, stream['producer_partition'])
                or coverage['kind'] != 'finite'):
            _fail('range differs from its sealed finite stream', 'FENCED')
        key = spec.edge_id, stream['producer_partition'], stream['target_partition']
        if (spec.edge_id, stream['target_partition']) in self.finished_consumers:
            _fail('completed consumer also claims a live finite boundary', 'FENCED')
        ref = ArtifactRef(**dict(coverage['manifest_ref']))
        previous, ranges = self.coverages.get(key, (ref, []))
        if previous != ref:
            _fail('one finite stream changes its original manifest', 'FENCED')
        if contract.checkpoint_ranges_intersect(ranges, coverage['ranges']):
            _fail('processed/pending/gap finite ranges overlap')
        self.coverages[key] = ref, contract.merge_checkpoint_ranges([*ranges, *coverage['ranges']])
        self._admit_metadata()

    def prove(self, *, participating_partitions=None, final=True):
        """Verify actual manifests and the consumers in the original cut.

        A nonfinal producer wave may precede other producers and consumers.
        Its existing completion closure retains the unconsumed manifest; an
        absent member supplies neither a success fact nor consumed ranges.
        A participating open producer needs its original saved spool, whose
        actual frames are checked without claiming EOI or consumer adoption.
        Once a consumer participates, its seal still needs every producer.
        """
        edges = self.specs  # An absent/unsealed producer is not a proven empty stream.
        if type(final) is not bool or (participating_partitions is not None
                and (type(participating_partitions) is not frozenset
                     or any(type(value) is not str for value in participating_partitions))):
            _fail('finite wave requires its original frozen work membership', 'INVALID_CONTRACT')
        if participating_partitions is None:
            participating_partitions = frozenset(part for spec in edges.values()
                for part in (*spec.producer_partitions, *spec.consumer_partitions))
        results = {}
        for edge in edges:
            spec = self.specs[edge]
            actual = {producer for eid, producer in self.producers if eid == edge}
            pending = {producer for eid, producer in self.pending if eid == edge}
            consumers = set(spec.consumer_partitions) & participating_partitions
            required = (set(spec.producer_partitions) if final or consumers
                        else set(spec.producer_partitions) & participating_partitions)
            available = actual if final or consumers else actual | pending
            if (not required <= available or not available <= set(spec.producer_partitions)
                    or pending and (final or consumers)):
                _fail('finite scope lacks an original successful producer', 'CAPACITY_PENDING')
            for producer in pending:
                ref, count, size = self.pending[edge, producer]
                _, actual_size = block_totals(_VerifiedReads(self.store), ref, self.bounds)
                if actual_size != size:
                    _fail('open finite spool bytes differ from its actual saved material')
                results[edge, producer] = verify_finite_manifest(spec=spec, producer_partition=producer,
                    manifest_ref=ref, total_frames=count,
                    selections={target: [] for target in exchange_stream_targets(spec, producer)},
                    store=self.store, bounds=self.bounds)
            for producer in spec.producer_partitions:
                if producer not in actual:
                    continue  # Future work is not an empty/succeeded producer.
                original = self.producers[edge, producer]
                total = original.last_sequence + 1
                full = [[0, total]] if total else []
                selections = {}
                for target in exchange_stream_targets(spec, producer):
                    if not final and target not in participating_partitions:
                        if ((edge, target) in self.finished_consumers
                                or (edge, producer, target) in self.coverages):
                            _fail('finite coverage names a consumer outside its original cut', 'FENCED')
                        selections[target] = []
                        continue  # Verify the body, without claiming adoption.
                    if (edge, target) in self.finished_consumers:
                        if self.finished_consumers[edge, target][producer] != original:
                            _fail('completed consumer seal differs from this original producer', 'FENCED')
                        position = self.unused.get((edge, producer, target), total)
                        ref, ranges = original.manifest_ref, ([[0, position]] if position else [])
                    else:
                        ref, ranges = self.coverages.get((edge, producer, target), (None, None))
                    expected_position = self.unused.get((edge, producer, target), total)
                    expected_ranges = [[0, expected_position]] if expected_position else []
                    if ref != original.manifest_ref or ranges != expected_ranges:
                        _fail('finite producer has missing or changed consumer coverage')
                    selections[target] = ranges
                # Only a full set of authenticated consumer authorizations can
                # shorten this verification. An absent/shared live consumer still
                # retains demand for the original complete manifest.
                stops = [self.unused.get((edge, producer, target), total)
                         for target in exchange_stream_targets(spec, producer)]
                stop = max(stops, default=total)
                results[edge, producer] = _scan_finite_ranges(spec=spec, producer_partition=producer,
                    manifest_ref=original.manifest_ref, total_frames=total, ranges=selections,
                    store=self.store, bounds=self.bounds, stop_at=stop if stop < total else None)
        return MappingProxyType(results)
