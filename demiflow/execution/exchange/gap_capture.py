"""Bounded, instance-owned capture of missing original exchange block slices.

The existing checkpoint saver calls ``persist``. This object owns no thread,
queue service, storage authority or ACK ledger. Its holds share the original
11 borrow and remain live until actual saving exits and ``close`` is called.
"""
from dataclasses import asdict, dataclass
import hashlib
import threading

from ..contracts import local_boundary as contract
from ..contracts.dataflow import ArtifactRef, restore_buffer_block, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import (RECORD_FRAMES_MEDIA_TYPE, encode_frame, iter_record_frames,
                                     admit_workspace, metadata_bytes, read_chunk_bytes)
from ..contracts.transport import validate_transfer_payload
from .dataflow_transport import BorrowedBlock


def _fail(code, message):
    raise DataflowError(code, message)


def checkpoint_transfer_metadata_bound(*, spec, store_id, layout_bytes=0, layout_memory=0, row_count=1):
    """Closed one-row transfer envelope, separate from its original body.

    Peer endpoint/address limits come from the existing transport decoder.
    The caller supplies its native layout owner's proof; the live locator is
    never read and a visible row does not define its backing size.
    """
    from ..contracts.recovery_contract import document
    from ..contracts.record_codec import metadata_structure_bound
    maximum = 2**63 - 1
    if type(row_count) is not int or not 0 < row_count <= maximum:
        raise DataflowError('INVALID_CONTRACT', 'Transfer metadata needs a complete bounded block row count')
    ref = dict(store_id=store_id, key='f' * 64, digest='f' * 64,
        size_bytes=maximum, media_type=RECORD_FRAMES_MEDIA_TYPE)
    endpoint = dict(allocation_id='\U0010ffff' * 256, controller_id=None,
        boot_id='\U0010ffff' * 256, host_id='\U0010ffff' * 256,
        process_key='\U0010ffff' * 256, sharing_domain='\U0010ffff' * 256,
        carriers=['local_ref', 'local_channel', 'shm', 'tcp'],
        formats=['records', 'record_frames', 'buffer_views'])
    peer = dict(schema='demiflow.peer.v2', producer=endpoint, key='f' * 32,
        format='record_frames', bytes=maximum, body_bytes=maximum, sha256='f' * 64,
        layout=None, offers=endpoint['carriers'], max_batch_records=32,
        tcp=dict(host='\U0010ffff' * 256, port=65535, token='\U0010ffff' * 256),
        local=dict(path='\U0010ffff' * 107, token='\U0010ffff' * 256))
    base = dict(delivery_id='f' * 64, producer_partition=max(spec.producer_partitions, key=len),
        target_partition=max(spec.consumer_partitions, key=len), edge_id=spec.edge_id,
        route_epoch=maximum, first_route_sequence=maximum, last_route_sequence=maximum)
    def payload(artifact, locator):
        return dict(base, block=dict(schema='demiflow.transfer_block.v1', block_id='f' * 64,
            row_count=row_count, encoded_bytes=maximum, artifact=artifact, peer=locator))
    durable, memory = payload(ref, None), payload(None, peer)
    return (max(len(document(durable)), len(document(memory)) + layout_bytes),
            max(metadata_structure_bound(durable), metadata_structure_bound(memory) + layout_memory) + 256)


def checkpoint_gap_template(stream, *, blocks, reference):
    """Largest original scalar Gap document for an enforced descriptor cap."""
    maximum = 2**63 - 1
    descriptors, materials = [], []
    for index in range(blocks):
        delivery = f'{index:064x}'
        descriptors.append(dict(delivery_id=delivery, block_id='f' * 64,
            first_route_sequence=maximum, last_route_sequence=maximum,
            row_count=1, rows=[[0, 1]]))
        materials.append(dict(kind='block', data_ref=reference, frame_start=maximum - 1,
            frame_end=maximum, delivery_id=delivery, block_id='f' * 64, block_row_start=0))
    return dict(stream=stream, downstream_boundary='f' * 64,
        coverage=dict(kind='edge', through_route=0, blocks=descriptors),
        recovery=dict(kind='material', materials=materials))


def _subtract(ranges, removed):
    result = []
    for start, end in ranges:
        for left, right in removed:
            if right <= start or left >= end:
                continue
            if left > start:
                result.append([start, left])
            start = max(start, right)
            if start >= end:
                break
        if start < end:
            result.append([start, end])
    return result


def _intersection(left, right):
    return contract.merge_checkpoint_ranges([[max(a, c), min(b, d)] for a, b in left
                                   for c, d in right if max(a, c) < min(b, d)])


def _selected(block, coverage):
    if block['last_route_sequence'] < coverage['through_route']:
        return [[0, block['row_count']]]
    if block['first_route_sequence'] < coverage['through_route']:
        _fail('INVALID_CONTRACT', 'compressed prefix splits an original block')
    for previous in coverage['blocks']:
        if previous['delivery_id'] == block['delivery_id']:
            if not contract.checkpoint_block_matches(previous, block):
                _fail('FENCED', 'same delivery changed original block coordinates')
            return previous['rows']
    return []


def select_gap_coverage(available, *, required, processed, pending, bounds):
    """Select observed original rows required by the cut, excluding fixed inputs.

    All four arguments are edge Coverage values for one authenticated stream.
    The caller owns stream/cut authentication; this pure function creates no
    capture permission. Unknown future blocks never enter the returned value.
    """
    from ..contracts.record_codec import metadata_structure_bound
    admit_workspace(4 * metadata_structure_bound((available, required, processed, pending)), bounds)
    values = tuple(contract.decode_checkpoint_coverage(value, bounds=bounds)
                   for value in (available, required, processed, pending))
    if any(value['kind'] != 'edge' for value in values) or values[0]['through_route']:
        _fail('INVALID_CONTRACT', 'gap selection requires explicit observed edge blocks')
    available, required, processed, pending = values
    if contract.checkpoint_coverages_intersect(processed, pending, bounds=bounds):
        _fail('INVALID_CONTRACT', 'fixed processed and pending ranges overlap')
    blocks = []
    for block in available['blocks']:
        rows = _intersection(block['rows'], _selected(block, required))
        excluded = contract.merge_checkpoint_ranges(list(_selected(block, processed)) + list(_selected(block, pending)))
        rows = _subtract(rows, excluded)
        if rows:
            blocks.append({**thaw_json(block), 'rows': rows})
    return contract.decode_checkpoint_coverage(dict(kind='edge', through_route=0, blocks=blocks), bounds=bounds)


def _fragment_binding(gap, gap_binding, bounds):
    """Check the existing six-field material selection, without granting it."""
    from collections.abc import Mapping
    if not isinstance(gap_binding, Mapping) or set(gap_binding) != {
            'edge_id', 'producer_partition', 'target_partition', 'route_epoch',
            'downstream_boundary', 'start_range'}:
        _fail('INVALID_CONTRACT', 'saved fragment requires its original closed gap binding')
    stream = contract.decode_checkpoint_stream(dict(kind='edge', **{
        name: gap_binding[name] for name in ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')}), bounds=bounds)
    selected = contract.decode_checkpoint_coverage(gap_binding['start_range'], bounds=bounds)
    value = contract.normalize_checkpoint_gap(gap, bounds=bounds)
    if (selected['kind'] != 'edge' or selected['through_route'] or not selected['blocks']
            or value['stream'] != stream or value['downstream_boundary'] != gap_binding['downstream_boundary']
            or value['coverage'] != selected or value['recovery']['kind'] != 'material'):
        _fail('FENCED', 'saved fragment differs from its exact original selection')
    return value


def verify_saved_gap(gap, *, gap_binding, physical, store, bounds):
    """Authenticate a selected durable fragment and return its original roots.

    13 authenticates the native capture/work binding and retains these roots
    before forwarding the fragment. This reader grants no ACK or custody.
    Every frame and ArtifactRef payload/material is verified before success.
    Typed ExternalContent remains in its original frame; 13/14 authenticate
    its external provider/custody through the retained root closure.
    """
    from dataclasses import fields
    from ..contracts.dataflow import Bounds
    from ..contracts.record_codec import metadata_structure_bound, retained_record_bytes
    from .boundary_proof import _Materials
    from .streams import exchange_stream_targets
    held = 4 * metadata_structure_bound((gap, gap_binding)) + 1024
    if (type(bounds) is not Bounds or any(getattr(bounds, field.name) > getattr(physical.bounds, field.name)
                                         for field in fields(bounds))):
        _fail('FENCED', 'fragment proof cannot enlarge the original physical bounds')
    admit_workspace(held, bounds)
    value = _fragment_binding(gap, gap_binding, bounds)
    stream = value['stream']
    spec = next((s for s in physical.exchanges if s.edge_id == stream['edge_id']), None)
    if (spec is None or spec.mode == 'finite_sealed' or spec.route_epoch != stream['route_epoch']
            or stream['producer_partition'] not in spec.producer_partitions
            or stream['target_partition'] not in exchange_stream_targets(spec, stream['producer_partition'])):
        _fail('FENCED', 'saved fragment differs from its original sealed edge')
    from .finite_boundary import _VerifiedReads
    verified, roots, counts = _VerifiedReads(store), {}, {}
    def remember(ref):
        key = ref.store_id, ref.key
        if key in roots and roots[key] != ref:
            _fail('CORRUPT_ARTIFACT', 'fragment material changes one original physical identity')
        roots[key] = ref
        if len(roots) > bounds.max_pending_events:
            _fail('BUDGET_EXCEEDED', 'fragment roots exceed the original bounded window')
    def frame_call(fn, *args, retained=0, **kwargs):
        return fn(*args, retained=held + 4 * metadata_bytes(roots) + retained, **kwargs)
    references = _Materials(store, bounds)
    for material in value['recovery']['materials']:
        ref = ArtifactRef(**material['data_ref'])
        remember(ref)
        if ref not in counts:
            if ref.media_type != RECORD_FRAMES_MEDIA_TYPE or ref.size_bytes > bounds.max_spill_bytes:
                _fail('CORRUPT_ARTIFACT', 'saved fragment is not bounded original record frames')
            rows = iter_record_frames(verified.read(ref, max_bytes=ref.size_bytes, chunk_bytes=read_chunk_bytes(bounds)),
                bounds, max_bytes=ref.size_bytes, max_rows=bounds.max_output_rows, frame_call=frame_call)
            count = 0
            try:
                for row in rows:
                    count += 1
                    for dependency in ((row.payload_ref,) if row.payload_ref is not None else ()) + tuple(row.material_refs):
                        if type(dependency) is not ArtifactRef:
                            continue  # The original typed external dependency is owned by 14.
                        remember(dependency)
                        # Account for an arbitrary public-store chunk before IO.
                        frame_call(admit_workspace, dependency.size_bytes + 256, bounds,
                                   retained=retained_record_bytes(row, bounds))
                        references.verify(dependency)
                    del row
            except (FileNotFoundError, KeyError) as error:
                raise DataflowError('CORRUPT_ARTIFACT', 'Saved fragment material is missing') from error
            finally:
                rows.close()
            counts[ref] = count
        if material['frame_end'] > counts[ref]:
            _fail('CORRUPT_ARTIFACT', 'saved fragment slice exceeds its actual frames')
    return tuple(roots.values())


def _merge_saved_block(old, new):
    """Merge disjoint or identical original slices; conflicting overlap fails."""
    block, materials = new
    if old is None:
        return block, tuple(materials)
    previous, existing = old
    if not contract.checkpoint_block_matches(previous, block):
        _fail('FENCED', 'fragment changes original block coordinates')
    combined = list(existing)
    for item in materials:
        start = item['block_row_start']
        end = start + item['frame_end'] - item['frame_start']
        remaining = [[start, end]]
        for before in existing:
            left = before['block_row_start']
            right = left + before['frame_end'] - before['frame_start']
            if max(start, left) < min(end, right):
                if (item['data_ref'] != before['data_ref']
                        or item['frame_start'] - start != before['frame_start'] - left):
                    _fail('FENCED', 'fragment overlaps different original material')
                remaining = _subtract(remaining, [[left, right]])
        for left, right in remaining:
            combined.append({**thaw_json(item), 'block_row_start': left,
                'frame_start': item['frame_start'] + left - start,
                'frame_end': item['frame_start'] + right - start})
    return ({**thaw_json(previous), 'rows': contract.merge_checkpoint_ranges(
        list(previous['rows']) + list(block['rows']))}, tuple(combined))


@dataclass
class _Entry:
    payload: dict
    block: object
    descriptor: dict
    hold: object
    materials: tuple = ()


def _restore_rows(body, bounds, *, resident_bytes=None, retained=0):
    # Validation/freeze/Record construction coexist, while native bytes keep
    # their already charged physical owner. No new native body is allocated.
    metadata = 3 * metadata_bytes(body.layout) + 1024 * len(body.layout['records'])
    admit_workspace(metadata, bounds, resident_bytes=resident_bytes, retained=retained)
    return restore_buffer_block(body.layout, body.buffers, owner=body.owner, bounds=bounds)


def borrowed_records(hold, *, row_count, bounds, frame_call):
    """Decode an already owned original borrow without creating another reader.

    The caller keeps its real BorrowedBlock alive through iterator exit. This
    pure body adaptation neither authorizes transport nor admits business rows.
    """
    from .dataflow_transport import BorrowedBlock
    if type(hold) is not BorrowedBlock:
        _fail('INVALID_CONTRACT', 'Material capture requires its original physical borrow')
    if hold.format == 'records':
        return iter(hold.body)
    if hold.format == 'buffer_views':
        return iter(frame_call(_restore_rows, hold.body, bounds))
    if hold.format == 'record_frames':
        view = hold.body
        step = min(65536, max(1, bounds.max_row_bytes // 4))
        def chunks():
            for offset in range(0, len(view), step):
                frame_call(admit_workspace, min(step, len(view) - offset), bounds)
                yield bytes(view[offset:offset + step])
        return iter_record_frames(chunks(), bounds, max_bytes=len(view),
                                  max_rows=row_count, frame_call=frame_call)
    _fail('INVALID_CONTRACT', 'Material capture holds an unsupported original body')


class GapCapture:
    def __init__(self, *, cut_id, capture_id, work_id, assignment_epoch, stream,
                 downstream_boundary, processed=None, pending=None, selected=None, bounds):
        contract.validate_gap_capture_identity(cut_id=cut_id, capture_id=capture_id, work_id=work_id,
            assignment_epoch=assignment_epoch, downstream_boundary=downstream_boundary)
        self.cut_id, self.capture_id, self.work_id = cut_id, capture_id, work_id
        self.assignment_epoch, self.downstream_boundary = assignment_epoch, downstream_boundary
        self.stream = contract.decode_checkpoint_stream(stream, bounds=bounds)
        if self.stream['kind'] != 'edge':
            _fail('INVALID_CONTRACT', 'gap capture requires an original exchange edge')
        empty = dict(kind='edge', through_route=0, blocks=[])
        self._processed = contract.decode_checkpoint_coverage(empty if processed is None else processed, bounds=bounds)
        self._pending = contract.decode_checkpoint_coverage(empty if pending is None else pending, bounds=bounds)
        if self._processed['kind'] != 'edge' or self._pending['kind'] != 'edge':
            _fail('INVALID_CONTRACT', 'gap coverage differs from original edge stream')
        if contract.checkpoint_coverages_intersect(self._processed, self._pending, bounds=bounds):
            _fail('INVALID_CONTRACT', 'gap processed and pending inputs overlap')
        self._bounds, self._lock = bounds, threading.Lock()
        self._entries, self._saved, self._frontier, self._expected = {}, {}, None, None
        self._same_cut = {}  # Local provenance only; prior-ACK rules remain distinct.
        self._prefix_through = 0
        self._metadata = self._saved_bytes = 0
        self._retained_metadata = self._frontier_metadata = 0
        self._saving = self._closed = False
        self._owner = None
        self._capture_admission = None
        self._selected = None if selected is None else contract.decode_checkpoint_coverage(selected, bounds=bounds)
        if self._selected is not None:
            if (self._selected['kind'] != 'edge' or self._selected['through_route'] or not self._selected['blocks']
                    or self._processed != contract.decode_checkpoint_coverage(empty, bounds=bounds)
                    or self._pending != contract.decode_checkpoint_coverage(empty, bounds=bounds)):
                _fail('INVALID_CONTRACT', 'selected capture cannot reinterpret processed or pending ranges')
            self._frontier = self._selected
            self._expected = {b['delivery_id']: thaw_json(b) for b in self._selected['blocks']}
            self._frontier_metadata = metadata_bytes((self._selected, self._expected))

    def bind_capture_admission(self, admit):
        """Bind the original handle's memory claim before any later growth."""
        if self._capture_admission is not None or not callable(admit):
            _fail('FENCED', 'Gap already has its original physical capture owner')
        self._capture_admission = admit

    def _admit_metadata_copy(self, value):
        # A future producer frontier/body envelope can arrive after the fixed
        # image. Admit all validation/thaw/freeze copies BEFORE constructing
        # them. Payload bodies themselves remain in the original transport U.
        if self._capture_admission is not None:
            from ..contracts.record_codec import metadata_structure_bound
            size = 4 * metadata_structure_bound(value) + 1024
            with self._lock:
                held = (self._retained_metadata + self._frontier_metadata
                        + metadata_bytes(self._saved) + metadata_bytes(self._same_cut))
            self._capture_admission(held + size)

    @property
    def retained_bytes(self):
        """Current bounded descriptor metadata, excluding the original borrowed body."""
        with self._lock:
            return ((metadata_bytes((self.stream,self._processed,self._pending)) if not self._closed else 0)
                    + self._retained_metadata + self._frontier_metadata
                    + sum(metadata_bytes(entry.materials) for entry in self._entries.values())
                    + (metadata_bytes(self._same_cut) if self._same_cut else 0)
                    + (metadata_bytes(self._saved) if self._saved else 0))

    def _open(self):
        if self._closed:
            _fail('FENCED', 'original gap capture is closed')

    def _needed(self, block):
        if self._selected is not None:
            return _intersection(block['rows'], _selected(block, self._selected))
        removed = contract.merge_checkpoint_ranges(list(_selected(block, self._processed)) + list(_selected(block, self._pending)))
        return _subtract(block['rows'], removed)

    def adopt_saved_fragment(self, gap, *, gap_binding):
        """Adopt 13-verified same-cut material into the original business gap.

        09 authenticates the original cut/capture/work/epoch control and keeps
        13's root hold until the business closure takes custody. Unlike prior
        ACK adoption, this never expands the fixed producer frontier.
        """
        self._open()
        self._admit_metadata_copy((gap, gap_binding))
        value = _fragment_binding(gap, gap_binding, self._bounds)
        if (self._selected is not None or value['stream'] != self.stream
                or value['downstream_boundary'] != self.downstream_boundary):
            _fail('FENCED', 'fragment differs from its original business boundary')
        with self._lock:
            self._open()
            if self._saving:
                _fail('CAPACITY_PENDING', 'cannot adopt a fragment while original saving is active')
            saved = dict(self._saved)
            for block in value['coverage']['blocks']:
                if self._needed(block) != thaw_json(block['rows']):
                    _fail('FENCED', 'fragment overlaps original processed or pending inputs')
                if self._expected is not None:
                    expected = self._expected.get(block['delivery_id'])
                    if (expected is None or not contract.checkpoint_block_matches(expected, block)
                            or not contract.checkpoint_ranges_contain(expected['rows'], block['rows'])):
                        _fail('FENCED', 'fragment lies outside original producer frontier')
                slices = tuple(m for m in value['recovery']['materials'] if m['delivery_id'] == block['delivery_id'])
                key = block['delivery_id']
                saved[key] = _merge_saved_block(saved.get(key), (thaw_json(block), slices))
                entry = self._entries.get(key)
                if entry is not None and entry.materials:
                    _merge_saved_block(saved[key], ({**entry.descriptor, 'rows': self._needed(entry.descriptor)}, entry.materials))
            same_cut = dict(self._same_cut)
            same_cut.update((block['delivery_id'], True) for block in value['coverage']['blocks'])
            if (len(saved.keys() | self._entries.keys()) > self._bounds.max_pending_events
                    or metadata_bytes(saved) + metadata_bytes(same_cut)
                    + self._retained_metadata > self._bounds.max_control_bytes):
                _fail('CAPACITY_PENDING', 'saved fragments exceed original capture window')
            self._saved, self._same_cut = saved, same_cut
        self.release_saved_bodies()

    def release_saved_bodies(self):
        """Drop physical borrowed copies only after exact reliable gap saving.

        The original scoped store keeps durable artifacts until its receipt.
        This releases no checkpoint scope, delivery ACK, work or source credit.
        Unsaved and partially covered selections retain their original bodies.
        """
        with self._lock:
            self._open()
            if self._saving:
                _fail('CAPACITY_PENDING', 'Cannot release a body while its original saver is active')
            for key, entry in self._entries.items():
                if entry.hold is None:
                    continue
                saved = self._saved.get(key)
                if (not entry.materials and (saved is None or
                        not contract.checkpoint_ranges_contain(saved[0]['rows'], self._needed(entry.descriptor)))):
                    continue
                entry.hold.close()
                entry.hold = None

    def adopt_saved_gap(self, gap):
        """Carry remaining original ACK material into this fixed new capture.

        The caller must first validate the original ACK and preserve its root
        hold until 13 adopts the next candidate closure. This method grants no
        pin, confirmation or permission to invent old ranges. It only checks
        the existing descriptor/material identities and subtracts this fixed
        capture's processed/pending ranges. Final prior_proof validation still
        binds old blocks to the preceding original ACK.
        """
        self._open()
        if self._selected is not None:
            _fail('FENCED', 'selected capture cannot adopt prior ACK material')
        self._admit_metadata_copy(gap)
        gap = thaw_json(contract.normalize_checkpoint_gap(gap, bounds=self._bounds))
        if (gap['stream'] != self.stream or gap['coverage']['kind'] != 'edge'
                or gap['recovery']['kind'] != 'material'):
            _fail('FENCED', 'saved gap differs from the original incremental stream/material')
        proposed = {}
        for block in gap['coverage']['blocks']:
            if not self._needed(block):
                continue
            materials = tuple(value for value in gap['recovery']['materials']
                if (value['delivery_id'], value['block_id']) == (block['delivery_id'], block['block_id']))
            proposed[block['delivery_id']] = (block, materials)
        with self._lock:
            self._open()
            if self._saving:
                _fail('CAPACITY_PENDING', 'cannot replace saved gap while saver is active')
            saved = dict(self._saved)
            for key,value in proposed.items():
                if key in saved and saved[key] != value:
                    _fail('FENCED', 'saved gap retransmission changed its original identity or material')
                if key in self._entries:
                    _fail('FENCED', 'saved gap duplicates a newly adopted physical block')
                saved[key] = value
            if (len(saved) + len(self._entries) > self._bounds.max_pending_events
                    or metadata_bytes(saved) + self._retained_metadata > self._bounds.max_control_bytes):
                _fail('CAPACITY_PENDING', 'saved gap exceeds the original capture window')
            expected = None if self._expected is None else dict(self._expected)
            if expected is not None:
                for key,(block, _) in saved.items():
                    old = expected.get(key)
                    if old is not None and not contract.checkpoint_block_matches(old, block):
                        _fail('FENCED', 'saved gap changes the current frontier original block')
                    rows = self._needed(block)
                    if old is not None:
                        rows = contract.merge_checkpoint_ranges(list(old['rows']) + rows)
                    expected[key] = {**block, 'rows': rows}
                if len(expected) > self._bounds.max_pending_events:
                    _fail('CAPACITY_PENDING', 'combined gap exceeds the original capture window')
            self._saved, self._expected = saved, expected
            if expected is not None:
                self._frontier_metadata = metadata_bytes(self._frontier) + metadata_bytes(expected)

    def adopt(self, payload, hold, *, rows=None):
        """Take an already-retained original body before post-capture business work.

        Ownership transfers on success (including an exact retransmission), and
        remains with the caller on failure. ``rows`` are block indices, never
        route ordinal arithmetic. The bounded window applies before adoption.
        """
        self._open()
        self._admit_metadata_copy((payload, rows))
        block = validate_transfer_payload(payload)
        payload = thaw_json(payload)
        if any(payload[name] != self.stream[name] for name in
               ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')):
            _fail('FENCED', 'gap body belongs to another original edge stream')
        descriptor = dict(delivery_id=payload['delivery_id'], block_id=block.block_id,
            first_route_sequence=payload['first_route_sequence'], last_route_sequence=payload['last_route_sequence'],
            row_count=block.row_count, rows=[[0, block.row_count]] if rows is None else rows)
        descriptor = thaw_json(contract.decode_checkpoint_block(descriptor, bounds=self._bounds))
        if block.peer is not None:
            if type(hold) is not BorrowedBlock or not hold.matches_peer(block.peer):
                _fail('FENCED', 'gap must hold the original authenticated borrowed body')
        elif hold is not None:
            _fail('INVALID_CONTRACT', 'durable gap body must use its original artifact')
        from ..contracts.recovery_contract import document
        size = len(document(payload, self._bounds.max_control_bytes)) + len(document(descriptor, self._bounds.max_control_bytes))
        with self._lock:
            self._open()
            inherited = self._saved.get(payload['delivery_id'])
            if inherited is not None:
                if not contract.checkpoint_block_matches(inherited[0], descriptor):
                    _fail('FENCED', 'physical retransmission differs from original saved gap')
                if contract.checkpoint_ranges_contain(inherited[0]['rows'], self._needed(descriptor)):
                    if hold is not None:
                        hold.close()
                    return
                if payload['delivery_id'] not in self._same_cut:
                    _fail('FENCED', 'physical retransmission differs from original saved gap')
            old = self._entries.get(payload['delivery_id'])
            if old is not None:
                if old.payload != payload or old.descriptor != descriptor:
                    _fail('FENCED', 'gap retransmission changed its original body or selection')
                if hold is not None and hold is not old.hold:
                    hold.close()
                return
            if (len(self._entries) >= self._bounds.max_pending_events
                    or len(self._entries.keys() | self._saved.keys() | {payload['delivery_id']}) > self._bounds.max_pending_events
                    or self._metadata + metadata_bytes(self._saved) + size > self._bounds.max_control_bytes):
                _fail('CAPACITY_PENDING', 'gap capture window is full; save or advance the original cut')
            needed = self._needed(descriptor)
            if self._expected is not None:
                expected = self._expected.get(payload['delivery_id'])
                if expected is None and descriptor['last_route_sequence'] < self._prefix_through and needed:
                    # This is an actually borrowed/read original queued body,
                    # still unconsumed after the preceding ACK. The producer
                    # may have compacted its descriptor, never its body owner.
                    # 13 must still match this exact block against prior_proof.
                    expected = {**descriptor, 'rows': needed}
                    enlarged = {**self._expected, payload['delivery_id']: expected}
                    memory = metadata_bytes(self._frontier) + metadata_bytes(enlarged)
                    if len(enlarged) > self._bounds.max_pending_events or memory > self._bounds.max_control_bytes:
                        _fail('CAPACITY_PENDING', 'original prefix gap exceeds the capture window')
                    self._expected, self._frontier_metadata = enlarged, memory
                needed = [] if expected is None else _intersection(needed, expected['rows'])
            if not needed:
                if hold is not None:
                    hold.close()
                return
            self._entries[payload['delivery_id']] = _Entry(payload, block, descriptor, hold)
            self._metadata += size
            self._retained_metadata += metadata_bytes(payload) + metadata_bytes(descriptor) + 256

    def supply_selected(self, target):
        """Retain this cut's actual bodies for a later registered selection.

        The caller authenticates the target capture registration. This local
        port transfers only another hold of already retained original bodies;
        it grants no delivery, business callback, ACK or storage authority.
        """
        if (type(target) is not GapCapture or target is self or target._selected is None
                or target._capture_admission is None
                or (self.cut_id, self.work_id, self.assignment_epoch, self.stream, self.downstream_boundary)
                != (target.cut_id, target.work_id, target.assignment_epoch, target.stream, target.downstream_boundary)):
            _fail('FENCED', 'Selected material differs from its original retained cut/stream')
        with self._lock:
            self._open()
            for entry in self._entries.values():
                if not target._needed(entry.descriptor):
                    continue
                # The target's bound physical handle admits descriptor copies
                # before either the new borrow or its metadata escapes.
                target._admit_metadata_copy((entry.payload, entry.descriptor['rows']))
                hold = None if entry.hold is None else entry.hold.retain()
                try:
                    target.adopt(entry.payload, hold, rows=entry.descriptor['rows'])
                except BaseException:
                    if hold is not None:
                        hold.close()
                    raise

    def set_frontier(self, output_frontier):
        """Fix the original producer's authenticated captured output descriptors."""
        self._admit_metadata_copy(output_frontier)
        frontier = contract.decode_logical_output_frontier(output_frontier, bounds=self._bounds)
        expected = {}
        for output in frontier['outputs']:
            for item in output['blocks']:
                if dict(item['stream']) != self.stream:
                    continue
                block = thaw_json(item['block'])
                previous = expected.get(block['delivery_id'])
                if previous is not None:
                    if not contract.checkpoint_block_matches(previous, block):
                        _fail('FENCED', 'frontier changes an original delivery block')
                    block['rows'] = contract.merge_checkpoint_ranges(list(previous['rows']) + list(block['rows']))
                expected[block['delivery_id']] = block
        certificate = next((item for item in frontier.get('prefix', {}).get('outputs', ())
                            if item['stream'] == self.stream), None)
        self._install_frontier(frontier, expected,
            prefix_through=certificate['through_route'] if certificate is not None else 0)

    def set_completed_frontier(self, projected_coverage):
        """Fix streams read by 11 from the original authenticated completion.

        The original saver calls project_completed_streams outside the capture
        lock. This input is that checked projection, not logical output numbers
        fabricated for a finished producer. No I/O or business callback runs in
        this method. Finite manifest positions use their independent variant.
        """
        self._admit_metadata_copy(projected_coverage)
        from .completion_coverage import decode_completion_coverage
        coverage = decode_completion_coverage(projected_coverage, bounds=self._bounds)
        matches = [item for item in coverage['outputs'] if item['stream'] == self.stream]
        if len(matches) != 1 or matches[0]['coverage']['kind'] != 'edge':
            _fail('FENCED', 'completed gap frontier lacks its exact incremental stream')
        # Normalize/freeze using 16's same bounded closed stream/range values.
        selected = contract.decode_checkpoint_coverage(matches[0]['coverage'], bounds=self._bounds)
        certificate = next((item for item in coverage['prefix']['outputs'] if item['stream'] == self.stream), None)
        if selected['through_route'] != (certificate['through_route'] if certificate is not None else 0):
            _fail('FENCED', 'completed frontier changes its original prefix')
        fixed = ('completion', selected, None if certificate is None else contract.decode_checkpoint_prefix(
            dict(inputs=[],outputs=[certificate],output_positions=[]), bounds=self._bounds))
        self._install_frontier(fixed, {block['delivery_id']: thaw_json(block) for block in selected['blocks']},
            prefix_through=certificate['through_route'] if certificate is not None else 0)

    def _install_frontier(self, frontier, expected, *, prefix_through):
        with self._lock:
            self._open()
            if self._selected is not None:
                for key, block in self._expected.items():
                    actual = expected.get(key)
                    if (actual is None or not contract.checkpoint_block_matches(actual, block)
                            or not contract.checkpoint_ranges_contain(actual['rows'], block['rows'])):
                        _fail('FENCED', 'selected fragment lies outside supplied original frontier')
                return
            for block in expected.values():
                block['rows'] = self._needed(block)
            expected = {key: block for key, block in expected.items() if block['rows']}
            if self._frontier is not None and self._frontier != frontier:
                _fail('FENCED', 'captured producer frontier cannot advance or be rebound')
            for key, entry in self._entries.items():
                block = entry.descriptor
                if key not in expected and block['last_route_sequence'] < prefix_through:
                    rows = self._needed(block)
                    if rows:
                        expected[key] = {**block, 'rows': rows}
            for key, (block, _) in self._saved.items():
                old = expected.get(key)
                if key in self._same_cut and old is None and block['last_route_sequence'] >= prefix_through:
                    _fail('FENCED', 'saved fragment lies outside original producer frontier')
                if old is not None and not contract.checkpoint_block_matches(old, block):
                    _fail('FENCED', 'frontier changes an original saved gap block')
                rows = self._needed(block)
                if old is not None:
                    if key in self._same_cut and not contract.checkpoint_ranges_contain(old['rows'], rows):
                        _fail('FENCED', 'saved fragment extends original producer frontier rows')
                    rows = contract.merge_checkpoint_ranges(list(old['rows']) + rows)
                if rows:
                    expected[key] = {**block, 'rows': rows}
            if (len(expected) > self._bounds.max_pending_events
                    or metadata_bytes(frontier) + metadata_bytes(expected) > self._bounds.max_control_bytes):
                _fail('CAPACITY_PENDING', 'combined producer frontier exceeds the original capture window')
            for key, entry in self._entries.items():
                if key in expected and not contract.checkpoint_block_matches(entry.descriptor, expected[key]):
                    _fail('FENCED', 'frontier differs from the actually received block')
            self._frontier, self._expected = frontier, expected
            self._prefix_through = prefix_through
            self._frontier_metadata = metadata_bytes(frontier) + metadata_bytes(expected)

    def _records(self, entry, store, frame_call):
        if entry.block.artifact is not None:
            ref = entry.block.artifact
            if ref.media_type != RECORD_FRAMES_MEDIA_TYPE:
                _fail('INVALID_CONTRACT', 'gap artifact is not original record frames')
            step = read_chunk_bytes(self._bounds)
            def chunks():
                source = iter(store.read(ref, max_bytes=ref.size_bytes, chunk_bytes=step))
                try:
                    while True:
                        frame_call(admit_workspace, step, self._bounds)
                        try:
                            chunk = next(source)
                        except StopIteration:
                            return
                        yield chunk
                        del chunk
                finally:
                    close = getattr(source, 'close', None)
                    if close is not None:
                        close()
            return iter_record_frames(chunks(), self._bounds, max_bytes=ref.size_bytes,
                                      max_rows=entry.block.row_count, frame_call=frame_call)
        return borrowed_records(entry.hold, row_count=entry.block.row_count,
                                bounds=self._bounds, frame_call=frame_call)

    def persist(self, *, store, owner, frame_call):
        """Save through the original P view and physical saver workspace.

        The view's ordinary staging settlement owns new material. This method
        never requests a general pin. The caller preserves the original
        capture/reader/physical owner until 13 adopts the candidate closure;
        a returned saver alone does not permit closing these holds.
        """
        if type(owner) is not str or not owner:
            _fail('INVALID_CONTRACT', 'gap saving requires original checkpoint owner')
        if not callable(frame_call):
            _fail('INVALID_CONTRACT', 'gap saving requires the existing physical workspace admission')
        with self._lock:
            self._open()
            if self._saving:
                _fail('CAPACITY_PENDING', 'original gap saver is still active')
            if self._owner is not None and self._owner != owner:
                _fail('FENCED', 'gap material cannot switch checkpoint owner')
            self._owner, self._saving = owner, True
            entries = tuple(entry for entry in self._entries.values() if not entry.materials)
        completed = 0
        try:
            for entry in entries:
                selected = self._needed(entry.descriptor)
                with self._lock:
                    if self._expected is not None:
                        expected = self._expected.get(entry.descriptor['delivery_id'])
                        selected = [] if expected is None else _intersection(selected, expected['rows'])
                    inherited = self._saved.get(entry.descriptor['delivery_id'])
                    if inherited is not None:
                        selected = _subtract(selected, inherited[0]['rows'])
                if not selected:
                    continue
                count, size, digest = 0, 0, hashlib.sha256()
                def frames():
                    nonlocal count, size
                    records = self._records(entry, store, frame_call)
                    try:
                        for index, record in enumerate(records):
                            count += 1
                            if any(start <= index < end for start, end in selected):
                                raw = frame_call(encode_frame, record, self._bounds)
                                size += len(raw)
                                if size + self._saved_bytes > self._bounds.max_spill_bytes:
                                    _fail('BUDGET_EXCEEDED', 'gap materials exceed the original spill bound')
                                digest.update(raw)
                                yield raw
                                del raw
                            del record
                        if count != entry.block.row_count:
                            _fail('CORRUPT_ARTIFACT', 'gap body row count differs from original transfer')
                    finally:
                        close = getattr(records, 'close', None)
                        if close is not None:
                            close()
                if entry.block.artifact is not None:
                    # Existing durable material already contains these original
                    # frame positions. Validate it once and transfer its hold;
                    # do not rewrite it merely to create a checkpoint wrapper.
                    records = self._records(entry, store, frame_call)
                    try:
                        count = sum(1 for _ in records)
                    finally:
                        close = getattr(records, 'close', None)
                        if close is not None:
                            close()
                    if count != entry.block.row_count:
                        _fail('CORRUPT_ARTIFACT', 'gap body row count differs from original transfer')
                    ref = entry.block.artifact
                else:
                    ref = store.put(frames(), max_bytes=self._bounds.max_spill_bytes - self._saved_bytes,
                                    media_type=RECORD_FRAMES_MEDIA_TYPE)
                    if (count != entry.block.row_count or type(ref) is not ArtifactRef or ref.size_bytes != size
                            or ref.digest != digest.hexdigest() or ref.media_type != RECORD_FRAMES_MEDIA_TYPE):
                        _fail('CORRUPT_ARTIFACT', 'gap store returned a mismatched saved body')
                materials, offset = [], 0
                for start, end in selected:
                    if entry.block.artifact is not None:
                        offset = start
                    materials.append(dict(kind='block', data_ref=asdict(ref), frame_start=offset,
                        frame_end=offset + end - start, delivery_id=entry.descriptor['delivery_id'],
                        block_id=entry.block.block_id, block_row_start=start))
                    offset += end - start
                with self._lock:
                    entry.materials = tuple(materials)
                    self._saved_bytes += size
                completed += 1
            return completed
        finally:
            with self._lock:
                self._saving = False

    def snapshot(self):
        """Return the existing durable Gap value only after its full fixed frontier."""
        with self._lock:
            self._open()
            if self._frontier is None or self._saving:
                _fail('CAPACITY_PENDING', 'gap frontier or actual saver completion is pending')
            if not self._expected:
                return None
            blocks, materials = [], []
            for key, block in self._expected.items():
                saved = self._saved.get(key)
                entry = self._entries.get(key)
                if entry is not None and entry.materials:
                    saved = _merge_saved_block(saved, ({**entry.descriptor, 'rows': self._needed(entry.descriptor)}, entry.materials))
                if saved is None and (entry is None or not entry.materials):
                    _fail('CAPACITY_PENDING', 'original producer frontier still has an unsaved gap')
                descriptor, available = saved if saved is not None else (entry.descriptor, entry.materials)
                if not contract.checkpoint_ranges_contain(descriptor['rows'], block['rows']):
                    _fail('CAPACITY_PENDING', 'gap capture has not adopted every selected original row')
                blocks.append(block)
                for material in available:
                    start = material['block_row_start']
                    end = start + material['frame_end'] - material['frame_start']
                    for left, right in _intersection([[start, end]], block['rows']):
                        materials.append({**material, 'frame_start': material['frame_start'] + left - start,
                            'frame_end': material['frame_start'] + right - start, 'block_row_start': left})
            gap = dict(stream=self.stream, downstream_boundary=self.downstream_boundary,
                coverage=dict(kind='edge', through_route=0, blocks=blocks),
                recovery=dict(kind='material', materials=materials))
            return contract.normalize_checkpoint_gap(gap, bounds=self._bounds)

    def close(self):
        """Release only this capture's holds, after its actual saver has returned."""
        with self._lock:
            if self._saving:
                _fail('CAPACITY_PENDING', 'cannot release a body while its gap saver is active')
            if self._closed:
                return
            self._closed = True
            self._capture_admission = None
            self._retained_metadata = self._frontier_metadata = 0
            self._frontier = self._expected = None
            self._selected = None
            self._saved = {}
            self._same_cut = {}
            self.stream = self._processed = self._pending = None
            entries, self._entries = tuple(self._entries.values()), {}
        for entry in entries:
            if entry.hold is not None:
                entry.hold.close()
