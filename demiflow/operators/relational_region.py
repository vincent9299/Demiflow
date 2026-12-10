"""Relational region implementation."""
from __future__ import annotations

from dataclasses import dataclass
import struct
from demiflow.operators.join_spool import JoinSpool, SPOOL_HEADER, RECORD_ID_BYTES, NO_OFFSET
from demiflow.operators.relational import hash_join_pairs, merge_join_rows
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import row_bytes as _row_bytes

_REF = struct.Struct('!qqIQ')


@dataclass(frozen=True)
class RowReference:
    offset: int
    header: tuple

class RegionSpool(JoinSpool):
    def __init__(self, file, *, configurations, counters, hydrate_record, reference_id, **bindings):
        super().__init__(file, **bindings)
        self.configurations, self.counters = configurations, counters
        self.hydrate_record, self.reference_id = hydrate_record, reference_id
        self.max_row_bytes = bindings['max_row_bytes']
        # No second independently sized hash cache. Only one hash join probe is
        # live; this bounded index shares the explicitly admitted region grant.
        self.index_limit = max(1, bindings['max_row_bytes'] // 4)

    def append(self, record, fields, **filters):
        entry = super().append(record, fields, **filters)
        self.counters['leaf_key_rows'] += 1
        if entry is not None:
            self.counters['leaf_payload_bytes'] += self.header(entry[0])[3]
        return entry

    def record(self, offset, header):
        return RowReference(offset, header)

    def hydrate(self, ref):
        return self.hydrate_with_schema(ref)[0]

    def hydrate_with_schema(self, ref, depth=0):
        row, schema, _ = self.hydrate_with_materials(ref, depth)
        return row, schema

    def hydrate_with_materials(self, ref, depth=0):
        """Follow the same bounded ancestry, preserving each original leaf's dependencies."""
        from demiflow.execution.kernels.materials import collect_material_dependencies
        if depth > 2:
            raise DataflowError('CORRUPT_ARTIFACT', 'region reference exceeds sealed join depth')
        start = ref.offset + SPOOL_HEADER.size + RECORD_ID_BYTES + ref.header[2]
        tag = self.file.read_at(start, 1)
        if tag != b'@':
            record = super().record(ref.offset, ref.header)
            row, schema = self.hydrate_record(record)
            return row, schema, record.material_refs
        if ref.header[3] != 1 + _REF.size:
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid region reference frame')
        left, right, index, size = _REF.unpack(self.file.read_at(start + 1, _REF.size))
        if not 0 <= left < ref.offset or right != NO_OFFSET and not 0 <= right < ref.offset or index >= len(self.configurations):
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid region reference ancestry')
        lrow, schema, materials = self.hydrate_with_materials(RowReference(left, self.header(left)), depth + 1)
        configuration = self.configurations[index]
        if right == NO_OFFSET:
            return lrow, schema if configuration.get('how', 'inner') in ('semi', 'anti') else None, materials
        rrow, _, right_materials = self.hydrate_with_materials(RowReference(right, self.header(right)), depth + 1)
        return merge_join_rows(lrow, rrow, tuple(configuration['on']),
                          tuple(configuration.get('right_on') or configuration['on']),
                          configuration.get('suffix', '_right')), None, collect_material_dependencies((materials, right_materials))

    def append_reference(self, left, right, *, index, sequence, admit_size):
        configuration = self.configurations[index]
        # Preserve validation at the original logical output boundary. This
        # bounded transient size encoding is counted separately; no encoded
        # intermediate payload is retained or sent through another finite port.
        from demiflow.execution.kernels.materials import collect_material_dependencies
        lrow, _, left_materials = self.hydrate_with_materials(left)
        if right is None:
            row = lrow
        else:
            rrow, _, right_materials = self.hydrate_with_materials(right)
            collect_material_dependencies((left_materials, right_materials))
            row = merge_join_rows(lrow, rrow, tuple(configuration['on']),
                             tuple(configuration.get('right_on') or configuration['on']),
                             configuration.get('suffix', '_right'))
        size = _row_bytes(row, max_bytes=self.max_row_bytes)
        del row, lrow
        if right is not None:
            del rrow
        admit_size(size)
        self.counters['intermediate_validation_bytes'] += size
        key = self.key(left.offset, left.header)
        hashed = left.header[1]  # Inherit the exact original key partition.
        doc = b'@' + _REF.pack(left.offset, right.offset if right is not None else NO_OFFSET, index, size)
        record_id = self.reference_id(index, sequence)
        fields = (NO_OFFSET, hashed, len(key), len(doc), sequence)
        raw = SPOOL_HEADER.pack(*fields) + record_id.encode('ascii') + key + doc
        offset = self.file.append(raw)
        self.counters['intermediate_reference_bytes'] += len(raw)
        return RowReference(offset, fields)

def select_offsets(arena, relations, configurations, *, occurrences, check_stop, counters):
    """Match existing key tokens and offsets in stable partition and input order."""
    from demiflow.execution.contracts.relational_region import OFFSET_WINDOW

    first, second = occurrences
    a, b, c = relations[(first, 'left')], relations[(first, 'right')], relations[(second, 'right')]
    kinds = tuple(configuration.get('how', 'inner') for configuration in configurations)
    # Same digest bucket is necessary for a match. This conservative bound
    # covers the complete un-limited joins *and* ordering, including nulls
    # and left preservation. A single hot key also stays bounded.
    upper = 0
    for ai, bi, ci in zip(a, b, c):
        middle = ai.count * max(bi.count, int(kinds[0] == 'left'))
        upper += middle + middle * max(ci.count, int(kinds[1] == 'left'))
    if not 0 < upper <= OFFSET_WINDOW // 2048:
        return None
    probes, build, leaf_refs, retained = [], [{}, {}], {}, 0
    for side, chains in enumerate((a, b, c)):
        for chain in chains:
            index_bytes = 0
            for offset, header in arena.entries(chain):
                check_stop()
                size = header[2]
                # Same-partition traversal order as the bounded hash path.
                # A hash partition that would split must keep its own order.
                if size and side:
                    index_bytes += 512 + size
                    if index_bytes > arena.index_limit:
                        return None
                # Bound headers, keys, indexes, and the retained offset lists.
                retained += 768 + 4 * size
                if retained > OFFSET_WINDOW // 8:
                    return None
                key = arena.key(offset, header) if size else None
                leaf_refs[offset] = RowReference(offset, header)
                if not side:
                    probes.append((key, offset))
                elif key is not None:
                    build[side - 1].setdefault(key, []).append(offset)

    pairs = []
    for key, left in probes:
        check_stop()
        middle = build[0].get(key) or ((None,) if kinds[0] == 'left' else ())
        last = build[1].get(key) or ((None,) if kinds[1] == 'left' else ())
        for right in middle:
            check_stop()
            pairs.append((0, left, right, None))
            for third in last:
                check_stop()
                pairs.append((1, left, right, third))
    counters['native_offset_regions'] += 1
    counters['native_offset_inputs'] += len(leaf_refs)
    counters['native_offset_pairs'] += len(pairs)
    return pairs, leaf_refs

def matching_references(arena, left, right, configuration, native, intermediates, index):
    if native is None:
        from itertools import zip_longest
        missing = object()
        for lpart, rpart in zip_longest(left, right, fillvalue=missing):
            if lpart is missing or rpart is missing:
                from demiflow.execution.contracts.dataflow_errors import DataflowError
                raise DataflowError('INVALID_CONTRACT', 'Paired relation partitions have different lengths')
            yield from hash_join_pairs(arena, lpart, rpart, how=configuration.get('how', 'inner'))
        return
    # Validate every logical intermediate under its original row and output
    # constraints, including rows the final join later discards.
    pairs, leaf_refs = native
    for phase, ao, bo, co in pairs:
        if phase != index:
            continue
        if index == 0:
            yield leaf_refs[ao], None if bo is None else leaf_refs[bo]
        else:
            yield intermediates[(ao, bo)], None if co is None else leaf_refs[co]
