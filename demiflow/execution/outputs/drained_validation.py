"""Compare compressed output with the original authenticated current work roots.

13 owns membership and confirmed-prefix qualification. This module only verifies
12's manifests and actual row ranges; counts never establish material equality.
"""
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.reading import read_sink_json
from .manifests import MANIFEST_MEDIA, validate_work_manifest, validate_combined_manifest
from .ranges import verify_prefix, verify_range


def confirmed_start(value, ref, *, store, bounds):
    """Read one 13-authenticated old root and prove its immutable work prefix."""
    if ref is None:
        return 0
    old = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
    if any(old.get(key) != value[key] for key in ('schema', 'action_id', 'sink_id', 'work_id',
                                                'stage_id', 'partition_id', 'chunk')):
        raise DataflowError('FENCED', 'Confirmed output changed its original work identity')
    if (len(old['partitions']) != len(value['partitions'])
            or old['rows'] != sum(part['rows'] for part in old['partitions'])):
        raise DataflowError('FENCED', 'Confirmed output changed its original partition extent')
    for before, after in zip(old['partitions'], value['partitions']):
        if before['partition_id'] != after['partition_id'] or before['block_partition'] != after['block_partition']:
            raise DataflowError('FENCED', 'Confirmed output changed its original partition layout')
        verify_prefix(before, after, store=store, bounds=bounds, schema_ref=value['schema_ref'])
    return old['rows']


def verify(output, facts, *, confirmed_work, store, bounds, action_id, terminal_prefix=None):
    """Verify exact new work ranges, or recheck the ACKed image's actual suffix.

    ``confirmed_work=None`` is reserved for 13's already authenticated complete
    recovery carrier. It proves only that the saved delta is an actual suffix of
    this current window; the original journal ACK remains the confirmation.

    A terminal-satisfied output is instead the actually accepted prefix after
    the old confirmed prefix. Its caller must authenticate that terminal stop
    and supply the original prefix roots; a current work suffix cannot stand
    in for those roots on recovery.
    """
    terminal = output.completion == 'terminal_satisfied'
    if terminal and confirmed_work is None:
        raise DataflowError('FENCED', 'Terminal output requires its authenticated original prefix roots')
    ranges = None
    if terminal_prefix is not None:
        from dataclasses import asdict
        # The saved proof is re-checked against the actual material: the same
        # proof the output carries, the same roots, and below, the same ranges.
        if not terminal or getattr(output, 'terminal_prefix', None) != terminal_prefix:
            raise DataflowError('FENCED', 'Terminal prefix differs from the proof its output carries')
        if ({key: dict(value) for key, value in terminal_prefix['confirmed_work'].items()}
                != {key: asdict(ref) for key, ref in confirmed_work.items()}):
            raise DataflowError('FENCED', 'Terminal prefix and authenticated prefix roots differ')
        ranges = {item['work_id']: item for item in terminal_prefix['ranges']}
        if set(ranges) != {work.work_id for work, _ in facts}:
            raise DataflowError('FENCED', 'Terminal prefix and authenticated work membership differ')
        if output.row_count != sum(item['end'] - item['start'] for item in ranges.values()):
            raise DataflowError('FENCED', 'Terminal output rows differ from the sum of its original member ranges')
        if terminal_prefix['schema'] == 'demiflow.terminal_prefix.v2':
            # Each member's saved proof must be the authenticated work and the
            # very current-format root whose material is read below.
            proofs = terminal_prefix['member_proofs']
            for work, ref in facts:
                member = proofs[work.work_id]['work']['payload']
                if (ref.media_type != MANIFEST_MEDIA or asdict(ref) != dict(ranges[work.work_id]['data_ref'])
                        or (member['work_id'], member['stage_id'], member['partition_id'])
                        != (work.work_id, work.stage_id, work.partition_id)):
                    raise DataflowError('FENCED', 'Terminal member proof differs from its authenticated output root')
    refs = tuple(ref for _, ref in facts)
    old = () if confirmed_work is None else tuple(confirmed_work.values())
    if sum(ref.size_bytes for ref in set((*refs, *old, output.data_ref))) > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Drained work manifests exceed the original control window')
    value = read_sink_json(store, output.data_ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
    validate_combined_manifest(value, action_id=action_id, sink_id=output.sink_id, bounds=bounds, kind='delta')
    if (value['total_rows'], value['total_bytes']) != (output.row_count, output.encoded_bytes):
        raise DataflowError('FENCED', 'Drained output changed its actual original extent')
    if (len(value['partitions']) != 1 or any(part['frontier'] !=
            dict(work_id=None, stage_id=None, chunk=None) for part in value['partitions'])):
        raise DataflowError('FENCED', 'Drained output requires its original contiguous logical partition')
    current = []
    for work, ref in facts:
        manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
        validate_work_manifest(manifest, action_id=action_id, sink_id=output.sink_id,
                               expected_work=work, bounds=bounds)
        if len(manifest['partitions']) != 1:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Drained work needs a contiguous logical partition')
        current.append((work, manifest))
    skip = sum(manifest['rows'] for _, manifest in current) - output.row_count
    if skip < 0:
        raise DataflowError('FENCED', 'Drained output exceeds its authenticated completed work')
    part, = value['partitions']
    offset, seen_new = 0, False
    for work, manifest in current:
        start = (min(skip, manifest['rows']) if confirmed_work is None else
                 confirmed_start(manifest, confirmed_work.get(work.work_id), store=store, bounds=bounds))
        skip -= start
        if seen_new and start:
            raise DataflowError('FENCED', 'Confirmed output creates a hole inside the drained window')
        seen_new |= start < manifest['rows']
        original, = manifest['partitions']
        if original['partition_id'] != part['partition_id']:
            raise DataflowError('FENCED', 'Drained output changed its original logical partition')
        end = min(manifest['rows'], start + output.row_count - offset) if terminal else manifest['rows']
        if ranges is not None:
            item = ranges[work.work_id]
            if (item['start'], item['end'], item['total_rows']) != (start, end, manifest['rows']):
                raise DataflowError('FENCED', 'Terminal prefix range differs from the actual saved material')
        verify_range(part, original, start=offset, original_start=start, original_end=end,
                     store=store, bounds=bounds, schema_ref=value['schema_ref'])
        offset += end - start
    if (not terminal and skip) or offset != output.row_count:
        raise DataflowError('FENCED', 'Drained output omits or duplicates its authenticated new range')
    return frozenset(work.work_id for work, _ in facts)
