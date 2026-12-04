"""Complete required coverage of one original business capture, without ACKs."""
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError


def require_adopted_coverage(required, adopted, *, bounds):
    """Require actual saved/adopted fragments to cover the exact required rows.

    The caller authenticates each original saver and adoption event. This pure
    union uses 16's original block coordinates and 11's range selection; it
    neither treats registration as saving nor infers absent future ranges.
    """
    from demiflow.execution.contracts.local_boundary import (
        checkpoint_block_matches, checkpoint_coverages_intersect,
        decode_checkpoint_coverage, merge_checkpoint_ranges)
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.exchange.gap_capture import select_gap_coverage
    admit_workspace(4 * owned_control_memory((required, adopted), maximum=bounds.max_resident_bytes), bounds)
    empty = dict(kind='edge', through_route=0, blocks=[])
    combined = empty
    blocks = {}
    for fragment in adopted:
        if (fragment['through_route'] or select_gap_coverage(fragment, required=required,
                processed=empty, pending=empty, bounds=bounds) != fragment):
            raise DataflowError('FENCED', 'Adopted gap exceeds its original complete required coverage')
        if checkpoint_coverages_intersect(combined, fragment, bounds=bounds):
            raise DataflowError('FENCED', 'Adopted savers repeat the same original range')
        for block in fragment['blocks']:
            previous = blocks.get(block['delivery_id'])
            if previous is not None and not checkpoint_block_matches(previous, block):
                raise DataflowError('FENCED', 'Adopted gap changes original block coordinates')
            blocks[block['delivery_id']] = dict(thaw_json(block), rows=merge_checkpoint_ranges(
                [*(previous['rows'] if previous is not None else ()), *block['rows']]))
        combined = decode_checkpoint_coverage(dict(kind='edge', through_route=0,
            blocks=sorted(blocks.values(), key=lambda item:item['first_route_sequence'])), bounds=bounds)
    missing = select_gap_coverage(required, required=required, processed=combined, pending=empty, bounds=bounds)
    if missing['blocks']:
        raise DataflowError('CAPACITY_PENDING', 'Saved and adopted gaps do not yet cover the fixed required input')
    return combined
