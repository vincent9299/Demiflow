"""Authorized unused finite tails remain distinct from processed ranges.

The work owner authenticates the original authorization. These helpers bind
its immutable digest to one original stream/manifest and a final real cursor;
they never authorize a stop, advance a cursor, release a body or invent EOF.
"""
from collections.abc import Mapping
from dataclasses import asdict

from ..contracts import local_boundary as contract
from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError


def _fail(message):
    raise DataflowError('FENCED', 'Finite unused tail: ' + message)


def authorization_for_tail(*, stream, manifest_ref, position, work_satisfactions, bounds):
    """Find the original physical stop digest covering this manifest and final cursor."""
    from ..contracts.work_satisfaction import freeze_work_satisfactions
    facts = freeze_work_satisfactions(work_satisfactions, bounds=bounds)
    for fact in facts:
        allowed = {(p['occurrence_id'], p['input_port']) for p in fact['affected_inputs']}
        for item in fact['boundary_frontier']['inputs']:
            coverage, port = item['coverage'], item['port']
            if (item['stream'] != stream or (port['occurrence_id'], port['input_port']) not in allowed
                    or coverage['kind'] != 'finite' or coverage['manifest_ref'] != manifest_ref):
                continue
            ranges = thaw_json(coverage['ranges'])
            end = ranges[0][1] if ranges else 0
            if ranges not in ([], [[0, end]]) or end > position:
                _fail('final cursor precedes the original authorized processed prefix')
            return fact['proof_digest']
    _fail('unread original input has no matching physical stop authorization')


def decode_unused_inputs(values, *, inputs, bounds):
    """Validate closed unused suffixes adjacent to their original processed prefixes."""
    if not isinstance(values, (tuple, list)) or len(values) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Unused finite inputs exceed original stream bounds')
    from ..contracts.record_codec import admit_workspace, metadata_structure_bound
    admit_workspace(4 * metadata_structure_bound((values, inputs)), bounds)
    original = {contract.checkpoint_stream_id(item['stream']): item for item in inputs}
    result, seen = [], set()
    from ..contracts.dataflow import _sha256
    for item in values:
        if not isinstance(item, Mapping) or set(item) != {'stream', 'coverage', 'proof_digest'}:
            _fail('unused evidence is not closed')
        stream = contract.decode_checkpoint_stream(item['stream'], bounds=bounds)
        coverage = contract.decode_checkpoint_coverage(item['coverage'], bounds=bounds)
        _sha256(item['proof_digest'], 'unused proof digest')
        key = contract.checkpoint_stream_id(stream)
        processed = original.get(key)
        if key in seen or processed is None or coverage['kind'] != 'finite' or processed['coverage']['kind'] != 'finite':
            _fail('unused evidence has no unique original finite input')
        seen.add(key)
        before, after = thaw_json(processed['coverage']['ranges']), thaw_json(coverage['ranges'])
        position = before[0][1] if before else 0
        if (before not in ([], [[0, position]]) or len(after) != 1 or after[0][0] != position
                or after[0][1] <= position or coverage['manifest_ref'] != processed['coverage']['manifest_ref']):
            _fail('processed prefix and unused tail do not partition one manifest')
        result.append(dict(stream=thaw_json(stream), coverage=thaw_json(coverage), proof_digest=item['proof_digest']))
    return sorted(result, key=lambda item: contract.checkpoint_stream_id(item['stream']))


def validate_finite_completed_input(item, *, unused_inputs, member, completion=None, work_satisfactions=(), bounds):
    """Validate a natural full input or a separately authorized unused suffix."""
    total = member.last_sequence + 1
    coverage = item['coverage']; full = [[0, total]] if total else []
    if coverage['manifest_ref'] != asdict(member.manifest_ref):
        _fail('completed input changes its original manifest')
    unused = [value for value in unused_inputs if value['stream'] == item['stream']]
    if not unused:
        if thaw_json(coverage['ranges']) != full:
            _fail('partial completion omits its original authorized unused tail')
        return total
    if len(unused) != 1:
        _fail('one input repeats its unused tail')
    tail = decode_unused_inputs(unused, inputs=(item,), bounds=bounds)[0]
    position, end = tail['coverage']['ranges'][0]
    if end != total:
        _fail('unused tail does not reach its original manifest end')
    if completion is not None:
        from ..contracts.work_satisfaction import validate_work_completion_satisfactions
        work_satisfactions = validate_work_completion_satisfactions(completion, completion.work_satisfactions, bounds=bounds)
        if completion.completion_reason != 'terminal_satisfied':
            _fail('unused input cannot become natural EOF')
    digest = authorization_for_tail(stream=item['stream'], manifest_ref=asdict(member.manifest_ref),
        position=position, work_satisfactions=work_satisfactions, bounds=bounds)
    if digest != tail['proof_digest']:
        _fail('unused tail changed its original authorization digest')
    return position
