"""Combine authenticated work outputs with the one previously ACKed publication.

13 supplies membership/order and ACK qualification. 12 validates and combines
original output ranges. This code never creates work, checkpoints or receipts.
"""
from dataclasses import asdict
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.storage.reading import read_sink_json
from demiflow.execution.storage.segments import SegmentForest
from .manifests import (
    WORK_SCHEMA, COMBINED_SCHEMA, MANIFEST_MEDIA, PUBLICATION_MEDIA,
    validate_work_manifest, validate_combined_manifest, validate_publication, _bounded,
)
from .ranges import append_range, range_part, verify_prefix, verify_range


def _fail(message):
    raise DataflowError('INVALID_CONTRACT', message)


def _frontier(value):
    return {key: value[key] for key in ('work_id', 'stage_id', 'chunk')}


def _successor(previous, current):
    before, after = previous['chunk'], current['chunk']
    if before is None or after is None or before['domain_id'] != after['domain_id']:
        _fail('Output chunk changed its original logical domain')
    old = before['split_ordinal'], before['chunk_ordinal']
    new = after['split_ordinal'], after['chunk_ordinal']
    if new not in ((old[0], old[1] + 1), (old[0] + 1, 0)):
        _fail('Output chunk is overlapping, out of order or missing its predecessor')
    if previous['stage_id'] != current['stage_id']:
        _fail('Output logical partition changed its original terminal stage')


def combine_prepared_sinks(refs, *, sink_id, store, bounds, expected_work,
                           confirmed_prefix, drained_outputs=(), confirmed_work_outputs=None):
    if not isinstance(expected_work, Mapping) or any(type(work) is not PartitionWork
            or key != work.work_id for key, work in expected_work.items()):
        _fail('Output combination requires the original authenticated work mapping')
    if type(refs) is not tuple or type(drained_outputs) is not tuple:
        _fail('Output inputs must be frozen bounded collections')
    if any(type(ref) is not ArtifactRef for ref in refs):
        _fail('Output preparation must be an original ArtifactRef')
    if len(expected_work) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Output work set exceeds its original pending window')
    confirmed_work_outputs = {} if confirmed_work_outputs is None else confirmed_work_outputs
    if (not isinstance(confirmed_work_outputs, Mapping)
            or len(confirmed_work_outputs) > bounds.max_pending_events
            or any(key not in expected_work or type(ref) is not ArtifactRef
                   or ref.media_type != MANIFEST_MEDIA
                   for key, ref in confirmed_work_outputs.items())):
        _fail('Confirmed work outputs require the original finite work-to-manifest mapping')
    _bounded([asdict(ref) for ref in refs], bounds)
    if sum(ref.size_bytes for ref in set(refs) | set(confirmed_work_outputs.values())) > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Current output work manifests exceed their control carrier')
    selected, action_id = {}, None
    drained, domains = [], set()
    from .drained import read_output
    for output in drained_outputs:
        value = read_output(output, store=store, bounds=bounds, sink_id=sink_id)
        key = output.cut_id, output.domain_id, output.sink_id
        if key in domains or len(domains) >= bounds.max_partitions:
            _fail('Drained output repeats or exceeds its original domain membership')
        domains.add(key)
        drained.append(value)
        action_id = value['action_id'] if action_id is None else action_id
        if value['action_id'] != action_id:
            _fail('Drained output changed its original action')
    for ref in refs:
        value = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
        if type(value) is not dict or value.get('schema') != WORK_SCHEMA:
            _fail('New output combination requires a v4 work manifest')
        work = expected_work.get(value.get('work_id'))
        if work is None:
            _fail('Output contains a work absent from the authenticated preparation set')
        if action_id is None:
            action_id = value.get('action_id')
        validate_work_manifest(value, action_id=action_id, sink_id=sink_id, expected_work=work, bounds=bounds)
        prior = selected.get(work.work_id)
        if prior is not None and prior[0] != ref:
            _fail('One output work has conflicting immutable manifests')
        selected[work.work_id] = (ref, value)
    if set(selected) != set(expected_work):
        _fail('Output preparations do not exactly cover the authenticated work set, including empty work')
    previous = None
    if confirmed_prefix is not None:
        publication = read_sink_json(store, confirmed_prefix, max_bytes=bounds.max_control_bytes,
                                     media_type=PUBLICATION_MEDIA)
        if action_id is None and type(publication) is dict and type(publication.get('manifest')) is dict:
            action_id = publication['manifest'].get('action_id')
        validate_publication(publication, action_id=action_id, sink_id=sink_id, bounds=bounds)
        previous = publication['manifest']
    if action_id is None:
        _fail('An output cut needs an authenticated work or an explicitly confirmed prefix')
    parts = {} if previous is None else {part['partition_id']: dict(part) for part in previous['partitions']}
    deltas, forests, delta_forests = {}, {}, {}
    from .output_schema import OutputFormat
    output_format = OutputFormat(store, bounds)
    format_of = output_format.add

    if previous is not None:
        format_of(previous)
    # Iteration order is the sealed ordinal projection supplied by 13. It is
    # deliberately independent of completion order and partition hash strings.
    for work_id in expected_work:
        value = selected[work_id][1]
        format_of(value)
        frontier = _frontier(value)
        confirmed = None
        entries = value['partitions']
        if value['chunk'] is not None and any(part['frontier'] == frontier for part in parts.values()):
            ref = confirmed_work_outputs.get(work_id)
            if ref is None:
                _fail('Output chunk is overlapping without its original confirmed work manifest')
            # Only 13 supplies this original ACK-qualified root. Cumulative
            # rows/delta roots cannot locate a work spanning partial ACKs.
            confirmed = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes,
                                       media_type=MANIFEST_MEDIA)
            validate_work_manifest(confirmed, action_id=action_id, sink_id=sink_id,
                                   expected_work=expected_work[work_id], bounds=bounds)
            format_of(confirmed)
            if not {part['partition_id'] for part in confirmed['partitions']} <= {
                    part['partition_id'] for part in entries}:
                _fail('Confirmed chunk snapshot omitted an original logical partition')
        if all(part['block_partition'] is not None for part in entries):
            entries = sorted(entries, key=lambda part: part['block_partition']['index'])
        for item in entries:
            pid = item['partition_id']
            old = parts.get(pid)
            if old is not None and old['block_partition'] != item['block_partition']:
                _fail('Output logical block layout changed within the original action')
            if value['chunk'] is None:
                if pid in deltas:
                    _fail('Multiple whole works claim one logical output partition')
                if old is not None:
                    if old['frontier'] != frontier:
                        _fail('Whole output snapshot belongs to a different original work')
                    verify_prefix(old, item, store=store, bounds=bounds, schema_ref=value['schema_ref'])
                start = 0 if old is None else old['rows']
                delta = range_part(item, start=start, end=item['rows'], store=store,
                                   bounds=bounds, schema_ref=value['schema_ref'])
                parts[pid] = dict(item, frontier=frontier)
                deltas[pid] = dict(delta, frontier=frontier)
            else:
                start = 0
                if old is not None:
                    if old['frontier'] == frontier:
                        original = next((part for part in confirmed['partitions']
                                         if part['partition_id'] == pid), None)
                        if original is None or original['rows'] > old['rows']:
                            _fail('Confirmed work has no original range in the cumulative tail')
                        if original['rows'] > item['rows']:
                            _fail('Confirmed chunk continuation cannot shrink its original prefix')
                        from demiflow.execution.contracts.record_codec import metadata_bytes
                        retained = metadata_bytes((previous, selected, confirmed, parts, deltas))
                        verify_range(old, original, start=old['rows'] - original['rows'],
                                     store=store, bounds=bounds, schema_ref=value['schema_ref'], retained=retained)
                        verify_range(item, original, start=0, store=store, bounds=bounds,
                                     schema_ref=value['schema_ref'], retained=retained)
                        # An unchanged authenticated snapshot contributes an
                        # empty delta; completion remains solely a 13 fact.
                        start = original['rows']
                    elif old['frontier']['work_id'] is not None:
                        _successor(old['frontier'], frontier)
                    # A compressed prefix carries no made-up last work.
                    # 13 already authenticated its source range and successor.
                elif value['chunk']['split_ordinal'] != 0 or value['chunk']['chunk_ordinal'] != 0:
                    _fail('Output begins after an unconfirmed missing chunk')
                cumulative = forests.get(pid)
                if cumulative is None:
                    cumulative = forests[pid] = SegmentForest(store, bounds)
                    if old is not None:
                        cumulative.restore(ArtifactRef(**old['data_ref']), rows=old['rows'], size=old['bytes'])
                delta = delta_forests.setdefault(pid, SegmentForest(store, bounds))
                # Verify and append current leaves once. The second forest
                # receives their original data refs, not a new payload copy.
                start_rows = cumulative.rows
                append_range(cumulative, item, start=start, end=item['rows'], store=store,
                             bounds=bounds, schema_ref=value['schema_ref'])
                if cumulative.rows - start_rows != item['rows'] - start:
                    _fail('Chunk did not append its actual output range')
                append_range(delta, item, start=start, end=item['rows'], store=store,
                             bounds=bounds, schema_ref=value['schema_ref'])
                parts[pid] = dict(item, frontier=frontier, rows=cumulative.rows, bytes=cumulative.bytes)
                deltas[pid] = dict(item, frontier=frontier, rows=delta.rows, bytes=delta.bytes)
            if len(parts) > bounds.max_partitions:
                raise DataflowError('BUDGET_EXCEEDED', 'Output exceeds its original logical partition bound')
    for value in drained:
        format_of(value)
        for item in value['partitions']:
            pid = item['partition_id']
            if pid in deltas:
                _fail('Drained output overlaps this cut\'s ordinary or compressed contribution')
            old = parts.get(pid)
            if old is not None and old['block_partition'] != item['block_partition']:
                _fail('Drained output changed its logical block layout')
            cumulative = forests[pid] = SegmentForest(store, bounds)
            if old is not None:
                cumulative.restore(ArtifactRef(**old['data_ref']), rows=old['rows'], size=old['bytes'])
            delta = delta_forests[pid] = SegmentForest(store, bounds)
            append_range(cumulative, item, start=0, end=item['rows'], store=store, bounds=bounds,
                         schema_ref=value['schema_ref'])
            append_range(delta, item, start=0, end=item['rows'], store=store, bounds=bounds,
                         schema_ref=value['schema_ref'])
            parts[pid] = dict(item, rows=cumulative.rows, bytes=cumulative.bytes)
            deltas[pid] = dict(item, rows=delta.rows, bytes=delta.bytes)
            if len(parts) > bounds.max_partitions:
                raise DataflowError('BUDGET_EXCEEDED', 'Drained output exceeds its logical partition bound')
    if not parts:
        _fail('Empty output still requires its original empty logical root')
    for pid, forest in forests.items():
        parts[pid]['data_ref'] = asdict(forest.seal())
        deltas[pid]['data_ref'] = asdict(delta_forests[pid].seal())
    # No-progress cuts still publish a genuine empty delta for every original
    # logical partition, without linking all older publications.
    for pid, part in parts.items():
        if pid not in deltas:
            empty = SegmentForest(store, bounds)
            deltas[pid] = dict(part, rows=0, bytes=0, data_ref=asdict(empty.seal()))

    output_fields = output_format.fields()

    def combined(kind, values, delta_ref=None):
        return dict(schema=COMBINED_SCHEMA, kind=kind, action_id=action_id, sink_id=sink_id,
            partitions=values, total_rows=sum(part['rows'] for part in values),
            total_bytes=sum(part['bytes'] for part in values), **output_fields,
            delta_ref=delta_ref, final=False)

    delta = combined('delta', [deltas[pid] for pid in parts])
    validate_combined_manifest(delta, action_id=action_id, sink_id=sink_id, bounds=bounds)
    raw = document(delta, bounds.max_control_bytes)
    delta_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    result = combined('cumulative', list(parts.values()), asdict(delta_ref))
    return validate_combined_manifest(result, action_id=action_id, sink_id=sink_id, bounds=bounds)
