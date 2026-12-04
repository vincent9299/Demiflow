"""Compact the terminal's actually accepted window into the original cut roots."""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import ArtifactRef, DrainedDomainOutput
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.storage.segments import SegmentForest
from .manifests import COMBINED_SCHEMA, MANIFEST_MEDIA, WORK_SCHEMA, validate_combined_manifest
from .ranges import append_range


def read_output(output, *, store, bounds, sink_id):
    from demiflow.execution.storage.reading import read_sink_json
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key
    if type(output) is not DrainedDomainOutput or output.sink_id != sink_id:
        raise DataflowError('FENCED', 'Drained output must name the authenticated original sink')
    context = store.checkpoint_context()
    if context['driver_cut_key'] != checkpoint_storage_key(context['action_id'], output.cut_id):
        raise DataflowError('FENCED', 'Drained output belongs to a different original cut')
    value = read_sink_json(store, output.data_ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
    validate_combined_manifest(value, action_id=context['action_id'], sink_id=sink_id, bounds=bounds, kind='delta')
    if (value['total_rows'] != output.row_count or value['total_bytes'] != output.encoded_bytes
            or any(part['frontier'] != dict(work_id=None, stage_id=None, chunk=None) for part in value['partitions'])):
        raise DataflowError('FENCED', 'Drained output differs from its original compressed range descriptor')
    return value


def metadata(subscription, extra=()):
    from demiflow.execution.contracts.record_codec import metadata_bytes
    prepared = tuple((key, pending['coverage'], vars(pending['output']), pending.get('confirmed_work', {}))
        for key, pending in subscription._prepared_outputs.items())
    return metadata_bytes((subscription._accepted_outputs, prepared,
                           subscription._publication, subscription._replay_work, extra))


def admit(subscription, extra=()):
    size = metadata(subscription, extra)
    if size > min(subscription._bounds.max_control_bytes, subscription._bounds.max_state_bytes,
                  subscription._bounds.max_resident_bytes // 8):
        raise DataflowError('BUDGET_EXCEEDED', 'Accepted output roots exceed their original terminal window')
    return size


def prepare(subscription, *, domain_id, sink_id, start_cursors, end_cursors, completion, cut_id, confirmed_work=None):
    confirmed_work = {} if confirmed_work is None else confirmed_work
    if len(confirmed_work) > subscription._bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Confirmed output roots exceed the original work window')
    admit(subscription, confirmed_work)
    key = (cut_id, domain_id, sink_id)
    pending = subscription._prepared_outputs.get(key)
    if pending is not None:
        output = pending['output']
        if (dict(output.start_cursors) != dict(start_cursors) or dict(output.end_cursors) != dict(end_cursors)
                or output.completion != completion or pending.get('confirmed_work', {}) != confirmed_work):
            raise DataflowError('FENCED', 'Prepared output range cannot change inside its original cut')
        return output
    entries = list(subscription._accepted_outputs)
    if subscription._publication is not None:
        entries.append(subscription._publication)
    selected = []
    for entry in entries:
        value = entry.get('manifest')
        if (value is not None and value['schema'] == WORK_SCHEMA and value['sink_id'] == sink_id
                and value['chunk']['domain_id'] == domain_id):
            if entry['consumed'] != entry['total'] or not entry['eof']:
                if completion != 'terminal_satisfied':
                    raise DataflowError('CAPACITY_PENDING', 'Only a truly drained domain can compact its output')
            from .drained_validation import confirmed_start
            start = max(entry['range_start'], confirmed_start(value, confirmed_work.get(entry['work_id']),
                store=subscription._store, bounds=subscription._bounds))
            if start > entry['consumed']:
                raise DataflowError('CAPACITY_PENDING', 'Confirmed output is not yet actually consumed')
            selected.append((entry, start, entry['consumed']))
    if not selected:
        raise DataflowError('INVALID_CONTRACT', 'Drained output has no original accepted terminal range')
    if not set(confirmed_work) <= {entry['work_id'] for entry, _, _ in selected}:
        raise DataflowError('FENCED', 'Confirmed output names work outside the actual terminal window')
    bounds = subscription._bounds
    action_id = selected[0][0]['manifest']['action_id']
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key
    store = subscription._store.for_checkpoint(checkpoint_storage_key(action_id, cut_id))
    context = store.checkpoint_context()
    if context['action_id'] != action_id:
        raise DataflowError('FENCED', 'Drained output belongs to another original action')
    forests, descriptors = {}, {}
    from .output_schema import OutputFormat
    output_format = OutputFormat(store, bounds)
    coverage = []
    for entry, start, end in selected:
        value = entry['manifest']
        if value['action_id'] != action_id:
            raise DataflowError('FENCED', 'Accepted terminal range changed its action')
        output_format.add(value)
        offset = 0
        for part in value['partitions']:
            pid = part['partition_id']
            if pid not in forests:
                if len(forests) >= bounds.max_partitions:
                    raise DataflowError('BUDGET_EXCEEDED', 'Drained output exceeds its logical partition bound')
                forests[pid] = SegmentForest(store, bounds)
                descriptors[pid] = dict(part, frontier=dict(work_id=None, stage_id=None, chunk=None))
            elif descriptors[pid]['block_partition'] != part['block_partition']:
                raise DataflowError('FENCED', 'Drained output changed its original logical block layout')
            lo, hi = max(0, start-offset), min(part['rows'], max(0, end-offset))
            if lo <= hi:
                append_range(forests[pid], part, start=lo, end=hi, store=store, bounds=bounds,
                             schema_ref=value['schema_ref'])
            offset += part['rows']
        coverage.append((entry['work_id'], entry['range_start'], end))
    parts = [dict(descriptors[pid], data_ref=asdict(forest.seal()), rows=forest.rows, bytes=forest.bytes)
             for pid, forest in forests.items()]
    value = dict(schema=COMBINED_SCHEMA, kind='delta', action_id=action_id, sink_id=sink_id,
        partitions=parts, total_rows=sum(part['rows'] for part in parts),
        total_bytes=sum(part['bytes'] for part in parts), **output_format.fields(), delta_ref=None, final=False)
    validate_combined_manifest(value, action_id=action_id, sink_id=sink_id, bounds=bounds, kind='delta')
    raw = document(value, bounds.max_control_bytes)
    root = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    output = DrainedDomainOutput('demiflow.drained_domain_output.v1', cut_id, domain_id, sink_id,
        start_cursors, end_cursors, root, value['total_rows'], value['total_bytes'], completion)
    # Count all passive fields before retaining a new pending range. Cursor maps
    # are frozen mappings; no user object or executable codec is involved.
    admit(subscription, (key, tuple(coverage), vars(output), confirmed_work))
    # The original cut owns this root; 13 adopts the same idempotent owner and
    # releases it using its ordinary pending/ACK lifecycle, never a new ledger.
    reply = store.retain_closure(root, owner=cut_id)
    if reply.present is not True or reply.charged_bytes:
        raise DataflowError('UNKNOWN_EFFECT', 'Drained output original material closure is not fully held')
    held = dict(output=output, coverage=tuple(coverage), confirmed_work=dict(confirmed_work))
    subscription._prepared_outputs[key] = held
    return output


def acknowledge(subscription, output):
    """Forget only the consumed window that 03 says the original 13 has ACKed."""
    key = output.cut_id, output.domain_id, output.sink_id
    pending = subscription._prepared_outputs.get(key)
    if pending is None or pending['output'] != output:
        raise DataflowError('FENCED', 'Terminal output acknowledgement differs from its prepared cut range')
    entries = {entry['work_id']: entry for entry in subscription._accepted_outputs}
    if subscription._publication is not None:
        entries[subscription._publication['work_id']] = subscription._publication
    for work_id, start, end in pending['coverage']:
        entry = entries.get(work_id)
        if entry is None or entry['range_start'] != start or entry['consumed'] < end:
            raise DataflowError('FENCED', 'Acknowledged terminal output is outside its retained consumed prefix')
    for work_id, _, end in pending['coverage']:
        entries[work_id]['range_start'] = end
    subscription._accepted_outputs[:] = [entry for entry in subscription._accepted_outputs
                                         if entry['range_start'] < entry['total']]
    del subscription._prepared_outputs[key]
