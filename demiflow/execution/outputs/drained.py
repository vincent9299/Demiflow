"""Compact the terminal's actually accepted window into the original cut roots."""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import ArtifactRef, DrainedDomainOutput
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.storage.segments import SegmentForest
from .manifests import COMBINED_SCHEMA, MANIFEST_MEDIA, WORK_SCHEMA, validate_combined_manifest
from .ranges import append_range

# The frozen proof versions of 16's original terminal prefix. The second one
# adds one original member proof per range; the first keeps its old guarantee.
_PREFIX_SCHEMAS = ('demiflow.terminal_prefix.v1', 'demiflow.terminal_prefix.v2')
_MEMBER_PREFIX = 'demiflow.terminal_prefix.v2'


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


def _terminal_prefix(prefix, *, completion, cut_id, domain_id, sink_id, confirmed_work, bounds):
    """Freeze the qualified terminal prefix of a terminal-satisfied cut, or require none."""
    if completion != 'terminal_satisfied':
        if prefix is not None:
            raise DataflowError('INVALID_CONTRACT', 'Only a terminal-satisfied output carries a terminal prefix')
        return None
    if prefix is None:
        raise DataflowError('FENCED', 'Terminal-satisfied output requires its qualified original prefix')
    from dataclasses import asdict
    from demiflow.execution.contracts.terminal_prefix import freeze_terminal_prefix
    prefix = freeze_terminal_prefix(prefix, bounds=bounds)
    if (prefix['schema'] not in _PREFIX_SCHEMAS
            or (prefix['cut_id'], prefix['domain_id'], prefix['sink_id']) != (cut_id, domain_id, sink_id)):
        raise DataflowError('FENCED', 'Terminal prefix belongs to another cut, domain or sink')
    # The roots 13 authenticated from the previous ACK are the same ones this
    # preparation skips; neither side may substitute its own.
    if ({key: dict(value) for key, value in prefix['confirmed_work'].items()}
            != {key: asdict(ref) for key, ref in confirmed_work.items()}):
        raise DataflowError('FENCED', 'Terminal prefix and confirmed output roots differ')
    return prefix


def _check_terminal_ranges(prefix, selected):
    """The frozen driver facts must be exactly this terminal's accepted entries."""
    ranges = {item['work_id']: item for item in prefix['ranges']}
    chosen = set()
    for entry, start, end in selected:
        item = ranges.get(entry['work_id'])
        chunk = entry['manifest']['chunk']
        if (item is None or (item['start'], item['end'], item['total_rows']) != (start, end, entry['total'])
                or (item['split_ordinal'], item['chunk_ordinal']) != (chunk['split_ordinal'], chunk['chunk_ordinal'])):
            raise DataflowError('FENCED', 'Terminal prefix differs from the actually accepted output range')
        chosen.add(entry['work_id'])
    if any(item['start'] < item['end'] and work_id not in chosen for work_id, item in ranges.items()):
        raise DataflowError('FENCED', 'Terminal prefix names output this terminal did not accept')


def _check_terminal_members(prefix, selected, *, current, store, bounds):
    """Tie every original member proof to the output this terminal really holds.

    16 already proved each member's work, completion and birth agree with its
    range. Here the range's output root is read back as real current-format
    material and must be the very manifest this terminal accepted; a retired
    member must be a completely consumed output taken over here, never the one
    still being read.
    """
    from demiflow.execution.storage.reading import read_sink_json
    ranges = {item['work_id']: item for item in prefix['ranges']}
    proofs = prefix['member_proofs']
    held = 0
    for entry, start, end in selected:
        item, proof = ranges[entry['work_id']], proofs[entry['work_id']]
        ref = ArtifactRef(**dict(item['data_ref']))
        held += ref.size_bytes
        if ref.media_type != MANIFEST_MEDIA or held > bounds.max_control_bytes:
            raise DataflowError('FENCED' if ref.media_type != MANIFEST_MEDIA else 'BUDGET_EXCEEDED',
                                'Terminal member output is not bounded original current-format material')
        manifest = entry['manifest']
        if read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA) != manifest:
            raise DataflowError('FENCED', 'Terminal member output differs from the actually accepted material')
        work = proof['work']['payload']
        if (work['work_id'] != manifest['work_id'] or work['stage_id'] != manifest['stage_id']
                or work['partition_id'] != manifest['partition_id'] or work['chunk'] is None
                or any(work['chunk'][key] != manifest['chunk'][key]
                       for key in ('domain_id', 'split_ordinal', 'chunk_ordinal'))):
            raise DataflowError('FENCED', 'Terminal member proof names another original work')
        if proof['kind'] == 'retired' and (entry is current or not entry['eof']
                                           or (end, entry['consumed']) != (entry['total'], entry['total'])):
            raise DataflowError('FENCED', 'Retired member output was not completely consumed and taken over')


def _same_cursor(document, cursor):
    """One original source position: split, next sequence and offset."""
    from demiflow.execution.contracts.dataflow import thaw_json
    return (type(document) is dict and document.get('split_id') == cursor.split_id
            and document.get('next_sequence') == cursor.next_sequence
            and document.get('offset') == thaw_json(cursor.offset))


def _cut_entries(entries, *, domain_id, sink_id, start_cursors, end_cursors, terminal_prefix):
    """This cut's own entries of one domain and sink, in original source order.

    The cut is chosen first, by its member ranges or by the requested start
    and end source cursors; only then is consumption checked. Output accepted
    after this cut's end stays held for a later cut and never blocks this one.
    """
    owned = [entry for entry in entries
             if entry.get('manifest') is not None and entry['manifest']['schema'] == WORK_SCHEMA
             and entry['manifest']['sink_id'] == sink_id and entry['manifest']['chunk']['domain_id'] == domain_id]
    owned.sort(key=lambda entry: (entry['manifest']['chunk']['split_ordinal'],
                                  entry['manifest']['chunk']['chunk_ordinal']))
    if terminal_prefix is not None:
        members = {item['work_id'] for item in terminal_prefix['ranges']}
        return [entry for entry in owned if entry['work_id'] in members]
    chunks = [entry.get('chunk') if type(entry.get('chunk')) is dict else {} for entry in owned]
    first = next((index for index, chunk in enumerate(chunks)
                  if any(_same_cursor(chunk.get('start_cursor'), cursor) for cursor in start_cursors.values())), 0)
    last = next((index for index in range(len(owned) - 1, -1, -1)
                 if any(_same_cursor(chunks[index].get('end_cursor'), cursor) for cursor in end_cursors.values())),
                None)
    if last is None:
        # The requested end names no accepted work exactly: every held entry
        # of this domain and sink is the range, as before.
        return owned
    return owned[first:last + 1]


def prepare(subscription, *, domain_id, sink_id, start_cursors, end_cursors, completion, cut_id, confirmed_work=None,
            terminal_prefix=None):
    confirmed_work = {} if confirmed_work is None else confirmed_work
    terminal_prefix = _terminal_prefix(terminal_prefix, completion=completion, cut_id=cut_id, domain_id=domain_id,
        sink_id=sink_id, confirmed_work=confirmed_work, bounds=subscription._bounds)
    if len(confirmed_work) > subscription._bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Confirmed output roots exceed the original work window')
    admit(subscription, confirmed_work)
    key = (cut_id, domain_id, sink_id)
    pending = subscription._prepared_outputs.get(key)
    if pending is not None:
        output = pending['output']
        if (dict(output.start_cursors) != dict(start_cursors) or dict(output.end_cursors) != dict(end_cursors)
                or output.completion != completion or pending.get('confirmed_work', {}) != confirmed_work
                or pending.get('terminal_prefix') != terminal_prefix):
            raise DataflowError('FENCED', 'Prepared output range cannot change inside its original cut')
        return output
    entries = list(subscription._accepted_outputs)
    if subscription._publication is not None:
        entries.append(subscription._publication)
    selected = []
    for entry in _cut_entries(entries, domain_id=domain_id, sink_id=sink_id, start_cursors=start_cursors,
                              end_cursors=end_cursors, terminal_prefix=terminal_prefix):
        value = entry['manifest']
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
    if terminal_prefix is not None:
        _check_terminal_ranges(terminal_prefix, selected)
        if terminal_prefix['schema'] == _MEMBER_PREFIX:
            _check_terminal_members(terminal_prefix, selected, current=subscription._publication,
                                    store=subscription._store, bounds=subscription._bounds)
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
    if terminal_prefix is not None and value['total_rows'] != sum(
            item['end'] - item['start'] for item in terminal_prefix['ranges']):
        raise DataflowError('FENCED', 'Terminal output rows differ from the sum of its original member ranges')
    raw = document(value, bounds.max_control_bytes)
    root = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    if terminal_prefix is None:
        output = DrainedDomainOutput('demiflow.drained_domain_output.v1', cut_id, domain_id, sink_id,
            start_cursors, end_cursors, root, value['total_rows'], value['total_bytes'], completion)
    else:
        # The versioned carrier keeps the same qualified proof for cold
        # recovery; its own validation ties the proof to this cut and extent.
        output = DrainedDomainOutput('demiflow.drained_domain_output.v2', cut_id, domain_id, sink_id,
            start_cursors, end_cursors, root, value['total_rows'], value['total_bytes'], completion,
            terminal_prefix)
    # Count all passive fields before retaining a new pending range. Cursor maps
    # are frozen mappings; no user object or executable codec is involved.
    admit(subscription, (key, tuple(coverage), vars(output), confirmed_work))
    # The original cut owns this root; 13 adopts the same idempotent owner and
    # releases it using its ordinary pending/ACK lifecycle, never a new ledger.
    reply = store.retain_closure(root, owner=cut_id)
    if reply.present is not True or reply.charged_bytes:
        raise DataflowError('UNKNOWN_EFFECT', 'Drained output original material closure is not fully held')
    held = dict(output=output, coverage=tuple(coverage), confirmed_work=dict(confirmed_work),
                terminal_prefix=terminal_prefix)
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
