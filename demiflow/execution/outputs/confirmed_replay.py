"""Verify the original ACK's bounded work tail without inventing work history.

13 supplies authenticated current-window facts. 12 compares actual material
ranges with the cumulative publication and keeps one ordinary result reader.
"""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork, WorkCompletion
from demiflow.execution.contracts.dataflow_codec import _project_payload
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import metadata_bytes, json_copy_workspace, _admit, decode_metadata
from .manifests import MANIFEST_MEDIA, validate_publication, validate_work_manifest
from .ranges import verify_range


def prepare(subscription, publication, facts, *, store):
    if type(facts) is not tuple or len(facts) > subscription._bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Confirmed terminal facts exceed their original window')
    if not facts:
        return []
    bounds = subscription._bounds
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from .drained import metadata
    # These caller-owned facts remain alive throughout both range readers.
    caller = owned_control_memory((publication, facts), maximum=bounds.max_resident_bytes)
    entries, seen, previous = [], set(), None
    def held():
        # Include the finite loop/reader shells and the seen-set table. The
        # immutable work identities themselves remain charged in caller.
        return caller + metadata(subscription, entries) + seen.__sizeof__() + 4096
    _admit(held() + json_copy_workspace(publication), bounds.max_resident_bytes)
    manifest = publication['manifest']
    validate_publication(publication, action_id=manifest['action_id'], sink_id=manifest['sink_id'], bounds=bounds)
    # The presently sealed independent forward domain has one logical terminal
    # partition. Interleaved block partitions need their own proved row ordering.
    if len(manifest['partitions']) != 1:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Confirmed work replay needs a contiguous terminal partition')
    part, = manifest['partitions']
    for fact in facts:
        if type(fact) is not tuple or len(fact) != 3:
            raise DataflowError('FENCED', 'Confirmed terminal fact must retain its original work, root and completion')
        work, ref, completion = fact
        if (type(work) is not PartitionWork or work.chunk is None or type(ref) is not ArtifactRef
                or ref.media_type != MANIFEST_MEDIA or work.work_id in seen):
            raise DataflowError('FENCED', 'Confirmed terminal repeats or changes its original work')
        seen.add(work.work_id)
        if completion is not None and (type(completion) is not WorkCompletion
                or (completion.work_id, completion.stage_id, completion.partition_id, completion.chunk)
                != (work.work_id, work.stage_id, work.partition_id, work.chunk)
                or completion.sinks.get(manifest['sink_id']) != ref):
            raise DataflowError('FENCED', 'Confirmed terminal completion differs from its original material')
        if previous is not None:
            from .combine import _successor
            _successor(previous, dict(work_id=work.work_id, stage_id=work.stage_id,
                                      chunk=_project_payload(work.chunk, 'WorkChunk', bounds=bounds)))
            if not entries[-1]['complete']:
                raise DataflowError('FENCED', 'An unfinished terminal work cannot precede another output work')
        if ref.size_bytes > bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Confirmed work manifests exceed their original read window')
        from demiflow.execution.storage.streams import read_document
        raw = read_document(ref, store, bounds, retained=held(), _maximum=bounds.max_control_bytes)
        value = decode_metadata(raw, bounds, retained=held())
        del raw
        _admit(held() + metadata_bytes(value) + json_copy_workspace(value), bounds.max_resident_bytes)
        validate_work_manifest(value, action_id=manifest['action_id'], sink_id=manifest['sink_id'],
                               expected_work=work, bounds=bounds)
        if len(value['partitions']) != 1 or value['partitions'][0]['partition_id'] != part['partition_id']:
            raise DataflowError('FENCED', 'Confirmed work changed its cumulative output partition')
        previous = {key: value[key] for key in ('work_id', 'stage_id', 'chunk')}
        entry = dict(work_id=work.work_id, manifest=value, total=value['rows'], read=0, consumed=0,
                     eof=False, range_start=value['rows'], complete=completion is not None)
        from .drained import admit
        admit(subscription, (*entries, entry))
        entries.append(entry)
    if part['frontier'] != previous:
        raise DataflowError('FENCED', 'Confirmed terminal window does not end at the original cumulative frontier')
    start = part['rows'] - sum(entry['total'] for entry in entries)
    if start < 0:
        raise DataflowError('FENCED', 'Confirmed work tail exceeds its original cumulative range')
    for entry in entries:
        entry['replay_start'] = start
        verify_range(part, entry['manifest']['partitions'][0], start=start, store=store, bounds=bounds,
                     schema_ref=manifest['schema_ref'], retained=held())
        start += entry['total']
        entry['replay_end'] = start
    return entries


def before_read(subscription, maximum):
    """One read cannot mix historical rows with another work's consumption."""
    pending = subscription._replay_work
    current = subscription._publication
    if not pending and (current is None or 'replay_end' not in current):
        return maximum
    if current is None:
        first = pending[0]
        distance = first['replay_start'] - subscription._read_rows
        if distance < 0:
            raise DataflowError('FENCED', 'Confirmed terminal replay crossed an original work boundary')
        if distance:
            return min(maximum, distance)
        if subscription._consumed_rows != subscription._read_rows:
            return 0
        subscription._publication = current = pending.pop(0)
    return min(maximum, current['total'] - current['read'])


def after_read(subscription):
    current = subscription._publication
    if current is not None and 'replay_end' in current and current['read'] == current['total']:
        # prepare verified the actual finite leaf EOF/range. Reaching this exact
        # cursor alone never fabricates completion: only its original completed
        # fact allows _mark_drained below, after actual adapter consumption.
        if not subscription._replay_work and subscription._replay is not None:
            try:
                subscription._replay.peek(check_workspace=lambda size: _check_workspace(subscription, size))
            except StopIteration:
                subscription._replay.close()
                subscription._replay = None
            else:
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed tail ends before the actual cumulative EOF')
        current['eof'] = True
        subscription._mark_drained()


def _check_workspace(subscription, size):
    from .drained import metadata
    if size + metadata(subscription) > subscription._bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Confirmed EOF exceeds its original read workspace')
