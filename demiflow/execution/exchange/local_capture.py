"""Authenticate saved local boundaries against their original kernel bytes."""
import hashlib

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import decode_local_boundary, local_boundary_digest
from demiflow.execution.storage.streams import read_kernel_image
from demiflow.execution.storage.reading import read_sealed_chunks


def read_saved_boundary(contribution, *, work, graph, physical, store, bounds, completion=None):
    """Read the exact saved input/output/state triple, without live Worker state.

    The digest uses each original kernel member's bytes, never its aggregate
    pack reference. The caller compares this value with authenticated capture
    facts during publication, or with the original ACK authority on recovery.
    """
    ref = contribution.local_boundary_ref
    if contribution.schema not in ('demiflow.dataflow_cut_contribution.v5', 'demiflow.dataflow_cut_contribution.v6') or ref is None:
        raise DataflowError('INVALID_CONTRACT', 'Local validation requires an explicit saved boundary')
    if ref.size_bytes > min(bounds.max_state_bytes, bounds.max_control_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Local boundary exceeds its original metadata bound')
    boundary = decode_local_boundary(b''.join(read_sealed_chunks(store, ref, media_type=ref.media_type,
        max_bytes=bounds.max_control_bytes)), bounds=bounds)
    from demiflow.execution.contracts.local_boundary import (LOCAL_BOUNDARY_SCHEMA, LOCAL_BOUNDARY_MEDIA,
        LOCAL_BOUNDARY_SCHEMA_V2, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_SCHEMA_V3, LOCAL_BOUNDARY_MEDIA_V3)
    media = {LOCAL_BOUNDARY_SCHEMA: LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_SCHEMA_V2: LOCAL_BOUNDARY_MEDIA_V2,
             LOCAL_BOUNDARY_SCHEMA_V3: LOCAL_BOUNDARY_MEDIA_V3}
    if media[boundary['schema']] != ref.media_type:
        raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary schema differs from its original material type')
    if (boundary['cut_id'] != contribution.cut_id or boundary['work_id'] != work.work_id
            or boundary['plan_revision'] != physical.plan_revision):
        raise DataflowError('FENCED', 'Saved boundary differs from its original logical work')
    stage = next((item for item in physical.stages if item.stage_id == work.stage_id), None)
    if stage is None or work.partition_id not in stage.partitions:
        raise DataflowError('FENCED', 'Saved work has no original sealed stage')
    completed = (boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V3
                 and boundary['chunk_state']['completed_digest'] is not None)
    if completed:
        from demiflow.execution.contracts.chunk_boundary import completed_identity
        if boundary['chunk_state']['completed_digest'] != completed_identity(work, completion, bounds=bounds):
            raise DataflowError('FENCED', 'Completed material changed its registered completion digest')
    elif completion is not None:
        raise DataflowError('FENCED', 'Completed material cannot masquerade as active progress')
    expected = (set() if completed else {node.occurrence_id for node in graph.nodes
        if node.occurrence_id in stage.occurrences and node.kind not in ('source', 'terminal')})
    if set(boundary['state_ids']) != expected or not expected <= set(contribution.operator_states):
        raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary omits or adds an original kernel state owner')
    state_digests = {}
    for occurrence in boundary['state_ids']:
        raw = read_kernel_image(store, contribution.operator_states[occurrence], bounds,
                                occurrence=occurrence, partition=work.partition_id)
        state_digests[occurrence] = hashlib.sha256(raw).hexdigest()
        del raw
    from demiflow.execution.contracts.checkpoint import cursor_json
    sources = {item.split_id: cursor_json(item) for item in contribution.sources}
    saved_sources = {}
    for value in boundary['inputs']:
        if value['stream']['kind'] == 'source':
            split = value['stream']['split_id']
            if split in saved_sources:
                raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary repeats a source split')
            saved_sources[split] = thaw_json(value['cursor'])
    if saved_sources != sources:
        raise DataflowError('CORRUPT_ARTIFACT', 'Saved source cursors differ from the fixed local boundary')
    progress = None
    if boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V3:
        from demiflow.execution.contracts.chunk_boundary import saved_progress, work_identity
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        state = thaw_json(boundary['chunk_state'])
        if state['work_identity'] != work_identity(work) or state['input_origins'] != [
                wire_digest(ref, type(ref).__name__, bounds) for ref in (() if completed else work.input_refs)]:
            raise DataflowError('FENCED', 'Chunk boundary changed its original work or input membership')
        progress = saved_progress(state, bounds=bounds)
    digest = local_boundary_digest(cut_id=contribution.cut_id, work_id=work.work_id,
        plan_revision=physical.plan_revision, inputs=boundary['inputs'], outputs=boundary['outputs'],
        pending_inputs=boundary['pending_inputs'], state_digests=state_digests, bounds=bounds,
        prefix=boundary.get('prefix'), chunk_progress=progress)
    return boundary, digest
