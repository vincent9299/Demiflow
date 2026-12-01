"""Original terminal publication evidence for a captured logical boundary."""
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import MANIFEST_MEDIA, artifact_reference_fields
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.reading import read_sink_json
from .sinks import combine_prepared_sinks
from .manifests import MANIFEST_MEDIA as V4_MANIFEST_MEDIA, validate_work_manifest, validate_work_shape, chunk_coordinates


def terminal_boundary_evidence(boundary, contribution, *, work, graph, store, bounds):
    """Verify the actual work manifest before 13 supplies its range facts to 11.

    The current whole-work manifest describes a cumulative range beginning at
    zero. Chunk/delta ranges require their own publication format and cannot be
    inferred from a total row count or a mutable terminal subscription.
    """
    nodes = {node.occurrence_id: node for node in graph.nodes}
    result, seen = {}, set()
    for output in boundary['outputs']:
        if output['occurrence_id'] not in graph.terminals:
            continue
        spec = nodes[output['occurrence_id']].kernel
        sink_id = spec.configuration.get('sink_id', spec.kind)
        if sink_id in seen or output['partition_id'] != work.partition_id:
            raise DataflowError('FENCED', 'Terminal boundary repeats or changes its original work publication')
        seen.add(sink_id)
        ref = contribution.sinks.get(sink_id)
        if ref is None:
            raise DataflowError('CORRUPT_ARTIFACT', 'Terminal boundary lacks its original saved manifest')
        media = V4_MANIFEST_MEDIA if ref.media_type == V4_MANIFEST_MEDIA else MANIFEST_MEDIA
        manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=media)
        if media == V4_MANIFEST_MEDIA:
            validate_work_manifest(manifest, action_id=graph.action_id, sink_id=sink_id, expected_work=work, bounds=bounds)
            rows = manifest['rows']
        else:
            rows = combine_prepared_sinks((ref,), sink_id=sink_id, store=store, bounds=bounds)['total_rows']
        if (manifest['partition_id'] != work.partition_id
                or ('prefix' not in boundary and output['start_output'] != 0)
                or rows != output['end_output']):
            raise DataflowError('CORRUPT_ARTIFACT', 'Terminal range differs from its original cumulative manifest')
        if output['rows']:
            if thaw_json(output['data_ref']) != artifact_reference_fields(ref):
                raise DataflowError('FENCED', 'Terminal output does not name its original verified material')
            result[(work.work_id, output['output_id'])] = (ref, output['start_output'], output['end_output'])
    if seen != set(contribution.sinks):
        raise DataflowError('FENCED', 'Saved sinks and captured terminal occurrences differ')
    return result


def completed_terminal_evidence(completion, *, graph, physical, store, bounds):
    """Verify the original completed work's manifests, without a live event."""
    stage = next(stage for stage in physical.stages if stage.stage_id == completion.stage_id)
    expected = {node.kernel.configuration.get('sink_id', node.kernel.kind)
                for node in graph.nodes if node.occurrence_id in stage.occurrences
                and node.occurrence_id in graph.terminals}
    if expected != set(completion.sinks):
        raise DataflowError('FENCED', 'Completed sinks differ from the original sealed terminal work')
    result = {}
    for sink_id, ref in completion.sinks.items():
        media = V4_MANIFEST_MEDIA if ref.media_type == V4_MANIFEST_MEDIA else MANIFEST_MEDIA
        manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=media)
        if media == V4_MANIFEST_MEDIA:
            validate_work_shape(manifest, bounds=bounds)
            expected_identity = dict(action_id=graph.action_id, sink_id=sink_id, work_id=completion.work_id,
                stage_id=completion.stage_id, partition_id=completion.partition_id, chunk=chunk_coordinates(completion.chunk))
            if any(manifest[key] != value for key, value in expected_identity.items()):
                raise DataflowError('FENCED', 'Completed terminal manifest differs from its authenticated completion')
            rows = manifest['rows']
        else:
            rows = combine_prepared_sinks((ref,), sink_id=sink_id, store=store, bounds=bounds)['total_rows']
        if manifest['partition_id'] != completion.partition_id:
            raise DataflowError('FENCED', 'Completed terminal manifest belongs to another partition')
        result[(completion.work_id, sink_id)] = ref, 0, rows
    return result
