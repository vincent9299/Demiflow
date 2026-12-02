"""Bounded, read-only inspection of this fixture's original committed row data."""
import json
from pathlib import Path
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_record_value
from demiflow.execution.storage.streams import frame_stream
from demiflow.execution.storage.segments import segment_refs, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.contracts.record_codec import (
    decode_frame, decode_document, _decode_payload, is_arrow_record, line_limit, read_chunk_bytes,
)
from demiflow.execution.storage.arrow_payload import ArrowBatchCache
from demiflow.execution.seal.sealed_plans import load_execution_plan


def committed_rows(run, action_id, fact, sink_id='materialize'):
    """Inspect one ACKed prefix without fabricating a complete action/handle."""
    assert fact['action_id'] == action_id and fact['status'] == 'acked'
    receipt = fact['receipts'][sink_id]['data']
    assert 0 <= receipt['rows'] <= 1024
    bundle = load_execution_plan(run.directory, action_id)
    bounds = bundle['physical'].bounds
    root_ref = ArtifactRef(**receipt['ref'])
    store = RunArtifactStore(root=Path(run.directory) / '.dataflow-store', store_id=root_ref.store_id,
                             journal=None, bounds=bounds, readonly=True)
    try:
        publication = json.loads(b''.join(store.read(root_ref, max_bytes=bounds.max_control_bytes)))
        assert publication['schema'] == 'demiflow.dataflow_sink_publication.v4'
        assert publication['commit_id'] == fact['commit_id'] and publication['sink_id'] == sink_id
        manifest = publication['manifest']
        assert manifest['schema'] == 'demiflow.dataflow_sink_combined.v4'
        assert manifest['action_id'] == action_id and manifest['sink_id'] == sink_id
        assert manifest['total_rows'] == receipt['rows']
        result = []
        arrow = ArrowBatchCache(store, bounds)
        for partition in manifest['partitions']:
            for leaf in segment_refs(store, ArtifactRef(**partition['data_ref']), bounds):
                assert leaf.media_type in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA)
                stream = frame_stream(store.read(leaf, max_bytes=max(1, leaf.size_bytes),
                    chunk_bytes=read_chunk_bytes(bounds)), bounds)
                while True:
                    line = stream.readline(line_limit(bounds))
                    if not line:
                        break
                    raw, item = decode_frame(line, bounds, retained=stream.buffered_bytes)
                    del line
                    record = decode_document(raw, record_id=item['record_id'],
                        sequence=item['sequence'], bounds=bounds, retained=stream.buffered_bytes)
                    del raw
                    if is_arrow_record(record):
                        row = arrow.row(record)
                    elif record.inline is not None:
                        row = thaw_record_value(record.inline)
                    else:
                        row = _decode_payload(b''.join(store.read(record.payload_ref,
                            max_bytes=bounds.max_row_bytes)), max_bytes=bounds.max_row_bytes)
                    result.append(row)
                    assert len(result) <= receipt['rows']
        assert len(result) == receipt['rows']
        return result
    finally:
        store.close()
