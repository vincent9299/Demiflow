"""Bounded original material reads for an already confirmed local boundary.

13 owns ACK and candidate proof; 09 owns cooperative input execution and range
progress. This module only authenticates original bytes and selects their rows.
It does not execute a replay recipe or introduce another checkpoint carrier.
"""
from ..contracts import local_boundary as contract
from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, decode_frame, decode_document, line_limit, read_chunk_bytes, admit_workspace, metadata_bytes
from .finite_boundary import _VerifiedReads, _finite_records, verify_finite_manifest
from .streams import exchange_stream_targets


def _fail(message, code='CORRUPT_ARTIFACT'):
    raise DataflowError(code, 'Checkpoint material replay: ' + message)


class MaterialRecords:
    """One cooperative immutable-material iterator with visible retained RAM.

    ``retained_bytes`` counts suspended reader buffers/metadata, excluding the
    returned Record whose existing business-input owner must account for it.
    The caller closes this iterator on completion, cancellation or work release.
    """
    def __init__(self, material, **kwargs):
        self._retained = {'metadata': 0, 'reader': 0}
        self._iterator = _iter_material_records(material, _retained=self._retained, **kwargs)
        self._closed = False

    @property
    def retained_bytes(self):
        return self._retained['metadata'] + self._retained['reader']

    def __iter__(self):
        return self

    def __next__(self):
        if self._closed:
            raise StopIteration
        try:
            return next(self._iterator)
        except BaseException:
            self.close()
            raise

    def close(self):
        if not self._closed:
            self._iterator.close()
            self._retained['metadata'] = self._retained['reader'] = 0
            self._closed = True


def iter_material_records(material, *, stream, spec, store, bounds, frame_call=None, finite_total_frames=None):
    """Return an iterator with ``retained_bytes`` and an actual ``close()``."""
    return MaterialRecords(material, stream=stream, spec=spec, store=store, bounds=bounds,
                           frame_call=frame_call, finite_total_frames=finite_total_frames)


def _iter_material_records(material, *, stream, spec, store, bounds, frame_call=None,
                           finite_total_frames=None, _retained):
    """Yield ``(Record, original_index)`` under the caller's physical workspace.

    For a block the index is within that original block; for finite it is the
    global original manifest frame index, filtering only the bound target.
    Complete authentication precedes the first yielded business record. The
    second pass reads the same immutable artifacts and verifies bytes again.
    Callers must already hold the confirmed boundary and its original roots.
    ``finite_total_frames`` is from original sealed ProducerCompletion, never
    the selected frame_end. Other variants are rejected, not silently ignored.
    """
    if frame_call is not None:
        frame_call(admit_workspace,3 * metadata_bytes((material,stream)) + 512,bounds)
    material = contract.decode_checkpoint_material(material, bounds=bounds)
    stream = contract.decode_checkpoint_stream(stream, bounds=bounds)
    _retained['metadata'] = metadata_bytes((material,stream)) + 512
    if (stream['kind'] != 'edge' or (stream['edge_id'],stream['route_epoch']) != (spec.edge_id,spec.route_epoch)
            or stream['target_partition'] not in exchange_stream_targets(spec,stream['producer_partition'])):
        _fail('stream differs from its original sealed channel','FENCED')
    def own_frame_call(function,*args,retained=0,**kwargs):
        retained += _retained['metadata']
        if frame_call is not None:
            return frame_call(function,*args,retained=retained,**kwargs)
        return function(*args,retained=retained,**kwargs)
    ref = ArtifactRef(**material['data_ref'])
    start,end = material['frame_start'],material['frame_end']
    if material['kind'] == 'finite':
        if spec.mode != 'finite_sealed' or type(finite_total_frames) is not int or finite_total_frames < end:
            _fail('finite selection lacks its original complete manifest frame count','FENCED')
        targets = exchange_stream_targets(spec,stream['producer_partition'])
        verify_finite_manifest(spec=spec,producer_partition=stream['producer_partition'],manifest_ref=ref,
            total_frames=finite_total_frames,selections={target: [[start,end]] for target in targets},
            store=store,bounds=bounds,frame_call=own_frame_call)
        records = _finite_records(spec=spec,producer_partition=stream['producer_partition'],manifest_ref=ref,
            total_frames=finite_total_frames,store=store,bounds=bounds,frame_call=own_frame_call,
            on_retained=lambda size: _retained.__setitem__('reader',size))
        try:
            for record,index,target in records:
                if start <= index < end and target == stream['target_partition']:
                    yield record,index
                del record
        finally:
            records.close()
        return
    if material['kind'] != 'block' or spec.mode == 'finite_sealed' or finite_total_frames is not None:
        _fail('unsupported material/channel coordinate combination','UNSUPPORTED_CAPABILITY')
    if ref.media_type != RECORD_FRAMES_MEDIA_TYPE or ref.size_bytes > bounds.max_spill_bytes:
        _fail('block material is not the original bounded record frame stream')
    verified = _VerifiedReads(store)
    call = own_frame_call
    def records(*, expose=False):
        from ..storage.streams import frame_stream
        lines = frame_stream(verified.read(ref,max_bytes=ref.size_bytes,chunk_bytes=read_chunk_bytes(bounds)),bounds,
            check_workspace=lambda size: call(admit_workspace,size,bounds))
        count = 0
        try:
            while True:
                line = lines.readline(line_limit(bounds))
                if not line: break
                if count >= bounds.max_output_rows:
                    _fail('record material exceeds its original row ceiling','BUDGET_EXCEEDED')
                raw,metadata = call(decode_frame,line,bounds,retained=lines.buffered_bytes)
                del line
                record = call(decode_document,raw,record_id=metadata['record_id'],sequence=metadata['sequence'],
                    bounds=bounds,retained=lines.buffered_bytes)
                del raw,metadata
                count += 1
                if expose: _retained['reader'] = lines.buffered_bytes
                yield record
                del record
        finally:
            lines.close()
            if expose: _retained['reader'] = 0
    scan = records()
    count = 0
    try:
        for record in scan:
            count += 1
            del record
    finally:
        scan.close()
    if end > count:
        _fail('selected range extends beyond actual saved frames')
    scan = records(expose=True)
    try:
        for index,record in enumerate(scan):
            if start <= index < end:
                yield record,material['block_row_start'] + index - start
            del record
    finally:
        scan.close()
