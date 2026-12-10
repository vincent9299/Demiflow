"""Bounded physical packing of unchanged, quiescent pure kernel images.

This is an original ArtifactStore object, not a commit/state authority. Each
member retains its original bytes and digest; all readers authenticate the whole
carrier before using a selected member. Stateful/native/buffered kernels keep
their existing individual image protocol.
"""
from demiflow.execution.contracts.state_codec import PACK_MEDIA, _HEADER_BYTES, _MAGIC, _MAX_MEMBERS, _header, pack_limit

from demiflow.execution.contracts.dataflow_errors import DataflowError


# Pure images contain fixed platform counters and at most 33 bounded miss names.
# Account their encoding workspace and all bounded member headers before packing.
_IMAGE_WORKSPACE = 256 * 1024


def _pack(images, *, store, bounds):
    """Return one ref or decline before side effects; no user snapshot is repeated."""
    limit = min(pack_limit(bounds), bounds.max_spill_bytes)
    if (len(images) < 2 or limit < _HEADER_BYTES * len(images)
            or bounds.max_control_bytes < _MAX_MEMBERS * _HEADER_BYTES * 4
            or bounds.max_state_bytes < 4 * _IMAGE_WORKSPACE
            or bounds.max_batch_bytes < _IMAGE_WORKSPACE
            or bounds.max_resident_bytes < 4 * _IMAGE_WORKSPACE):
        return None
    # Placement already reserves one input window per fused pure occurrence.
    # At this drained cut those windows contain no batch/ports. At least two
    # original windows cover either one metadata encoding plus bounded headers,
    # or the read/selected-member copies (at most 4 * 64 KiB). The stream is
    # closed before decoding the selected image. These peaks do not overlap;
    # no new grant, row/batch/state ceiling, or process-RSS promise is introduced.
    descriptors = []
    total = len(_MAGIC) + 2  # Member count is one decimal digit and a newline.
    for (occurrence, partition), raw in images:
        header = _header(occurrence, partition, raw)
        size = len(raw)
        if header is None or total + len(header[1]) + size + 1 > limit:
            return None
        descriptors.append(header)
        total += len(header[1]) + size + 1

    began_encoding = False

    def chunks():
        nonlocal began_encoding
        began_encoding = True
        yield _MAGIC
        yield str(len(images)).encode() + b'\n'
        for (_, raw), (_, header) in zip(images, descriptors):
            yield header
            yield raw
            yield b'\n'

    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
    try:
        return store.put(chunks(), max_bytes=total, media_type=PACK_MEDIA)
    except ExecutionBudgetExceeded as error:
        # Only a definite initial non-admission may use the old path. An unknown
        # publication/settlement keeps its charge and propagates unchanged.
        if not began_encoding and error.budget == 'artifact_staging_bytes':
            return None
        raise


def snapshot_kernel_images(images, *, store, bounds, partition_id):
    """Save fixed images without retaining or calling a live kernel.

    Only the explicit drained format is packed. Stateful/partial images keep
    their own artifact, including the original state admission on restore.
    """
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE, PURE_IMAGE_VERSION
    states, pending = {}, []

    def put(raw):
        return store.put(iter((raw,)), max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)

    def flush():
        if not pending:
            return
        ref = _pack(pending, store=store, bounds=bounds)
        for (occurrence, _), raw in pending:
            states[occurrence] = ref if ref is not None else put(raw)
        pending.clear()

    for occurrence, raw in images.items():
        if raw is None:
            continue
        if type(raw) is not bytes or len(raw) > bounds.max_state_bytes:
            raise DataflowError('INVALID_CONTRACT', 'Kernel persistence requires bounded immutable captured bytes')
        # Decoding is bounded by the fixed small format; large images take the
        # individual path without copying their state just to choose a carrier.
        image = state_codec.loads(raw, max_bytes=8192) if len(raw) <= 8192 else None
        eligible = isinstance(image, dict) and image.get('schema_version') == PURE_IMAGE_VERSION
        if eligible:
            if image.get('occurrence_id') != occurrence or image.get('partition_id') != partition_id:
                raise DataflowError('INVALID_CONTRACT', 'Captured kernel identity differs from its original owner')
            pending.append(((occurrence, partition_id), raw))
            if len(pending) == _MAX_MEMBERS:
                flush()
        else:
            flush()
            states[occurrence] = put(raw)
    flush()
    return states
