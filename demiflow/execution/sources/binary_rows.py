"""Fixed binary files fill the original Worker output allocation directly."""
import hashlib
import os
import sys
from contextlib import contextmanager

from ..contracts.dataflow_errors import DataflowError


def _layout(size, path):
    values = [dict(kind='bytes', buffer_index=0, offset=0, length=size)]
    fields = [['bytes', 0]]
    if path is not None:
        values.append(dict(kind='scalar', value={'t': 'str', 'v': path}))
        fields.append(['path', 1])
    values.append(dict(kind='mapping', fields=fields))
    return dict(schema='demiflow.buffer_layout.v1', records=[{'value_index': len(values) - 1}],
                values=values, buffers=[dict(length=size, alignment=64)])


def _encoded_size(size, path, maximum):
    from ..contracts.record_codec import _string_size, _typed_shape
    encoded = 18 + (1 if path is not None else 0) + 3 + _string_size('bytes') + 20 + 4 * ((size + 2) // 3)
    if path is not None:
        encoded += 3 + _string_size('path') + _typed_shape(path, maximum, need='encoded')[0]
    if encoded > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Binary file exceeds the original encoded row ceiling')


@contextmanager
def _input(reader, path):
    # FileReader's existing stream slot keeps a close-failed descriptor visible
    # to its original teardown. Preserve the read/cancel error if close fails.
    # A FileReader hands over the descriptor whose size/content it already
    # proved before open() returned; this read re-checks it on that same FD.
    take = getattr(reader, '_take_input', None)
    stream = reader._stream = take(path) if take is not None else open(path, 'rb', buffering=0)
    error = None
    try:
        yield stream
    except BaseException as caught:
        error = caught
        raise
    finally:
        try:
            stream.close()
        except BaseException as cleanup:
            if error is None:
                raise
            error.add_note('Binary input cleanup failed: ' + type(cleanup).__name__)
        else:
            reader._stream = None


def read_binary_row(reader, path, *, display_path, chunk):
    """Authenticate fixed size/content before sealing; keep empty/standalone bytes.

    A successful native path allocates no complete private bytes. Bounded slices
    of the final writable buffer are passed to FileIO.readinto and hashing; all
    writable aliases and the input descriptor exit before seal. The original
    output owner retains responsibility if physical cleanup cannot complete.
    """
    from .snapshots import _version_stamp
    from ..contracts.dataflow import BufferRowRef
    from ..contracts.buffer_layout import validate_buffer_layout
    from ..contracts.record_codec import metadata_bytes

    services = reader._services
    bounds = services.bounds
    size, digest = reader._binary_fact
    included_path = display_path if reader._options.get('include_paths', False) else None
    if type(size) is not int or size < 0 or type(digest) is not str or len(digest) != 64:
        raise DataflowError('CORRUPT_ARTIFACT', 'Binary source has no fixed size/content identity')
    if size > bounds.max_row_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Binary file exceeds max_row_bytes')
    _encoded_size(size, included_path, bounds.max_row_bytes)
    allocate = getattr(services, 'output_buffer', None)
    output = None
    try:
        # Unbuffered FileIO makes the original bounded readinto the only input
        # body allocation. No BufferedReader read-ahead precedes admission.
        with _input(reader, path) as stream:
            initial = os.fstat(stream.fileno())
            if initial.st_size != size:
                raise DataflowError('SOURCE_CHANGED', 'Binary source size differs from its snapshot')
            stamp = _version_stamp(initial)
            def check_version():
                services.check_stop()
                if (_version_stamp(os.fstat(stream.fileno())) != stamp
                        or _version_stamp(os.stat(path)) != stamp):
                    raise DataflowError('SOURCE_CHANGED', 'Binary source changed while reading')
            check_version()
            if not size or allocate is None:
                reader._admit_decode(sys.getsizeof(b'') + size + 1)
                value = stream.read(size + 1)
                check_version()
                if len(value) != size or hashlib.sha256(value).hexdigest() != digest:
                    raise DataflowError('SOURCE_CHANGED', 'Binary source content differs from its snapshot')
                result = {'bytes': value, **({'path': included_path} if included_path is not None else {})}
            else:
                layout = _layout(size, included_path)
                validate_buffer_layout(layout, bounds=bounds, allow_unbound=True)
                # Original workspace proves simultaneous output + metadata;
                # allocate() then owns/charges the same physical body in 09/11.
                reader._admit_decode(size + metadata_bytes(layout) + 4096)
                output = allocate(size, alignment=64, deadline_ms=bounds.timeout_ms)
                hasher, offset = hashlib.sha256(), 0
                while offset < size:
                    check_version()
                    view = output.buffer[offset:min(size, offset + chunk)]
                    try:
                        count = stream.readinto(view)
                        if type(count) is not int or count <= 0 or count > len(view):
                            raise DataflowError('SOURCE_CHANGED', 'Binary source ended before its fixed size')
                        filled = view[:count]
                        try:
                            hasher.update(filled)
                        finally:
                            filled.release()
                    finally:
                        view.release()
                    offset += count
                check_version()
                if stream.read(1) or hasher.hexdigest() != digest:
                    raise DataflowError('SOURCE_CHANGED', 'Binary source content differs from its snapshot')
                check_version()
        # Input close failure is an error before publication; seal also verifies
        # that no writable child view still pins the original allocation.
        if output is not None:
            return BufferRowRef(output.seal(layout), 0)
        return result
    except BaseException as error:
        if output is not None:
            try:
                output.close()
            except BaseException as cleanup:
                error.add_note('Binary output cleanup failed: ' + type(cleanup).__name__)
        raise
