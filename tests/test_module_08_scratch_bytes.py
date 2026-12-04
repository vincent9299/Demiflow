"""Original scratch grants count buffer bytes before any physical write."""
from array import array
import tempfile
import time

import pytest

from demiflow.resources.allocation_scratch import _BoundedFile
from demiflow.resources.contracts import ResourceError


@pytest.mark.parametrize('shape', ['elements', 'matrix'])
def test_typed_buffer_cannot_exceed_original_extent(shape):
    raw = memoryview(array('I', [1, 2, 3, 4]))
    value = raw if shape == 'elements' else raw.cast('B').cast('I', shape=[2, 2])
    with tempfile.TemporaryFile('w+b') as physical:
        stream = _BoundedFile(physical, value.nbytes - 1, 3, time.monotonic() + 1)
        with pytest.raises(ResourceError, match='extent'):
            stream.write(value)
        assert physical.tell() == 0
        assert physical.read() == b''


def test_typed_buffer_uses_byte_io_windows_and_preserves_all_bytes():
    value = memoryview(array('I', [1, 2, 3, 4])).cast('B').cast('I', shape=[2, 2])
    writes = []
    with tempfile.TemporaryFile('w+b') as physical:
        class OriginalFile:
            def tell(self):
                return physical.tell()

            def write(self, data):
                writes.append(data.nbytes)
                return physical.write(data)

        stream = _BoundedFile(OriginalFile(), value.nbytes, 3, time.monotonic() + 1)
        assert stream.write(value) == value.nbytes
        assert max(writes) <= 3
        physical.seek(0)
        assert physical.read() == value.tobytes()
