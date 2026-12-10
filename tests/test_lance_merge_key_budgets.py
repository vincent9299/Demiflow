"""Merge validation admits real key bytes and cleans failed unpublished indexes."""
from contextlib import contextmanager

import lance
import pyarrow as pa
import pytest

from demiflow.errors import InvalidLanceRequest
from demiflow.lance.model import LanceWriteSpec
from demiflow.lance.write import write_lance
from demiflow.lance.mutate import _UniqueMergeKeys


@pytest.mark.parametrize('failure', ['wide_key', 'disk_full', 'key_count'])
def test_invalid_merge_never_publishes_and_removes_admitted_index(tmp_path, failure):
    keys = ['key-' + str(i) for i in range(500)]
    if failure == 'wide_key':
        keys[-1] = 'x' * 20000
    original = pa.table({'key': keys, 'value': [0] * len(keys)})
    uri = str(tmp_path / 'target.lance')
    old = lance.write_dataset(original, uri)
    path = tmp_path / 'owned-keys.sqlite'
    admissions = []

    @contextmanager
    def owned(maximum):
        def reserve(size):
            assert 0 < size <= maximum
            assert not path.exists() or path.stat().st_size <= size
            admissions.append(size)
        try:
            yield path, reserve
        finally:
            path.unlink(missing_ok=True)

    limits = dict(memory_bytes=1024**2, max_batch_bytes=262144,
                  max_row_bytes=65536, max_output_rows=1000, max_scratch_bytes=1024**2,
                  batch_rows=512, max_output_bytes=1024**2)
    if failure == 'disk_full':
        limits['max_scratch_bytes'] = 8192
    if failure == 'key_count':
        limits['max_output_rows'] = 10
    patch = original.set_column(1, 'value', pa.array([1] * len(keys)))
    with pytest.raises(InvalidLanceRequest, match='byte|budget'):
        write_lance(LanceWriteSpec(uri, mode='merge', on='key'), patch.to_batches(max_chunksize=8),
                    limits=limits, _merge_key_storage=owned)
    assert admissions and max(admissions) <= limits['max_scratch_bytes']
    assert not path.exists()
    current = lance.dataset(uri)
    assert current.version == old.version and current.to_table().equals(original)


def test_small_key_slice_keeps_its_large_parent_inside_resident_admission():
    parent = pa.table({'key': ['short'] * 100000})
    keys = _UniqueMergeKeys(max_cache_bytes=8192, max_key_bytes=8192,
                           max_resident_bytes=32768)
    try:
        with pytest.raises(InvalidLanceRequest, match='retained input'):
            keys.check(parent.slice(0, 1), ['key'])
    finally:
        keys.close()
