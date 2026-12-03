"""Fixed source identity survives the actual decoders' FileIO entry points."""
import gzip
from pathlib import Path

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources import snapshots as source
from test_module_05_alignment import _file
from test_runtime_v3_s import drain

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


@pytest.mark.parametrize('method', ['read', 'readall', 'readinto'])
def test_verified_descriptor_rejects_rewrite_on_every_read_entry(tmp_path, method):
    path = tmp_path / 'source.bin'
    path.write_bytes(b'original')
    entry = source._file_entry(str(path))
    stream = source.open_verified_file(path, entry, chunk=4,
                                      admit=lambda amount: None, check_stop=lambda: None)
    try:
        path.write_bytes(b'changed source')
        with pytest.raises(DataflowError) as caught:
            if method == 'readinto':
                stream.readinto(bytearray(4))
            else:
                getattr(stream, method)()
        assert caught.value.code == 'SOURCE_CHANGED'
    finally:
        stream.close()


@pytest.mark.parametrize('changed', [False, True])
def test_gzip_source_reader_preserves_verified_file_identity(tmp_path, changed):
    plan, snapshot, splits, services, paths = _file(
        tmp_path, 'jsonl', [('rows.jsonl.gz', gzip.compress(b'{"x":1}\n{"x":2}\n'))])
    reader = source.open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    descriptor = reader._input
    assert descriptor is not None and not descriptor.closed
    try:
        if changed:
            Path(paths[0]).write_bytes(gzip.compress(b'{"x":99}\n'))
            with pytest.raises(DataflowError) as caught:
                drain(reader)
            assert caught.value.code == 'SOURCE_CHANGED'
        else:
            assert [dict(record.inline) for record in drain(reader)] == [{'x': 1}, {'x': 2}]
    finally:
        reader.close()
    assert descriptor.closed
