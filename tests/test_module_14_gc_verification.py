"""A legacy GC byte proof is bounded even when the candidate is corrupted."""
import hashlib
import os
import time

import pytest

from demiflow.execution.storage.gc import _verify_file, UnprovenGC


def candidate(path, raw=b'original'):
    path.write_bytes(raw)
    info = path.stat()
    return dict(device=info.st_dev, inode=info.st_ino,
                bytes=len(raw), digest=hashlib.sha256(raw).hexdigest())


def test_gc_verifies_original_bytes_and_rejects_replacement(tmp_path, monkeypatch):
    path = tmp_path / 'body'
    item = candidate(path)
    _verify_file(path, item)
    read = os.read
    def replace_after_read(descriptor, maximum):
        raw = read(descriptor, maximum)
        if raw:
            path.unlink()
            path.write_bytes(raw)
        return raw
    monkeypatch.setattr(os, 'read', replace_after_read)
    with pytest.raises(UnprovenGC, match='physical identity changed'):
        _verify_file(path, item)


def test_gc_growth_reads_at_most_one_byte_past_original_extent(tmp_path, monkeypatch):
    path = tmp_path / 'body'
    item = candidate(path, b'x')
    read = os.read
    calls = []
    def grow_before_read(descriptor, maximum):
        calls.append(maximum)
        with path.open('ab') as writer:
            writer.write(b'y' * 65536)
        return read(descriptor, maximum)
    monkeypatch.setattr(os, 'read', grow_before_read)
    with pytest.raises(UnprovenGC, match='size changed'):
        _verify_file(path, item)
    assert calls == [2]


def test_gc_non_regular_candidate_never_blocks_open(tmp_path, monkeypatch):
    path = tmp_path / 'pipe'
    os.mkfifo(path)
    info = path.stat()
    item = dict(device=info.st_dev, inode=info.st_ino, bytes=0,
                digest=hashlib.sha256(b'').hexdigest())
    open_file = os.open
    def require_nonblocking(path, flags, *args, **kwargs):
        assert flags & os.O_NONBLOCK
        return open_file(path, flags, *args, **kwargs)
    monkeypatch.setattr(os, 'open', require_nonblocking)
    with pytest.raises(UnprovenGC, match='physical identity changed'):
        _verify_file(path, item)


def test_gc_expired_deadline_prevents_open(tmp_path, monkeypatch):
    path = tmp_path / 'body'
    item = candidate(path)
    def no_open(*args, **kwargs):
        pytest.fail('Expired GC touched its physical candidate')
    monkeypatch.setattr(os, 'open', no_open)
    with pytest.raises(UnprovenGC, match='time budget'):
        _verify_file(path, item, deadline=time.monotonic() - 1)
