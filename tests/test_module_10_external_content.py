"""Persistent provider inspection never turns a URI into engine authority."""
import os
from pathlib import Path

import pytest

from demiflow.objects import LocalObjectStore, ObjectRef, inspect_local_content


@pytest.mark.parametrize('body', [b'', b'x' * (128 * 1024 + 7)])
def test_inspect_original_content_returns_immutable_physical_version(tmp_path, body):
    store = LocalObjectStore(tmp_path / 'objects')
    ref = store.put(body)
    checked = []
    proof = inspect_local_content(store, ref, expected_size=len(body), check_stop=lambda: checked.append(1))
    path = Path(store.directory / ref.sha256[:2] / ref.sha256)
    actual = path.stat()
    assert proof == {'size_bytes': len(body), 'physical_version': dict(dev=actual.st_dev, ino=actual.st_ino,
        size=actual.st_size, mtime_ns=actual.st_mtime_ns, ctime_ns=actual.st_ctime_ns)}
    with pytest.raises(TypeError):
        proof['physical_version']['ino'] = 0
    assert path.read_bytes() == body and len(checked) >= 5


@pytest.mark.parametrize('damage', ['size', 'hash', 'outside', 'symlink', 'provider'])
def test_invalid_or_untrusted_content_has_no_proof(tmp_path, damage):
    store = LocalObjectStore(tmp_path / 'objects')
    ref = store.put(b'original')
    expected_size = 8
    path = store.directory / ref.sha256[:2] / ref.sha256
    if damage == 'size':
        expected_size = 9
    elif damage == 'hash':
        path.write_bytes(b'changed!')
    elif damage == 'outside':
        ref = LocalObjectStore(tmp_path / 'another').put(b'original')
    elif damage == 'symlink':
        target = tmp_path / 'target'
        target.write_bytes(b'original')
        path.unlink()
        path.symlink_to(target)
    else:
        class OtherStore(LocalObjectStore):
            pass
        store = OtherStore(store.directory)
    with pytest.raises((OSError, ValueError)):
        inspect_local_content(store, ref, expected_size=expected_size, check_stop=lambda: None)
    assert path.exists()


@pytest.mark.parametrize('replace', ['file', 'shard', 'root'])
def test_inspection_rejects_live_path_replacement_even_with_identical_content(tmp_path, monkeypatch, replace):
    store = LocalObjectStore(tmp_path / 'objects')
    ref = store.put(b'original')
    path = store.directory / ref.sha256[:2] / ref.sha256
    original_read = os.read
    swapped = False
    def read(fd, size):
        nonlocal swapped
        result = original_read(fd, size)
        if result and not swapped:
            swapped = True
            if replace == 'file':
                path.rename(path.with_name('retained-original'))
            elif replace == 'shard':
                path.parent.rename(path.parent.with_name('retained-shard'))
                path.parent.mkdir()
            else:
                store.directory.rename(tmp_path / 'retained-root')
                path.parent.mkdir(parents=True)
            path.write_bytes(b'original')
        return result
    monkeypatch.setattr(os, 'read', read)
    with pytest.raises(ValueError, match='replaced|changed'):
        inspect_local_content(store, ref, expected_size=8, check_stop=lambda: None)
    assert swapped and path.read_bytes() == b'original'


def test_original_stop_is_checked_before_any_open(tmp_path, monkeypatch):
    store = LocalObjectStore(tmp_path / 'objects')
    ref = store.reference('a' * 64)
    def stopped():
        raise TimeoutError('original deadline')
    monkeypatch.setattr(os, 'open', lambda *a, **k: pytest.fail('opened after stop'))
    with pytest.raises(TimeoutError, match='original deadline'):
        inspect_local_content(store, ref, expected_size=0, check_stop=stopped)
