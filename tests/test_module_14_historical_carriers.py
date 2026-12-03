"""Read original historical carriers without reopening an untrusted path."""
import hashlib
import os
from pathlib import Path

import pytest

from demiflow.execution.contracts.errors import PlanContractError
from demiflow.execution.storage.reading import read_plan_artifact, read_f1_carrier


def carrier(tmp_path):
    root = tmp_path / 'original'
    directory = root / 'carrier-dir'
    directory.mkdir(parents=True)
    raw = b'{"original": true}'
    (directory / 'data.json').write_bytes(raw)
    outside = tmp_path / 'outside'
    outside.mkdir()
    (outside / 'data.json').write_bytes(raw)
    return root, directory, outside, dict(path='carrier-dir/data.json',
        bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())


def test_plan_parent_replacement_after_preflight_is_rejected(tmp_path):
    root, parent, outside, ref = carrier(tmp_path)
    calls = 0
    def check():
        nonlocal calls
        calls += 1
        if calls == 2:
            parent.rename(root / 'detached')
            parent.symlink_to(outside, target_is_directory=True)
    with pytest.raises(PlanContractError) as error:
        read_plan_artifact(root, ref, max_bytes=1024, check_read=check)
    assert error.value.reason == 'unsafe_artifact'


@pytest.mark.parametrize('reader', ['plan', 'f1'])
def test_open_uses_pinned_parent_even_if_path_changes_at_leaf_open(tmp_path, monkeypatch, reader):
    root, parent, outside, ref = carrier(tmp_path)
    original_open = os.open
    calls = []
    def open_at(path, flags, *args, **kwargs):
        if Path(path).name == 'data.json':
            calls.append(kwargs.get('dir_fd'))
            parent.rename(root / 'detached')
            parent.symlink_to(outside, target_is_directory=True)
        return original_open(path, flags, *args, **kwargs)
    monkeypatch.setattr(os, 'open', open_at)
    if reader == 'plan':
        value = read_plan_artifact(root, ref, max_bytes=1024)
    else:
        value = read_f1_carrier(root, ref, 1024)
    assert value == {'original': True}
    assert len(calls) == 1 and calls[0] is not None


@pytest.mark.parametrize('reader', ['plan', 'f1'])
def test_same_bytes_replaced_during_read_do_not_prove_original_file(tmp_path, monkeypatch, reader):
    root, parent, _, ref = carrier(tmp_path)
    original_read = os.read
    changed = False
    def read(descriptor, maximum):
        nonlocal changed
        raw = original_read(descriptor, maximum)
        if raw and not changed:
            changed = True
            body = parent / 'data.json'
            body.unlink()
            body.write_bytes(raw)
        return raw
    monkeypatch.setattr(os, 'read', read)
    with pytest.raises(PlanContractError) as error:
        if reader == 'plan':
            read_plan_artifact(root, ref, max_bytes=1024)
        else:
            read_f1_carrier(root, ref, 1024)
    assert error.value.reason == 'corrupt_artifact'


@pytest.mark.parametrize('reader', ['plan', 'f1'])
def test_fifo_is_rejected_without_blocking(tmp_path, reader):
    os.mkfifo(tmp_path / 'pipe')
    ref = dict(path='pipe', bytes=0, sha256=hashlib.sha256(b'').hexdigest())
    with pytest.raises(PlanContractError) as error:
        if reader == 'plan':
            read_plan_artifact(tmp_path, ref, max_bytes=1024)
        else:
            read_f1_carrier(tmp_path, ref, 1024)
    assert error.value.reason == 'unsafe_artifact'


@pytest.mark.parametrize('reader', ['plan', 'f1'])
def test_original_run_directory_spelling_keeps_parent_components(tmp_path, reader):
    root, _, _, ref = carrier(tmp_path)
    directory = root / 'carrier-dir' / '..'
    value = (read_plan_artifact(directory, ref, max_bytes=1024) if reader == 'plan'
             else read_f1_carrier(directory, ref, 1024))
    assert value == {'original': True}


@pytest.mark.parametrize(('reader', 'reason'), [('plan', 'corrupt_artifact'), ('f1', 'unsafe_artifact')])
def test_missing_carrier_keeps_its_original_error_category(tmp_path, reader, reason):
    ref = dict(path='absent.json', bytes=0, sha256=hashlib.sha256(b'').hexdigest())
    with pytest.raises(PlanContractError) as error:
        if reader == 'plan':
            read_plan_artifact(tmp_path, ref, max_bytes=1024)
        else:
            read_f1_carrier(tmp_path, ref, 1024)
    assert error.value.reason == reason
