"""An authorised UUID never falls back to another card or a busy owner."""
import fcntl
from pathlib import Path
import socket

import pytest

import test_runtime_v3_physical_gpu as physical


@pytest.fixture
def inventory(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_PHYSICAL_GPU', '1')
    monkeypatch.setenv('DEMIFLOW_PHYSICAL_GPU_UUID', 'GPU-authorised')
    monkeypatch.setenv('DEMIFLOW_RESOURCE_HOME', str(tmp_path / 'locks'))
    monkeypatch.setattr(Path, 'home', classmethod(lambda cls: tmp_path))
    values = {'gpu': '0, GPU-other-owner, H100, 80000, 66000, 10\n'
                     '2, GPU-authorised, H100, 80000, 0, 0',
              'compute-apps': '123, GPU-other-owner, 66000'}
    monkeypatch.setattr(physical, '_smi', lambda fields, kind='gpu': values[kind])
    return values


def test_explicit_idle_uuid_does_not_select_index_zero_or_touch_other_owner(inventory):
    selected, all_devices = physical._idle_physical_gpu()
    assert selected['uuid'] == 'GPU-authorised' and selected['index'] == 2
    assert all_devices[0]['used_mib'] == 66000


@pytest.mark.parametrize('occupied', ['memory', 'utilization', 'compute_process', 'original_lock'])
def test_selected_device_refuses_existing_occupancy(tmp_path, inventory, occupied):
    if occupied == 'memory':
        inventory['gpu'] = inventory['gpu'].replace('80000, 0, 0', '80000, 1, 0')
    elif occupied == 'utilization':
        inventory['gpu'] = inventory['gpu'].replace('80000, 0, 0', '80000, 0, 1')
    elif occupied == 'compute_process':
        inventory['compute-apps'] += '\n456, GPU-authorised, 0'
    else:
        lock = tmp_path / 'locks' / socket.gethostname() / 'gpu_2.lock'
        lock.parent.mkdir(parents=True)
        with lock.open('w') as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(BlockingIOError):
                physical._idle_physical_gpu()
        return
    with pytest.raises(AssertionError):
        physical._idle_physical_gpu()


@pytest.mark.parametrize('selection', [None, 'GPU-missing'])
def test_no_default_or_unknown_uuid_fallback(inventory, monkeypatch, selection):
    if selection is None:
        monkeypatch.delenv('DEMIFLOW_PHYSICAL_GPU_UUID')
    else:
        monkeypatch.setenv('DEMIFLOW_PHYSICAL_GPU_UUID', selection)
    with pytest.raises(AssertionError):
        physical._idle_physical_gpu()
