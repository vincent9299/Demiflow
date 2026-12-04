"""Local filesystem reachability does not grant a managed read or write root."""
from pathlib import Path

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, LocalSource
from demiflow.execution.host.control import DEFAULT_LIMITS
from demiflow.execution.host.inspection import capture_managed_pipeline
from demiflow.forge.runs.native_submission import _read_root_bindings
from demiflow.forge.schema import ForgeError
from test_collect_flow_contract import base, root


def test_capture_projects_only_actual_read_roots_and_no_write_grant(root, monkeypatch):
    from demiflow import objects
    def unexpected(*args, **kwargs):
        pytest.fail('passive host capture opened source content')
    monkeypatch.setattr(objects, 'iter_local_object', unexpected)
    actual = str(root / 'data')
    policy = FetchPolicy(local=LocalSource(actual, ('/historical-input-only',)))
    def flow():
        return data.from_items([{'request': None}]).map_fetch(policy=policy).run()
    capture = capture_managed_pipeline(flow, {}, limits=DEFAULT_LIMITS)
    assert capture.submission['local_read_roots'] == [actual]
    assert capture.submission['object_roots'] == []
    assert capture.submission['outputs'] == []


def test_ordinary_submission_without_paths_preserves_its_contract():
    def flow():
        return data.range(1).run()
    capture = capture_managed_pipeline(flow, {}, limits=DEFAULT_LIMITS)
    assert 'local_read_roots' not in capture.submission


@pytest.mark.parametrize('paths', [None, '/a', ['/a', '/a'], ['/b', '/a'], [False],
                                   ['/p' + str(i).zfill(2) for i in range(33)]])
def test_managed_root_projection_is_finite_and_unambiguous(root, paths):
    from demiflow.forge.project import load_project
    _, control = load_project(root)
    with pytest.raises(ForgeError, match='read roots'):
        _read_root_bindings(root, control, {'local_read_roots': paths})


def test_replaced_location_symlink_is_rejected_before_access(root, tmp_path):
    from demiflow.forge.project import load_project
    _, control = load_project(root)
    actual = root / 'data'
    actual.rmdir()
    actual.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises((ForgeError, ValueError), match='[Ss]ymlink|symbolic'):
        _read_root_bindings(root, control, {'local_read_roots': [str(actual)]})
