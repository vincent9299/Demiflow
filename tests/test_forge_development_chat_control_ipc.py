"""The control client cannot choose a task, epoch, command or control-store path."""
from pathlib import Path
import socket
import time
from types import SimpleNamespace

import pytest

from demiflow.forge.runtime.sandbox.control_client import call
from demiflow.forge.schema import ForgeError
from demiflow.forge.runtime.sandbox.inputs import InputAccess
from demiflow.forge.runtime.sandbox.policy import authorize_external_path
from demiflow.forge.runtime.sandbox.server import BridgeServer
from demiflow.forge.runtime.session.handle import _SessionBridgeServer


def _make_turn_store(state_root: Path):
    state_root.mkdir(parents=True, exist_ok=True)
    secret_db = state_root / 'conversations.sqlite'
    secret_db.write_text('controller-secret', encoding='utf-8')
    turn_state = {
        'id': 'turn-1',
        'epoch': 'epoch-1',
        'created': time.time(),
        'stop_at': None,
        'cleanup': 'pending',
    }
    limits = SimpleNamespace(turn_seconds=120, rss_bytes=1024**3, processes=32)
    store = SimpleNamespace(
        root=state_root,
        path=secret_db,
        limits=limits,
        turn=lambda tid: dict(turn_state) if tid == turn_state['id'] else (_ for _ in ()).throw(KeyError(tid)),
    )
    return store, turn_state


def _turn_active(store, tid, epoch):
    """The owning turn's activity check, as its development session would perform it."""
    def check():
        turn = store.turn(tid)
        if turn['epoch'] != epoch or turn.get('stop_at') or turn['cleanup'] == 'complete':
            raise ForgeError('Input access belongs to an inactive development turn', code='conflict')
    return check


def test_control_channel_binds_token_turn_epoch_and_active_lifetime(tmp_path):
    root = tmp_path / 'project'
    root.mkdir()
    store, turn = _make_turn_store(tmp_path / 'state')
    access = InputAccess(
        turn['id'], dict(root=root), tmp_path,
        denied_paths=(store.root,), runtime_paths=(), deadline=time.time() + 20,
        epoch=turn['epoch'], check_active=_turn_active(store, turn['id'], turn['epoch']),
    )
    channel = BridgeServer(access, catalog=lambda params: {'status': 'ok', 'projects': []})
    try:
        endpoint = str(channel.path)
        assert not channel.path.is_relative_to(store.root)
        answer = call(endpoint, channel.token, turn['id'], turn['epoch'], 'forge/projects', {})
        assert answer['status'] == 'ok'
        for token, tid, epoch in [
            ('bad', turn['id'], turn['epoch']),
            (channel.token, 'other', turn['epoch']),
            (channel.token, turn['id'], 'stale'),
        ]:
            with pytest.raises(ValueError, match='does not match'):
                call(endpoint, token, tid, epoch, 'forge/projects', {})
        with pytest.raises(ValueError, match='Unsupported'):
            call(endpoint, channel.token, turn['id'], turn['epoch'], 'control/read-file', {'path': str(store.path)})
        turn['cleanup'] = 'complete'
        with pytest.raises(ValueError, match='inactive'):
            access.invoke({})
        with pytest.raises(ValueError, match='inactive'):
            call(endpoint, channel.token, turn['id'], turn['epoch'], 'forge/projects', {})
    finally:
        channel.close()
    assert not channel.directory.exists()


def test_control_channel_rejects_wide_frame_without_reading_payload(tmp_path):
    root = tmp_path / 'project'
    root.mkdir()
    store, turn = _make_turn_store(tmp_path / 'state')
    access = InputAccess(
        turn['id'], dict(root=root), tmp_path,
        denied_paths=(store.root,), runtime_paths=(), deadline=time.time() + 20,
        epoch=turn['epoch'], check_active=_turn_active(store, turn['id'], turn['epoch']),
    )
    channel = BridgeServer(access)
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.settimeout(3)
            connection.connect(str(channel.path))
            connection.sendall(b'x' * 65537)
            response = connection.recv(4096)
            assert b'frame exceeds budget' in response
    finally:
        channel.close()


def test_bridge_server_allows_private_home_tmpdir_staging_for_dep_vendor(tmp_path):
    from demiflow.forge.project import initialize_project

    root = tmp_path / 'project'
    initialize_project(root, name='vendor_tmpdir_demo')
    (root / 'pyproject.toml').write_text(
        '[tool.demiflow.packages]\n'
        'helper_pkg = {source = "vendored", path = "packages/helper_pkg"}\n',
        encoding='utf-8',
    )
    state_root = tmp_path / 'state'
    priv_home = state_root / 'turns' / 't1' / 'provider'
    staged_pkg = priv_home / 'staging' / 'helper_pkg'
    staged_pkg.mkdir(parents=True)
    (staged_pkg / '__init__.py').write_text('VALUE = 7\n', encoding='utf-8')
    other_secret = state_root / 'turns' / 't2' / 'secret_pkg'
    other_secret.mkdir(parents=True)
    (other_secret / '__init__.py').write_text('SECRET = 1\n', encoding='utf-8')

    resolved = authorize_external_path(
        root,
        staged_pkg,
        allowed_roots=(str(root),),
        denied_paths=(str(state_root),),
        exempt_paths=(str(priv_home),),
    )
    assert resolved == staged_pkg.resolve()

    store, turn = _make_turn_store(state_root / 'db')
    access = InputAccess(
        turn['id'], dict(root=root), tmp_path,
        denied_paths=(state_root,), runtime_paths=(), private_home=priv_home, deadline=time.time() + 20,
        epoch=turn['epoch'], check_active=_turn_active(store, turn['id'], turn['epoch']),
    )
    channel = _SessionBridgeServer(
        access,
        project_root=root,
        allowed_read_roots=(str(root),),
        denied_paths=(str(state_root),),
        private_home=priv_home,
    )
    try:
        endpoint = str(channel.path)
        res = call(
            endpoint, channel.token, turn['id'], turn['epoch'],
            'forge/dep', {'action': 'vendor', 'name': 'helper_pkg', 'source': str(staged_pkg)},
        )
        assert (root / 'packages' / 'helper_pkg' / '__init__.py').is_file()
        assert res.get('package') == 'helper_pkg' or 'helper_pkg' in str(res)
        with pytest.raises(ValueError):
            call(
                endpoint, channel.token, turn['id'], turn['epoch'],
                'forge/dep', {'action': 'vendor', 'name': 'helper_pkg', 'source': str(other_secret)},
            )
    finally:
        channel.close()
