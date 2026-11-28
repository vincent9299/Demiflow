"""Actual confined CLI -> trusted input bridge -> external read-only data."""
import hashlib
import json
from pathlib import Path
import shutil
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from demiflow.forge.schema import ForgeError
from demiflow.workbench.api import WorkspaceServer
from test_forge_development_chat import wait_turn
from test_forge_development_runtime import combined_configuration


def test_restricted_cli_reads_external_input_without_user_path_or_registration(tmp_path, monkeypatch):
    root = tmp_path / "orders"
    root.mkdir()
    scoped_placeholder = tmp_path / "empty-read-scope"
    scoped_placeholder.mkdir()
    external = root.with_name(root.name + '-inputs')
    external.mkdir()
    try:
        (external / 'input.txt').write_text('external-input-fixture\n')
        pq.write_table(pa.table({'case_id': ['one', 'two'], 'score': [0.3, 0.9]}), external / 'input.parquet')
        token = external / 'session-key.opaque'
        token.write_text('offline-fixture-' + 'x' * 43); token.chmod(0o600)
        (external / 'ready.json').write_text(json.dumps(dict(token=token.read_text())))
        before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in external.iterdir()}
        host = tmp_path / 'host'; host.mkdir()
        path, registry, workspace, domain, _ = combined_configuration(host, root, monkeypatch)
        config = json.loads(path.read_text())
        config['projects'][workspace]['kind'] = 'pipeline'
        # Explicitly exercise sandbox-level scoped reads (independent of pyproject.toml)
        # so the native CLI cannot read external inputs directly while `demiflow forge input` can.
        config['projects'][workspace]['read_roots'] = [str(scoped_placeholder)]
        domain.chmod(0o700)
        executable = host / 'input-provider'
        fixture = Path(__file__).with_name('devchat_fake_input_provider.py')
        executable.write_text('#!' + sys.executable + '\nimport runpy\nrunpy.run_path(' + repr(str(fixture)) + ',run_name="__main__")\n')
        executable.chmod(0o700)
        config['mode'] = 'restricted'; config['limits']['turn_seconds'] = 45
        config['providers']['codex']['executable'] = str(executable)
        # The fake harness never makes a model request; retain the real broker
        # handshake using a deliberately unreachable local-only endpoint.
        monkeypatch.setenv('FIXTURE_INPUT_KEY', 'offline-fixture-only')
        config['providers']['codex'].update(base_url='http://127.0.0.1:1/v1',
            credential_env='FIXTURE_INPUT_KEY')
        path.write_text(json.dumps(config))
        server = WorkspaceServer(registry=registry, development_config=path, token_file=token)
        service = server.development
        try:
            sid = service.create_project(workspace, root, 'create', 'codex')['id']
            started = service.start_project(workspace, root, sid, 'read', 0, '请先看看有什么可用的输入数据，说明发现即可。')
            saved = wait_turn(service, started['id'])
            assert saved['state'] == 'completed', saved['result']
            assert 'pipeline_checks' not in json.loads(saved['result'])
            assert json.loads(saved['context'])['input_access'] == 'conversation_readonly'
            events = service.store.events(workspace, sid)['events']
            assert any('已读取项目外输入' in e['data'].get('text', '') for e in events)
            assert {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in external.iterdir()} == before
            assert not service.store.pending(started['id'])
        finally:
            server.server_close()
    finally:
        shutil.rmtree(external)


def test_notebook_turn_generates_a_cell_with_read_only_project_access(tmp_path,monkeypatch):
    """The Notebook card assistant is retired (native Jupyter replaces it): the feature is cleanly absent.

    Its capability reads off; its turn operation and session kind are refused before any turn,
    event or project write, while the ordinary development conversation is still created.
    """
    root=tmp_path/'orders';root.mkdir()
    host=tmp_path/'host';host.mkdir()
    path,registry,workspace,domain,_=combined_configuration(host,root,monkeypatch)
    config=json.loads(path.read_text())
    config['mode']='restricted';domain.chmod(0o700)
    monkeypatch.setenv('NOTEBOOK_FIXTURE_KEY','offline-fixture-only')
    config['providers']['codex'].update(base_url='http://127.0.0.1:1/v1',credential_env='NOTEBOOK_FIXTURE_KEY')
    path.write_text(json.dumps(config))
    server=WorkspaceServer(registry=registry,development_config=path)
    try:
        service=server.development
        caps=service.capabilities(workspace,root)
        assert caps['notebook_cells'] is False and caps['notebook_cli'] is False
        sid=service.create_project(workspace,root,'create','codex',new_conversation=True)['id']
        args=(workspace,root,sid,'cell-1',0,f'generate notebook widget fixture {root / "notes.py"}')
        for _ in range(2):
            with pytest.raises(ForgeError) as refused:service.start_project(*args,operation='notebook_cell')
            assert refused.value.code=='invalid_request'
        with pytest.raises(ForgeError):service.create_project(workspace,root,'card','codex',session_kind='notebook')
        assert service.store.show(workspace,sid)['turn'] is None
        assert service.store.events(workspace,sid)['events']==[]
        assert (root/'notes.py').read_text()=='# fixture note\n'
    finally:server.server_close()
