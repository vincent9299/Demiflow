"""One host setting, real per-project grants and immutable conversation history."""
import json
import os
from pathlib import Path
import urllib.error
import urllib.request

import pytest

from demiflow.forge.schema import ForgeError
from demiflow.workbench.conversations.global_settings import GlobalSettings, automatic_project
from demiflow.workbench.conversations.service import Service
from test_forge_development_chat import configuration, wait_turn
from test_forge_development_chat_http import app


def payload(settings, **changes):
    current=settings.public()
    return dict(expected=current['revision'],provider='codex',model='fixture-global',effort='high',
                authentication='api_key',base_url='https://example.invalid/v1',api_key='fixture-private-key',**changes)


def setup(tmp_path):
    root,path,_=configuration(tmp_path)
    service=Service(path)
    inventory={'projects':{'wfixture':{'root':str(root)}}}
    settings=GlobalSettings(service,lambda:inventory);service.settings=settings
    return root,path,service,settings,inventory


def forge_write_scope(root, grant, home):
    """OS scope the Forge sandbox derives for a grant; Workbench never scans for write grants."""
    from demiflow.forge.runtime.sandbox.policy import build_development_sandbox_spec
    home.mkdir(mode=0o700, exist_ok=True)
    return build_development_sandbox_spec(root, writes=grant['writes'], kind=grant['kind'],
                                          phase=grant['phase'], private_home=home)


def test_save_inherits_registered_and_new_projects_without_touching_sources(tmp_path):
    root,path,service,settings,inventory=setup(tmp_path)
    try:
        before=(root/'code.py').read_bytes()
        result=settings.save(payload(settings))
        assert result['inherited'] and result['has_credentials']
        assert 'fixture-private-key' not in json.dumps(result)
        assert not (settings.path.stat().st_mode & 0o077)
        assert service.project('wfixture',root)['writes']==['code.py']  # Preserve original narrower grants.
        original=service.current_hash('wfixture',root)
        other=tmp_path/'other';other.mkdir();(other/'main.py').write_text('x=1\n')
        inventory['projects']['wnew']={'root':str(other)}
        assert service.capabilities('wnew',other)['start']
        grant=service.project('wnew',other)
        # The implementation turn writes the whole project root (main.py included);
        # control files stay protected and never enter the automatic grant.
        scope=forge_write_scope(other,grant,tmp_path/'wnew-home')
        assert scope.write_policy=='project_root' and scope.write_paths==(str(other),)
        assert str(other/'AGENTS.md') in scope.protected_paths and 'AGENTS.md' not in grant['writes']
        assert service.current_hash('wfixture',root)==original
        with pytest.raises(ForgeError):service.create('outsider',other,'bad','codex')
        with pytest.raises(ForgeError):service.create('wnew',root,'bad','codex')
        sid=service.create_project('wnew',other,'new','codex')['id']
        tid=service.start('wnew',other,sid,'turn',0,'A small normal task')['id']
        assert wait_turn(service,tid)['state']=='completed'
        assert (root/'code.py').read_bytes()==before
        assert list(other.iterdir())==[other/'main.py']
        inventory['projects'].pop('wnew')
        with pytest.raises(ForgeError):service.project('wnew',other)
    finally:service.close()


def test_restart_and_changes_preserve_history_and_pinned_policies(tmp_path):
    root,path,service,settings,inventory=setup(tmp_path)
    try:
        old=service.create('wfixture',root,'old','codex')['id']
        settings.save(payload(settings))
        assert service.show('wfixture',old)['writable'] is True
        new=service.create_project('wfixture',root,'new','codex')['id']
        tid=service.start('wfixture',root,new,'turn',0,'A small normal task')['id']
        assert wait_turn(service,tid)['state']=='completed'
        events=service.store.events('wfixture',new)
        selected=service.current_hash('wfixture',root)
        credential=settings.value['config']['credential_env']
    finally:service.close()
    os.environ.pop(credential)
    service=Service(path);settings=GlobalSettings(service,lambda:inventory);service.settings=settings
    try:
        assert settings.public()['model']=='fixture-global'
        assert os.environ[credential]=='fixture-private-key'
        assert service.current_hash('wfixture',root)==selected
        request=payload(settings);request.update(model='fixture-next',api_key='')
        settings.save(request)
        assert service.store.events('wfixture',new)==events
        assert service.show('wfixture',new)['writable'] is True
        assert service.show('wfixture',new)['model']=='fixture-global'
        snapshot=service.session_policy(service.store.session(new))
        assert snapshot.providers['codex']['model']=='fixture-global'
        # Continuing an existing session after a settings update seamlessly
        # rebinds it to the new Forge-constrained policy while preserving history.
        tid2=service.start_project('wfixture',root,new,'turn-2',1,'Follow-up after model update')['id']
        assert wait_turn(service,tid2)['state']=='completed'
        assert service.show('wfixture',new)['model']=='fixture-next'
        assert len(service.store.events('wfixture',new)['events']) > len(events['events'])
    finally:service.close()


def test_compare_and_swap_invalid_and_busy_save_are_atomic(tmp_path):
    root,path,service,settings,_=setup(tmp_path)
    try:
        request=payload(settings);settings.save(request);raw=settings.path.read_bytes()
        with pytest.raises(ForgeError,match='其他页面'):settings.save(request)
        for bad in ({'base_url':'https://user:secret@example.com'}, {'provider':'shell'}, {'model':''}, {'api_key':'key\nsecond'}):
            invalid=payload(settings);invalid.update(bad)
            with pytest.raises(ForgeError):settings.save(invalid)
            assert settings.path.read_bytes()==raw
        sid=service.create_project('wfixture',root,'new','codex')['id']
        tid=service.start('wfixture',root,sid,'turn',0,'input')['id'];wait_turn(service,tid,False)
        with pytest.raises(ForgeError,match='正在运行'):settings.save(payload(settings))
        assert settings.path.read_bytes()==raw
        service.cancel('wfixture',root,sid,tid,'cancel');wait_turn(service,tid)
    finally:service.close()


def test_automatic_project_does_not_inherit_parent_forge_tasks(tmp_path):
    parent = tmp_path / '.demiforge'
    parent.mkdir()
    (parent / 'project.json').write_text('intentionally invalid legacy declaration')
    selected = tmp_path / 'orders'
    selected.mkdir()
    for directory in ('flows', 'operators', 'prompts'):
        (selected / directory).mkdir()
    grant = automatic_project(selected)
    assert grant['kind'] == 'pipeline'
    assert not {'managed', 'development_root', 'pipeline'} & grant.keys()
    assert {'flows', 'operators', 'prompts'} <= set(grant['writes'])
    assert all(not Path(p).is_absolute() and '..' not in Path(p).parts for p in grant['writes'])


def test_automatic_scope_preserves_nested_data_and_notebooks(tmp_path):
    root=tmp_path/'code';root.mkdir();src=root/'src';src.mkdir()
    (src/'data').mkdir();(src/'data/raw.txt').write_text('business data')
    (src/'result.ipynb').write_text('{}');(src/'AGENTS.md').write_text('rules')
    cache=src/'__pycache__';cache.mkdir();(cache/'app.pyc').write_bytes(b'cache')
    (src/'app.py').write_text('x=1')
    (src/'models').mkdir()
    grant=automatic_project(root)
    # v1.13: Workbench does not walk the project to split per-file grants around nested
    # data, notebooks or caches; the grant names the existing source directory.
    assert grant['writes']==['src'] and 'src' in grant['watch'] and 'protected' not in grant
    # Forge derives one project-root write scope, so no per-path source roots reach the OS;
    # nested notebooks are ordinary project files under the thin project-root sandbox.
    from demiflow.forge.runtime.sandbox.sandbox import specification
    scope=forge_write_scope(root,grant,tmp_path/'private')
    assert scope.write_policy=='project_root' and scope.write_paths==(str(root),)
    assert specification(scope,['/usr/bin/true'],{},root)['source_roots']==[]
    # Nested business data and bytecode caches never enter the observed change set.
    from demiflow.forge.source_snapshot import capture
    observed=capture(root,grant['watch'])
    assert 'src/app.py' in observed
    assert not any(p.startswith('src/data') or '__pycache__' in p for p in observed)


def test_automatic_scope_allows_business_configs_and_blocks_control_and_data(tmp_path):
    root = tmp_path / 'pipeline_proj'
    root.mkdir()
    (root / 'workspace.json').write_text('{"name":"demo"}')
    (root / 'AGENTS.md').write_text('rules')
    (root / 'PIPELINE_SPEC.md').write_text('spec')
    (root / 'deployment.json').write_text('{"mode":"http"}')
    (root / 'execute.py').write_text('print("ok")\n')
    (root / 'review.ipynb').write_text('{}')
    for d in ('flows', 'operators', 'prompts', 'parameters', 'configs', 'tests', 'docs', 'runs', 'notebooks', 'data'):
        (root / d).mkdir()
    (root / 'parameters/default.yaml').write_text('limit: 5\n')
    (root / 'configs/model.yaml').write_text('model: demo\n')
    (root / 'flows/main.py').write_text('def run(): return 1\n')
    (root / 'README.md').write_text('# demo\n')
    (root / 'pyproject.toml').write_text('[project]\nname = "demo"\n')
    (root / 'data/raw.csv').write_text('id\n1\n')
    (root / 'runs/run.json').write_text('{}')
    (root / 'notebooks/explore.ipynb').write_text('{}')
    grant = automatic_project(root)
    # The grant names the existing fixed source entries by name; nothing is scanned.
    assert grant['writes'] == ['README.md', 'configs', 'docs', 'flows', 'operators', 'parameters', 'prompts',
                               'pyproject.toml', 'tests']
    for forbidden in ('workspace.json', 'AGENTS.md', 'PIPELINE_SPEC.md', 'runs', 'notebooks', 'data', 'review.ipynb'):
        assert forbidden not in grant['writes'] and forbidden not in grant['watch']
        assert not any(w.startswith(forbidden + '/') for w in grant['writes'])
    # Forge derives the OS write scope: the project root for this implementation grant,
    # so top-level business configs and scripts stay writable; control files stay protected.
    scope = forge_write_scope(root, grant, tmp_path / 'home')
    assert scope.write_policy == 'project_root' and scope.write_paths == (str(root),)
    assert {str(root / name) for name in ('workspace.json', 'AGENTS.md', 'PIPELINE_SPEC.md')} <= set(scope.protected_paths)
    for business in ('deployment.json', 'execute.py', 'parameters/default.yaml', 'configs/model.yaml', 'flows/main.py'):
        assert not any((root / business).is_relative_to(path) for path in scope.protected_paths)
    # Control files, data, run results, notebooks and bytecode caches stay outside change observation.
    from demiflow.forge.source_snapshot import capture
    cache = root / 'flows/__pycache__'
    cache.mkdir()
    (cache / 'main.cpython-310.pyc').write_bytes(b'pyc')
    snap = capture(root, grant['watch'])
    assert 'flows/main.py' in snap and 'parameters/default.yaml' in snap
    assert not any('__pycache__' in p or p.endswith('.pyc') for p in snap)
    for forbidden in ('workspace.json', 'AGENTS.md', 'PIPELINE_SPEC.md', 'runs', 'notebooks', 'data', 'review.ipynb'):
        assert not any(p == forbidden or p.startswith(forbidden + '/') for p in snap)


def test_project_git_changes_and_file_diff(tmp_path):
    import subprocess
    from demiflow.workbench.projects import documents
    repo = tmp_path / 'repo'
    repo.mkdir()
    subprocess.run(['git', '-C', str(repo), 'init', '-q'], check=True)
    subprocess.run(['git', '-C', str(repo), 'config', 'user.email', 'test@example.com'], check=True)
    subprocess.run(['git', '-C', str(repo), 'config', 'user.name', 'Test'], check=True)
    (repo / 'flows').mkdir()
    (repo / 'flows/a.py').write_text('x = 1\ny = 2\n')
    subprocess.run(['git', '-C', str(repo), 'add', 'flows/a.py'], check=True)
    subprocess.run(['git', '-C', str(repo), 'commit', '-q', '-m', 'init'], check=True)
    (repo / 'flows/a.py').write_text('x = 1\ny = 3\nz = 4\n')
    (repo / 'flows/b.py').write_text('print("new")\n')
    summary = documents.git_changes(repo)
    assert summary['is_git'] is True
    by_path = {row['path']: row for row in summary['changes']}
    assert by_path['flows/a.py']['status'] == 'M'
    assert by_path['flows/a.py']['added'] == 2 and by_path['flows/a.py']['removed'] == 1
    assert by_path['flows/b.py']['status'] == 'A'
    diff = documents.file_diff(repo, 'flows/a.py')
    assert diff['changed'] is True and diff['status'] == 'M'
    assert diff['original'] == 'x = 1\ny = 2\n'
    assert diff['modified'] == 'x = 1\ny = 3\nz = 4\n'
    # Untracked subdirectory project inside a parent git repo must not report parent repo untracked noise.
    sub = repo / 'untracked_sub'
    sub.mkdir()
    (sub / 'note.py').write_text('a = 1\n')
    assert documents.git_changes(sub)['is_git'] is False


def test_per_project_python_configuration_is_readonly_and_configurable(tmp_path):
    import sys
    from demiflow.workbench.projects import registry
    from demiflow.forge.runtime.agents import get_adapter
    from demiflow.forge.runtime.env import python_runtime_dirs, validate_python_executable
    from demiflow.forge.runtime.sandbox.policy import default_runtime_paths
    proj = tmp_path / 'proj_a'
    proj.mkdir()
    reg = tmp_path / 'registry.json'
    added = registry.add(reg, proj)
    wid = added['workspace_id']
    # Default is unset (None) -> inherits workbench default.
    loaded = registry.projects(registry.load_registry(reg))
    assert loaded['projects'][0]['python'] is None
    # Create a fake custom project venv executable.
    venv_bin = tmp_path / 'custom_venv/bin'
    venv_bin.mkdir(parents=True)
    custom_py = venv_bin / 'python'
    custom_py.write_text('#!/bin/sh\nexit 0\n')
    custom_py.chmod(0o755)
    # Set custom python via CAS.
    res = registry.set_python(reg, wid, expected=loaded['digest'], python=str(custom_py))
    assert res['python'] == str(custom_py)
    loaded2 = registry.projects(registry.load_registry(reg))
    assert loaded2['projects'][0]['python'] == str(custom_py)
    # Invalid path rejected.
    with pytest.raises(ForgeError):
        registry.set_python(reg, wid, expected=loaded2['digest'], python='/nonexistent/bin/python')
    # Disable python explicitly ('').
    res3 = registry.set_python(reg, wid, expected=loaded2['digest'], python='')
    assert res3['python'] == ''
    # Verify the Forge sandbox mounts the custom venv prefix read-only.
    rp = default_runtime_paths(executable=sys.executable,
                               extra_paths=python_runtime_dirs(validate_python_executable(str(custom_py))))
    assert str((tmp_path / 'custom_venv').resolve()) in rp
    assert str(venv_bin.resolve()) in rp
    # Verify the DeepSeek & Codex adapters prepend the configured python bin to PATH.
    dsh_home = tmp_path / 'dsh_home'; dsh_home.mkdir()
    dsh = get_adapter('deepseek').prepare_launch(
        {'executable': str(custom_py), 'model': 'deepseek-v4-flash', 'version': '0.2.1-rc.2'},
        home=dsh_home, cwd=proj, project_python=custom_py)
    assert dsh.env['PATH'].startswith(str(venv_bin) + ':')
    assert dsh.env['DEMIFLOW_PROJECT_PYTHON'] == str(custom_py)
    cdx_home = tmp_path / 'cdx_home'; cdx_home.mkdir()
    cdx = get_adapter('codex').prepare_launch(
        {'executable': str(custom_py), 'model': 'gpt-5', 'version': '0.164.0'},
        home=cdx_home, cwd=proj, project_python=custom_py)
    assert any(str(venv_bin) in arg and 'DEMIFLOW_PROJECT_PYTHON' in arg for arg in cdx.command)

    # Unconfigured project must NEVER fall back to workbench sys.executable.
    from demiflow.workbench.conversations.service import _effective_project_python as effective_project_python
    assert effective_project_python({'kind': 'pipeline'}) is None
    assert effective_project_python({'kind': 'pipeline', 'python': None}) is None
    assert effective_project_python({'kind': 'pipeline', 'python': ''}) is None
    assert effective_project_python({'kind': 'pipeline', 'python': str(custom_py)}) == str(custom_py)

    # Automatic review admits the complete observed change scope, including
    # multiple Flow entries. Explicit requests share the same Forge decision.
    from demiflow.forge.development import review_requested
    assert review_requested(changes=[{'path':'flows/a.py'}, {'path':'flows/b.py'}], auto_review=True, selection=None)
    assert review_requested(changes=[], auto_review=False, selection={})
    assert not review_requested(changes=[{'path':'README.md'}], auto_review=True, selection=None)


def test_sandbox_shims_enforce_python_isolation_and_run_forge_cli_and_pytest_in_landlock(tmp_path, monkeypatch):
    import os
    import subprocess
    import sys
    from demiflow.forge.runtime.sandbox.sandbox import SandboxSpec, backend_readiness, launch_sandbox
    from demiflow.forge.runtime.sandbox.sandbox_shims import SandboxShims

    # Build a nested repo layout: repo/shared_mod.py (declared shared), repo/sibling/secret.txt (blocked),
    # repo/pytest.ini (blocked parent ini), and repo/subpkg/my_pipe/ (the project root).
    repo = tmp_path / 'repo'
    (repo / 'sibling').mkdir(parents=True)
    (repo / 'pytest.ini').write_text('[pytest]\naddopts = --strict-markers\n')
    (repo / 'sibling/secret.txt').write_text('do-not-read')
    (repo / 'shared_pkg').mkdir(parents=True)
    (repo / 'shared_pkg/__init__.py').write_text('')
    (repo / 'shared_pkg/helper.py').write_text('MAGIC = 42\n')
    proj = repo / 'subpkg' / 'my_pipe'
    (proj / 'flows').mkdir(parents=True)
    (proj / 'operators').mkdir(parents=True)
    (proj / 'tests').mkdir(parents=True)
    (proj / 'flows/demo.py').write_text(
        'from demiflow.data import from_items\n'
        'def run():\n'
        '    return from_items([{"id": 1}]).count()\n'
    )
    (proj / 'operators/calc.py').write_text(
        'from shared_pkg.helper import MAGIC\n'
        'import demiflow\n'
        'def value(): return MAGIC + (1 if hasattr(demiflow, "__file__") else 0)\n'
    )
    (proj / 'tests/test_calc.py').write_text(
        'from pathlib import Path\n'
        'import pytest\n'
        'from subpkg.my_pipe.operators.calc import value\n'
        'def test_runs_in_sandbox(tmp_path):\n'
        '    assert value() == 43\n'
        '    (tmp_path / "ok.txt").write_text("ok")\n'
        '    with pytest.raises(PermissionError):\n'
        '        Path(__file__).resolve().parents[3].joinpath("sibling/secret.txt").read_text()\n'
    )
    (proj / 'data').mkdir(exist_ok=True)
    (proj / 'parameters').mkdir(exist_ok=True)
    (proj / 'parameters/demo.json').write_text(json.dumps({
        'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {},
    }))
    (proj / 'workspace.json').write_text(json.dumps({
        'format': 'demiflow_forge_workspace_v3', 'name': 'my_pipe', 'id': 'w' + 'a' * 32,
        'entries': {'flows/demo.py:run': ['parameters/demo.json']},
        'platform': {'path': '.forge/platform/' + 'b' * 64 + '.json', 'digest': 'b' * 64},
        'locations': {'data_dir': {'root': 'data', 'writable': False}}, 'audit': {'reports': [], 'change_scope': None},
    }))
    shared_cfg = tmp_path / 'shared-sources.json'
    shared_cfg.write_text(json.dumps({
        'format': 'demiflow_workbench_shared_sources_v1',
        'workspaces': {
            str(proj.resolve()): {
                'shared_pkg': str((repo / 'shared_pkg/__init__.py').resolve()),
                'shared_pkg.helper': str((repo / 'shared_pkg/helper.py').resolve()),
            }
        }
    }))
    monkeypatch.setenv('DEMIFLOW_WORKBENCH_SHARED_SOURCES', str(shared_cfg))

    project_dict = {'root': str(proj), 'writes': ['operators', 'tests'], 'kind': 'pipeline'}

    # 1. Without configured project Python: ONLY demiflow shim exists, no python/pytest!
    shims_no_py = SandboxShims(project_dict, execution_mode='restricted', project_python=None, input_access=True)
    try:
        assert (shims_no_py.bin / 'demiflow').is_file()
        assert not (shims_no_py.bin / 'python').exists()
        assert not (shims_no_py.bin / 'pytest').exists()
        assert shims_no_py.read_paths == ()
        # Non-forge subcommand blocked.
        bad = subprocess.run([str(shims_no_py.bin / 'demiflow'), 'run'], capture_output=True, text=True)
        assert bad.returncode == 2
        # forge review blocked in restricted mode.
        rev = subprocess.run([str(shims_no_py.bin / 'demiflow'), 'forge', 'review'], capture_output=True, text=True)
        assert rev.returncode == 2
        # forge context reports personalized locations and unconfigured python=None.
        ctx = subprocess.run(
            [str(shims_no_py.bin / 'demiflow'), 'forge', 'context', '--root', str(proj), '--json'],
            capture_output=True, text=True, check=True,
        )
        payload = json.loads(ctx.stdout)
        assert payload['project']['locations'] == {'data_dir': {'root': 'data', 'writable': False}}
        assert payload['environment']['python'] is None
        assert payload['environment']['execution_mode'] == 'restricted'
    finally:
        shims_no_py.close()

    # 2. With explicitly configured project Python: test inside real Landlock + seccomp sandbox!
    if not backend_readiness()['available']:
        pytest.skip('Linux Landlock/seccomp sandbox unavailable')
    from demiflow.forge.runtime.env import deployment_modules
    shims = SandboxShims(project_dict, execution_mode='restricted', project_python=sys.executable,
                         shared_sources=deployment_modules(proj), input_access=True)
    private_home = tmp_path / 'sandbox_home'
    private_home.mkdir(mode=0o700)
    (private_home / 'tmp').mkdir(mode=0o700)
    try:
        assert (shims.bin / 'python').is_file() and (shims.bin / 'pytest').is_file()
        sdk_root = Path(__file__).resolve().parents[1]
        spec = SandboxSpec(
            read_paths=tuple(sorted({str(proj.resolve()), *(str(p) for p in shims.read_paths)})),
            write_paths=(str((proj / 'tests').resolve()),),
            runtime_paths=tuple(sorted({
                '/usr', '/lib', '/lib64', sys.base_prefix, sys.prefix, str(sdk_root),
                *(str(p) for p in shims.runtime_paths),
            })),
            protected_paths=(str((proj / 'workspace.json').resolve()),),
            private_home=str(private_home),
            role='developer',
            seconds=30,
        )
        env = {'PATH': f'{shims.bin}:/usr/bin:/bin', 'LANG': 'C.UTF-8'}
        proc = launch_sandbox(
            ['/bin/sh', '-c', 'demiflow forge context --root . --json > /dev/null && demiflow forge check --root . --path flows/demo.py --json > /dev/null && pytest tests/test_calc.py'],
            spec=spec, env=env, cwd=str(proj),
        )
        out, err = proc.communicate(timeout=30)
        assert proc.returncode == 0, f'stdout={out.decode(errors="replace")}\nstderr={err.decode(errors="replace")}'
        assert '1 passed' in out.decode(errors='replace')
    finally:
        shims.close()


def call(server,body=None,token=None):
    request=urllib.request.Request(server.origin+'/api/development-settings',
        data=json.dumps(body).encode() if body is not None else None,
        headers={'X-Forge-Token':server.token if token is None else token,'Content-Type':'application/json'})
    try:
        with urllib.request.urlopen(request) as response:return response.status,json.load(response)
    except urllib.error.HTTPError as exc:return exc.code,json.load(exc)


def test_global_http_auth_contract_and_secret_non_disclosure(tmp_path):
    with app(tmp_path) as (server,workspace,root):
        assert call(server,token='wrong')[0]==403
        status,current=call(server);assert status==200
        status,value=call(server,payload(server.development_settings));assert status==200,value
        assert value['inherited']
        status,value=call(server);assert status==200 and value['has_credentials']
        assert 'fixture-private-key' not in json.dumps(value)
        request=payload(server.development_settings);request['executable']='/bin/sh'
        assert call(server,request)[0]==400


def test_existing_connection_automatically_applies_to_new_registered_project(tmp_path):
    root,path,service,settings,inventory=setup(tmp_path)
    try:
        other=tmp_path/'added';other.mkdir();(other/'entry.py').write_text('x=1')
        inventory['projects']['wadded']={'root':str(other)}
        assert settings.public()['inherited']
        assert service.capabilities('wadded',other)['enabled']
        # The new project has no role directory yet; its top-level entry is still writable
        # because Forge derives the project-root scope for the automatic implementation grant.
        scope=forge_write_scope(other,service.project('wadded',other),tmp_path/'added-home')
        assert scope.write_policy=='project_root' and scope.write_paths==(str(other),)
        assert service.current_hash('wfixture',root)==service.policy_hash
    finally:service.close()


def test_project_reregistration_does_not_broaden_original_grant(tmp_path):
    root,path,service,settings,inventory=setup(tmp_path)
    try:
        inventory['projects']={'wreregistered':{'root':str(root)}}
        grant=service.project('wreregistered',root)
        assert grant['writes']==['code.py'] and grant['kind']=='platform'
    finally:service.close()


def test_automatic_scope_allows_more_than_128_split_writable_paths(tmp_path):
    root, path, service, settings, inventory = setup(tmp_path)
    try:
        big = tmp_path / 'big_project'
        big.mkdir()
        (big / 'workspace.json').write_text('{"entries":[]}\n')
        prompts = big / 'prompts'
        prompts.mkdir()
        (prompts / '.probe_write').write_text('')
        cache = prompts / '__pycache__'
        cache.mkdir()
        (cache / 'x.pyc').write_bytes(b'cache')
        for idx in range(160):
            (prompts / f'p_{idx:03d}.md').write_text(f'# prompt {idx}\n')
        grant = automatic_project(big)
        # v1.13: a large directory holding a dotfile no longer explodes into per-file grants.
        assert grant['writes'] == ['prompts'] and 'protected' not in grant
        inventory['projects']['wbig'] = {'root': str(big)}
        caps = service.capabilities('wbig', big)
        assert caps['enabled'] and caps['start']
        _, revision, config_path = settings.binding('wbig', big, seal=True)
        assert revision and config_path.is_file()
        # Forge launches it with one project-root write scope, far below the Landlock rule budget.
        from demiflow.forge.runtime.sandbox.sandbox import specification
        scope = forge_write_scope(big, grant, tmp_path / 'big_private')
        assert scope.write_policy == 'project_root' and scope.write_paths == (str(big),)
        assert str(big / 'workspace.json') in scope.protected_paths
        launched = specification(scope, ['/usr/bin/true'], {}, big)
        assert launched['source_roots'] == [] and str(big.resolve()) in launched['write_paths']
    finally:
        service.close()


CODEX = dict(version='0.164.0', model='fixture', effort='xhigh')
DEEPSEEK = dict(version='0.2.1-rc.2', model='fixture')


def agent_settings(tmp_path, providers):
    """Global settings over a deployment whose provider templates are `providers`, in this order."""
    root, path, config = configuration(tmp_path)
    executable = config['providers']['codex']['executable']
    config['providers'] = {name: dict(template, executable=executable) for name, template in providers.items()}
    path.write_text(json.dumps(config))
    service = Service(path)
    settings = GlobalSettings(service, lambda: {'projects': {'wfixture': {'root': str(root)}}})
    service.settings = settings
    return root, service, settings


def account_route(tmp_path):
    """DeepSeek template on the account route, signed in through a native login file."""
    login = tmp_path / 'native-login.yaml'
    login.write_text('fixture: login\n')
    login.chmod(0o600)
    return dict(DEEPSEEK, model_provider='deepseek-account', native_credentials=str(login))


@pytest.mark.parametrize('first, login, endpoint', [
    ('deepseek', False, 'https://api.deepseek.com'),
    ('deepseek', True, ''),
    ('codex', False, ''),
])
def test_api_key_setup_prefills_the_agent_default_endpoint(tmp_path, first, login, endpoint):
    templates = {'deepseek': account_route(tmp_path) if login else DEEPSEEK, 'codex': CODEX}
    _, service, settings = agent_settings(tmp_path, {first: templates[first], **templates})
    try:
        current = settings.public()
        assert (current['provider'], current['authentication']) == (first, 'login' if login else 'api_key')
        assert current['base_url'] == endpoint
        request = payload(settings)
        request.update(provider=first, base_url='https://models.example/v1')
        assert settings.save(request)['base_url'] == 'https://models.example/v1'
    finally:
        service.close()


def test_api_key_on_the_account_route_switches_to_the_official_route_and_launches(tmp_path):
    from demiflow.forge.runtime.agents import get_adapter
    root, service, settings = agent_settings(tmp_path, {'deepseek': account_route(tmp_path), 'codex': CODEX})
    try:
        request = payload(settings)
        request.update(provider='deepseek', base_url='https://api.deepseek.com')
        settings.save(request)
        # The launch reads the bound connection; the account route would demand a native login file.
        deployment, _, _ = settings.binding('wfixture', root)
        launch = get_adapter('deepseek').prepare_launch(
            deployment.providers['deepseek'], home=tmp_path / 'agent-home', cwd=root)
        assert launch.agent_name == 'deepseek'
        config = settings.value['config']
        assert config['model_provider'] == 'deepseek-official' and 'native_credentials' not in config
        # Signing in again keeps the template's account route.
        request = payload(settings)
        request.update(provider='deepseek', authentication='login', api_key='')
        settings.save(request)
        config = settings.value['config']
        assert config['model_provider'] == 'deepseek-account' and config['native_credentials']
        assert 'credential_env' not in config and 'base_url' not in config
        # An agent without an API-key route keeps its configuration route-free.
        settings.save(payload(settings))
        assert settings.value['provider'] == 'codex' and 'model_provider' not in settings.value['config']
    finally:
        service.close()


@pytest.mark.parametrize('provider, supported, unsupported', [
    ('codex', ('low', 'medium', 'high', 'xhigh'), ('off', 'max')),
    ('deepseek', ('off', 'low', 'high', 'max'), ('medium', 'xhigh')),
])
def test_save_accepts_only_the_selected_agent_reasoning_efforts(tmp_path, provider, supported, unsupported):
    _, service, settings = agent_settings(tmp_path, {'codex': CODEX, 'deepseek': DEEPSEEK})
    try:
        for effort in unsupported:
            request = payload(settings)
            request.update(provider=provider, effort=effort)
            with pytest.raises(ForgeError, match='推理强度不受此代理支持') as rejected:
                settings.save(request)
            assert rejected.value.code == 'invalid_request' and not settings.path.exists()
        for effort in supported:
            request = payload(settings)
            request.update(provider=provider, effort=effort)
            assert settings.save(request)['effort'] == effort
    finally:
        service.close()


def test_provider_labels_are_each_agent_display_name(tmp_path):
    _, service, settings = agent_settings(tmp_path, {'codex': CODEX, 'deepseek': DEEPSEEK})
    try:
        labels = {row['id']: row['label'] for row in settings.public()['providers']}
        assert labels == {'codex': 'Codex', 'deepseek': 'DeepSeek'}
    finally:
        service.close()
