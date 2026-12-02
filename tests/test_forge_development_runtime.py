"""One approved runtime and development deployment, fixed shared host envelope,
plus unit tests for the `demiflow.forge.runtime.session` managed session primitive.
"""
from __future__ import annotations

import ast
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import fcntl
import json
import os
from pathlib import Path
import queue
import shutil
import stat
import sys
import threading
import time
from typing import Any

import pytest

from demiflow.forge import host_partition
from demiflow.forge.runs import domain as run_domain
from demiflow.forge.runs import manager as runs
from demiflow.forge.runtime.agents import registry as agents_registry
from demiflow.forge.runtime.agents import (
    AgentAdapter,
    AgentCapabilities,
    AgentLaunchSpec,
    AgentRole,
    AgentSessionDriver,
    AgentTurnOutput,
)
from demiflow.forge.runtime.session import (
    AgentEvent,
    ManagedSession,
    SessionCallbacks,
    SessionOptions,
    ToolInterceptDecision,
    ToolInterceptRequest,
    TurnResult,
    all_session_private_paths,
    is_session_helper_symlink,
    list_session_agents,
    open_session,
    resolve_session_agent,
    run_session_once,
    session_agent_capabilities,
    session_agent_runtime_paths,
    validate_session_agent,
)
from demiflow.forge.runtime.session.subreaper import _descendant_pids, get_child_subreaper
from demiflow.forge.schema import ForgeError
from demiflow.resources.process_observation import unit_stopped
from demiflow.workbench.projects import registry as console
from test_forge_run_faults import _first_committed, _slow
from test_forge_runs import base, root, wait

GiB = 1024**3

try:
    import demiflow.workbench.conversations.policy as _wb_policy_probe  # noqa: F401
    _HAS_WB_CONV = True
except ModuleNotFoundError:
    _HAS_WB_CONV = False


def _workbench_runtime_deps():
    try:
        from demiflow.workbench.api import WorkspaceServer
        from demiflow.workbench.conversations.policy import Deployment
        from demiflow.workbench.conversations.service import Service
        from test_forge_development_chat import configuration, wait_turn
        from test_forge_development_chat_http import request
        from test_forge_development_chat_lifecycle import wait_running
        from test_forge_runtime_integration import _request, _server
    except ModuleNotFoundError as exc:
        pytest.skip(f'Workbench conversations slice not yet merged in isolated worktree: {exc}')
    return WorkspaceServer, Deployment, Service, configuration, wait_turn, request, wait_running, _server, _request


def combined_configuration(tmp_path, project, monkeypatch):
    _, Deployment, _, configuration, *_ = _workbench_runtime_deps()
    _, config, value = configuration(tmp_path)
    (project / 'AGENTS.md').write_text('Preserve all run outputs. Development writes only notes.py.')
    (project / 'notes.py').write_text('# fixture note\n')
    value['projects']['wfixture'].update(root=str(project), writes=['notes.py'], watch=['notes.py'])
    value['limits']['turn_seconds'] = 120
    legacy = Deployment(value)
    registry = tmp_path / 'registry.json'
    workspace = console.add(registry, project, allow_runs=True)['workspace_id']
    value['projects'][workspace] = value['projects'].pop('wfixture')
    domain = tmp_path / 'runtime-domain'; domain.mkdir()
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(domain))
    (domain / 'policy.json').write_text(json.dumps(host_partition.DEFAULTS))
    envelope = dict(format='demiflow_forge_host_budget_v1', memory_bytes=24*GiB, other_memory_bytes=5*GiB,
        development_memory_bytes=legacy.memory_reservation, development_disk_bytes=legacy.disk_reservation,
        development_state_root=value['state_root'], workspaces=[str(project)],
        devices=[dict(path=str(tmp_path), bytes=32*GiB, other_bytes=GiB)])
    (domain / 'host-budget.json').write_text(json.dumps(envelope))
    checked = host_partition.load(domain, host_partition.DEFAULTS, required=True)
    value['runtime_domain'] = str(domain)
    value['host_budget'].update(memory_bytes=24*GiB,run_memory_bytes=checked['run_memory_bytes'],
        other_memory_bytes=5*GiB,disk_bytes=32*GiB,run_disk_bytes=checked['run_disk_bytes'],other_disk_bytes=GiB)
    config.write_text(json.dumps(value))
    return config, registry, workspace, domain, envelope


@pytest.mark.skipif(not _HAS_WB_CONV, reason='Workbench conversations slice pending in isolated worktree')
@pytest.mark.parametrize('resource', ['memory', 'disk', 'history', 'provider_memory', 'provider_disk', 'other_memory'])
def test_actual_runtime_and_history_are_not_free_capacity(tmp_path, monkeypatch, resource):
    WorkspaceServer, Deployment, *_ = _workbench_runtime_deps()
    project = tmp_path / 'native'; project.mkdir()
    config, registry, workspace, domain, envelope = combined_configuration(tmp_path, project, monkeypatch)
    checked = Deployment.load(config).validate_runtime(admit=True)
    expected_disk = 16*GiB + 4*GiB + 16*1024**2 + 4*1024**2
    assert checked['run_memory_bytes'] == 8*GiB and checked['run_disk_bytes'] == expected_disk
    assert checked['memory_reserved_bytes'] == 8*GiB + envelope['development_memory_bytes'] + 5*GiB
    if resource == 'memory': envelope['memory_bytes'] = checked['memory_reserved_bytes'] - 1
    elif resource == 'disk': envelope['devices'][0]['bytes'] = checked['devices'][checked['development_device']]['reserved_bytes'] - 1
    elif resource == 'history':
        extra = tmp_path / 'second-runtime-project'; extra.mkdir()
        envelope['workspaces'].append(str(extra))
        envelope['devices'][0]['bytes'] = checked['devices'][checked['development_device']]['reserved_bytes']
    elif resource == 'provider_memory': envelope['development_memory_bytes'] -= 1
    elif resource == 'provider_disk': envelope['development_disk_bytes'] -= 1
    else: envelope['other_memory_bytes'] = host_partition.OTHER_MEMORY_MINIMUM - 1
    (domain / 'host-budget.json').write_text(json.dumps(envelope))
    if resource in {'memory', 'disk', 'history'}:
        with pytest.raises(ForgeError, match='partition'): host_partition.policy(domain)
    with pytest.raises(ForgeError): WorkspaceServer(registry=registry, enable_runs=True, development_config=config)


@pytest.mark.skipif(not _HAS_WB_CONV, reason='Workbench conversations slice pending in isolated worktree')
def test_combined_domain_owner_scope_and_available_space_fail_closed(tmp_path, monkeypatch):
    from types import SimpleNamespace
    WorkspaceServer, _, Service, *_ = _workbench_runtime_deps()
    project = tmp_path / 'native'; project.mkdir()
    config, registry, workspace, domain, envelope = combined_configuration(tmp_path, project, monkeypatch)
    with monkeypatch.context() as m:
        m.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'wrong-domain'))
        with pytest.raises(ForgeError, match='domain differs'):
            WorkspaceServer(registry=registry, enable_runs=True, development_config=config)
    other = tmp_path / 'outside-history'; other.mkdir()
    with pytest.raises(ForgeError, match='history partition'): run_domain.history_admission(other)
    with pytest.raises(ForgeError, match='device'):
        host_partition.load(domain, host_partition.DEFAULTS, devices=[-1])
    service = Service(config)
    try:
        sid = service.create(workspace, project, 'create', 'codex')['id']
        with monkeypatch.context() as m:
            real = os.statvfs
            def full(path):
                fs = real(path)
                return SimpleNamespace(f_blocks=fs.f_blocks, f_frsize=fs.f_frsize, f_bavail=1)
            m.setattr(os, 'statvfs', full)
            with pytest.raises(ForgeError, match='combined host'):
                service.start(workspace, project, sid, 'first', 0, 'normal')
        assert service.store.show(workspace, sid)['turn'] is None and not service.workers
        # Growing the actual runtime cap cannot steal the fixed chat allocation.
        (domain / 'policy.json').write_text(json.dumps(dict(host_partition.DEFAULTS,max_rss_bytes=24*GiB)))
        with pytest.raises(ForgeError, match='RSS'): host_partition.policy(domain)
        with pytest.raises(ForgeError, match='RSS'): service.start(workspace, project, sid, 'first', 0, 'normal')
    finally: service.close()


@pytest.mark.skipif(not _HAS_WB_CONV, reason='Workbench conversations slice pending in isolated worktree')
def test_combined_read_worker_tree_uses_reserved_protection(tmp_path, monkeypatch):
    import lance
    import pyarrow as pa
    from demiflow.forge import platform_worker
    from demiflow.workbench.worker import operation
    project=tmp_path/'native';project.mkdir()
    combined_configuration(tmp_path,project,monkeypatch)
    table = project / 'source.lance'
    lance.write_dataset(pa.table({'value': [1]}), str(table))
    assert operation('describe', table, version=1)['row_count'] == 1
    actual = platform_worker.subprocess.Popen
    children = []
    def launch(*args, **kwargs):
        child = actual(*args, **kwargs)
        children.append(child)
        return child
    monkeypatch.setattr(platform_worker.subprocess, 'Popen', launch)
    monkeypatch.setattr(host_partition,'READONLY_RSS',1)
    with pytest.raises(ForgeError,match='RSS reservation'):
        operation('describe', table, version=1)
    assert len(children) == 1 and children[0].poll() is not None


@pytest.mark.parametrize('configured', [False, True])
def test_read_worker_explicit_smaller_reservation_reaps_child(tmp_path, monkeypatch, configured):
    from demiflow.forge import platform_worker
    from demiflow.forge.platform import limits_with
    if configured:
        project = tmp_path / 'native'; project.mkdir()
        combined_configuration(tmp_path, project, monkeypatch)
    else:
        monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'unconfigured'))
    actual = platform_worker.subprocess.Popen
    children = []
    def launch(*args, **kwargs):
        child = actual(*args, **kwargs)
        children.append(child)
        return child
    monkeypatch.setattr(platform_worker.subprocess, 'Popen', launch)
    with pytest.raises(ForgeError, match='RSS reservation'):
        platform_worker.capture([sys.executable, '-B', '-c', 'import time;time.sleep(30)'],
            {}, limits_with({'timeout_seconds': 2}), tree_rss_limit=1)
    assert len(children) == 1 and children[0].poll() is not None


@pytest.mark.skipif(not _HAS_WB_CONV, reason='Workbench conversations slice pending in isolated worktree')
def test_standalone_forge_capture_does_not_read_workbench_deployment(tmp_path, monkeypatch):
    from demiflow.forge.platform_worker import capture
    from demiflow.forge.platform import limits_with
    project = tmp_path / 'native'; project.mkdir()
    combined_configuration(tmp_path, project, monkeypatch)
    monkeypatch.setattr(host_partition, 'READONLY_RSS', 1)
    code = 'import json; print(json.dumps({"format":"demiflow_forge_platform_catalog_v1"}))'
    assert capture([sys.executable, '-B', '-c', code], {}, limits_with())['format'] == 'demiflow_forge_platform_catalog_v1'


@pytest.mark.skipif(not _HAS_WB_CONV, reason='Workbench conversations slice pending in isolated worktree')
def test_combined_run_and_chat_keep_separate_stop_lanes_and_receipts(root, tmp_path, monkeypatch):
    _, _, _, _, wait_turn, request, wait_running, _server, _request = _workbench_runtime_deps()
    config, registry, workspace, domain, envelope = combined_configuration(tmp_path, root, monkeypatch)
    value = _slow(root)
    try:
        _first_committed(root, value)
        with _server(registry=registry, control_only=True, development_config=config) as server:
            assert not server.enable_runs and server.control_only
            prefix = '/api/workspaces/' + workspace + '/'
            assert _request(server,prefix+'run-prepare',dict(entry='flows/questions.py:select',params='flows/select_a.json'))[0] == 403
            status, session = request(server,workspace,'dev-session-create',dict(request_id='chat',provider_id='codex'))
            assert status == 200
            sid = session['id']
            status, turn = request(server,workspace,'dev-turn-start',dict(session_id=sid,submission_id='first',expected_revision=0,text='hang fixture'))
            assert status == 202
            wait_running(server.development, turn['id'])
            assert server.workers.acquire(blocking=False)
            assert not server.workers.acquire(blocking=False)
            try:
                seq = server.development.store.show(workspace,sid)['sequence']
                query=f'?session_id={sid}&after_sequence={seq}&wait_ms=1500'
                with ThreadPoolExecutor(max_workers=2) as pool:
                    readers=[pool.submit(request,server,workspace,'dev-events',query=query) for _ in range(2)]
                    time.sleep(.15)
                    status,snapshot = _request(server,prefix+'run-snapshot?run_id='+value['run_id'])
                    assert status == 200 and snapshot['run_id'] == value['run_id']
                    assert server.snapshots
                    started=time.monotonic()
                    status,stop = _request(server,prefix+'run-cancel',dict(run_id=value['run_id'],expected_attempt=1))
                    assert status == 200 and time.monotonic()-started < 3
                    assert stop['state']['cancel_requested_at']
                    assert server.development.store.turn(turn['id'])['stop_at'] is None
                    assert all(item.result()[0] == 200 for item in readers)
                status,stopped=request(server,workspace,'dev-cancel',dict(session_id=sid,turn_id=turn['id'],request_id='stop-chat'))
                assert status == 200 and stopped['state']=='stopping'
            finally: server.workers.release()
            assert wait_turn(server.development,turn['id'])['cleanup'] == 'complete'
        done=wait(root,value['run_id'],timeout=20)
        assert done['status']=='cancelled' and done['state']['execution_stopped']
        assert sum(o['result'] is not None for o in done['outputs']) == 1
    finally:
        if runs.show(root,value['run_id'])['status'] in runs.ACTIVE:
            runs.cancel(root,value['run_id']);wait(root,value['run_id'],timeout=20)


@pytest.mark.skipif('FORGE_CHROMIUM' not in os.environ, reason='FORGE_CHROMIUM is not configured')
def test_combined_browser_keeps_development_and_runtime_views(root, tmp_path, monkeypatch):
    from playwright.sync_api import sync_playwright,expect
    *_, _server, _ = _workbench_runtime_deps()
    config, registry, workspace, domain, envelope = combined_configuration(tmp_path, root, monkeypatch)
    value = _slow(root)
    try:
        _first_committed(root,value)
        with _server(registry=registry,enable_runs=True,development_config=config) as server, sync_playwright() as engine:
            browser=engine.chromium.launch(executable_path=os.environ['FORGE_CHROMIUM'],headless=True,args=['--no-sandbox','--disable-dev-shm-usage'])
            page=browser.new_page(viewport=dict(width=1440,height=1000));page.set_default_timeout(60000)
            errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
            page.goto(server.origin+'/#token='+server.token)
            page.get_by_role('button',name='开发',exact=True).click()
            assert not server.development.store.list(workspace)['sessions']
            page.get_by_label('开发要求').fill('normal combined fixture')
            page.get_by_role('button',name='发送',exact=True).click()
            page.wait_for_url('**/*development_session*')
            page.get_by_text('本轮已完成',exact=True).wait_for()
            assert len(server.development.store.list(workspace)['sessions'])==1
            shots=Path(os.environ.get('FORGE_COMBINED_SCREENSHOTS',str(tmp_path/'screenshots')));shots.mkdir(parents=True,exist_ok=True)
            for width in (1440,390,320):
                page.set_viewport_size(dict(width=width,height=1000))
                assert page.evaluate('document.documentElement.scrollWidth<=innerWidth+1')
                page.screenshot(path=str(shots/f'combined-development-{width}.png'),full_page=True)
            page.locator('.function-nav').get_by_role('button',name='运行监控',exact=True).click()
            assert page.evaluate('ForgeDevelopment.activeCount()') == 0
            page.locator('.wb-run-record[data-run=\"'+value['run_id']+'\"]').click()
            expect(page.locator('.wb-run-bar').get_by_label('运行记录')).to_have_value(value['run_id'])
            for width in (1440,390,320):
                page.set_viewport_size(dict(width=width,height=1000))
                assert page.evaluate('document.documentElement.scrollWidth<=innerWidth+1')
                page.screenshot(path=str(shots/f'combined-runtime-{width}.png'),full_page=True)
            page.get_by_role('button',name='停止',exact=True).focus();page.keyboard.press('Enter')
            expect(page.locator('.wb-run-bar .wb-tag')).to_have_text('已取消',timeout=60000)
            page.get_by_role('button',name='开发',exact=True).click()
            page.get_by_text('本轮已完成',exact=True).wait_for()
            assert len(server.development.store.list(workspace)['sessions'])==1
            assert not errors,errors
            browser.close()
        assert wait(root,value['run_id'],timeout=20)['state']['execution_stopped']
    finally:
        if runs.show(root,value['run_id'])['status'] in runs.ACTIVE:
            runs.cancel(root,value['run_id']);wait(root,value['run_id'],timeout=20)


# ==============================================================================
# Pure-Python Mock Third-Party Agent CLI & Unit Tests for `forge.runtime.session`
# ==============================================================================

_MOCK_CLI_SOURCE = """\
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

session_id = sys.argv[1]
turn_index = 0
steered = []

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\\n")
    sys.stdout.flush()

emit({"event": "session.started", "session_id": session_id, "pid": os.getpid()})

for raw_line in sys.stdin:
    raw_line = raw_line.strip()
    if not raw_line:
        continue
    msg = json.loads(raw_line)
    op = msg.get("op")
    if op == "steer":
        steered.append(msg.get("text", ""))
        continue
    if op != "turn":
        continue

    turn_index += 1
    spec = msg.get("prompt", "")
    try:
        action = json.loads(spec) if spec.startswith("{") else {"kind": "echo", "text": spec}
    except Exception:
        action = {"kind": "echo", "text": spec}

    kind = action.get("kind", "echo")

    if kind == "spawn_orphan_grandchild":
        # Intermediate child spawns a detached grandchild (new session) and exits immediately,
        # forcing the grandchild to be reparented to the dedicated subreaper.
        helper = (
            "import subprocess, sys; "
            "p = subprocess.Popen([sys.executable, '-B', '-c', 'import time; time.sleep(120)'], start_new_session=True); "
            "print(p.pid, flush=True)"
        )
        mid = subprocess.Popen([sys.executable, "-B", "-c", helper], stdout=subprocess.PIPE, text=True)
        grandchild_pid = int(mid.stdout.readline().strip())
        mid.wait(timeout=5)
        same_group = subprocess.Popen([sys.executable, "-B", "-c", "import time; time.sleep(120)"])
        emit({
            "event": "turn.completed",
            "session_id": session_id,
            "turn": turn_index,
            "pid": os.getpid(),
            "text": json.dumps({"grandchild_pid": grandchild_pid, "child_pid": same_group.pid}),
            "changed_files": [],
            "usage": {"turns": turn_index},
        })

    elif kind == "pre_tool_command":
        req_id = action.get("request_id", f"req-{turn_index}")
        emit({
            "event": "approval.requested",
            "request_id": req_id,
            "kind": "command",
            "command": action["command"],
        })
        decision_line = sys.stdin.readline()
        decision = json.loads(decision_line) if decision_line else {"allow": False}
        emit({
            "event": "turn.completed",
            "session_id": session_id,
            "turn": turn_index,
            "pid": os.getpid(),
            "text": json.dumps(decision),
            "changed_files": [],
            "usage": {"turns": turn_index},
        })

    elif kind == "write_file":
        rel = action["path"]
        content = action.get("content", "x = 1\\n")
        req_id = action.get("request_id", f"write-{turn_index}")
        if action.get("require_approval", True):
            emit({
                "event": "approval.requested",
                "request_id": req_id,
                "kind": "file_write",
                "paths": [rel],
            })
            decision = json.loads(sys.stdin.readline())
            if not decision.get("allow"):
                emit({
                    "event": "turn.completed",
                    "session_id": session_id,
                    "turn": turn_index,
                    "pid": os.getpid(),
                    "text": "rejected:" + decision.get("reason", ""),
                    "changed_files": [],
                    "usage": {"turns": turn_index},
                })
                continue
        target = Path.cwd() / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
        emit({"event": "file.changed", "paths": [rel]})
        emit({
            "event": "turn.completed",
            "session_id": session_id,
            "turn": turn_index,
            "pid": os.getpid(),
            "text": f"wrote:{rel}",
            "changed_files": [rel],
            "usage": {"turns": turn_index},
        })

    elif kind == "probe_readonly":
        read_ok = (Path.cwd() / action["project_file"]).read_text(encoding="utf-8").strip()
        ext_ok = Path(action["extra_file"]).read_text(encoding="utf-8").strip()
        write_blocked = False
        try:
            (Path.cwd() / "illegal_write.txt").write_text("nope", encoding="utf-8")
        except OSError:
            write_blocked = True
        private_blocked = False
        if action.get("private_file"):
            try:
                Path(action["private_file"]).read_text(encoding="utf-8")
            except OSError:
                private_blocked = True
        shim_dir = Path(os.environ.get("MOCK_SHIM_BIN", ""))
        shim_entries = sorted(p.name for p in shim_dir.iterdir()) if shim_dir.is_dir() else []
        emit({
            "event": "turn.completed",
            "session_id": session_id,
            "turn": turn_index,
            "pid": os.getpid(),
            "text": json.dumps({
                "read_ok": read_ok,
                "ext_ok": ext_ok,
                "write_blocked": write_blocked,
                "private_blocked": private_blocked,
                "shim_entries": shim_entries,
            }),
            "changed_files": [],
            "usage": {"turns": turn_index},
        })

    elif kind == "call_bridge":
        import socket as _sock
        shim_dir = Path(os.environ["MOCK_SHIM_BIN"]).parent
        token, turn_id, epoch = json.loads((shim_dir / "dep_control.json").read_text(encoding="utf-8"))
        endpoint = os.environ["DEMIFLOW_CONTROL_ENDPOINT"]
        if endpoint.startswith("127.0.0.1:"):
            conn = _sock.create_connection(("127.0.0.1", int(endpoint.split(":", 1)[1])), timeout=5)
        else:
            conn = _sock.socket(_sock.AF_UNIX, _sock.SOCK_STREAM)
            conn.settimeout(5)
            conn.connect(endpoint)
        with conn:
            req_frame = json.dumps({
                "token": token,
                "turn_id": turn_id,
                "epoch": epoch,
                "method": action["method"],
                "params": action.get("params") or {},
            }).encode("utf-8") + b"\\n"
            conn.sendall(req_frame)
            with conn.makefile("rb") as stream:
                resp = json.loads(stream.readline().decode("utf-8"))
        emit({
            "event": "turn.completed",
            "session_id": session_id,
            "turn": turn_index,
            "pid": os.getpid(),
            "text": json.dumps(resp),
            "changed_files": [],
            "usage": {"turns": turn_index},
        })

    elif kind == "run_shim":
        shim = Path(os.environ["MOCK_SHIM_BIN"]) / action["command"]
        done = subprocess.run([str(shim), *action["args"]], cwd=str(Path.cwd()), capture_output=True, text=True,
                              timeout=180)
        emit({
            "event": "turn.completed",
            "session_id": session_id,
            "turn": turn_index,
            "pid": os.getpid(),
            "text": json.dumps({"code": done.returncode, "stdout": done.stdout, "stderr": done.stderr[-4000:]}),
            "changed_files": [],
            "usage": {"turns": turn_index},
        })

    elif kind == "hang_tree":
        c1 = subprocess.Popen([
            sys.executable, "-I", "-B", "-c",
            "import subprocess, sys, time; "
            "subprocess.Popen([sys.executable, '-I', '-B', '-c', 'import time; time.sleep(120)']); "
            "time.sleep(120)",
        ])
        time.sleep(0.08)
        emit({"event": "message.delta", "delta": f"spawned:{c1.pid}"})
        time.sleep(120)

    else:
        emit({
            "event": "message.delta",
            "delta": f"turn={turn_index}:",
        })
        emit({
            "event": "turn.completed",
            "session_id": session_id,
            "turn": turn_index,
            "pid": os.getpid(),
            "text": f"turn={turn_index};pid={os.getpid()};steered={','.join(steered)};echo={action.get('text', '')}",
            "changed_files": [],
            "usage": {"turns": turn_index, "input_tokens": len(spec)},
        })
"""


class _MockSessionDriver(AgentSessionDriver):
    def __init__(
        self,
        process: Any,
        *,
        saved_session_id: str | None,
        on_event: Any,
    ) -> None:
        self._proc = process
        self._session_id = saved_session_id
        self._on_event = on_event
        self._write_lock = threading.Lock()
        self._events: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._reader = threading.Thread(target=self._read_stdout, daemon=True)
        self._reader.start()

    @property
    def session_id(self) -> str | None:
        return self._session_id

    def _read_stdout(self) -> None:
        try:
            while True:
                line = self._proc.stdout.readline()
                if not line:
                    self._events.put(None)
                    return
                row = json.loads(line.decode('utf-8'))
                self._events.put(row)
        except Exception:
            self._events.put(None)

    def _send_json(self, payload: dict[str, Any]) -> None:
        raw = (json.dumps(payload) + '\n').encode('utf-8')
        with self._write_lock:
            self._proc.stdin.write(raw)
            self._proc.stdin.flush()

    def start_or_resume(self, *, saved_session_id: str | None = None) -> str:
        msg = self._events.get(timeout=10.0)
        if msg is None or msg.get('event') != 'session.started':
            raise ForgeError('Mock Agent CLI failed to emit session.started', code='operation_failed')
        self._session_id = str(msg['session_id'])
        if self._on_event is not None:
            self._on_event(AgentEvent('session.started', {'session_id': self._session_id, 'pid': msg.get('pid')}))
        return self._session_id

    def send_turn(
        self,
        prompt: str,
        *,
        deadline: float | None = None,
        check_cancel: Any = None,
    ) -> AgentTurnOutput:
        self._send_json({'op': 'turn', 'prompt': prompt})
        while True:
            if check_cancel is not None:
                check_cancel()
            wait_s = 0.05
            if deadline is not None:
                rem = deadline - time.time()
                if rem <= 0:
                    raise TimeoutError('Mock driver turn deadline exceeded')
                wait_s = min(wait_s, max(0.01, rem))
            try:
                msg = self._events.get(timeout=wait_s)
            except queue.Empty:
                continue
            if msg is None:
                return AgentTurnOutput(
                    session_id=self._session_id or '',
                    output_text='',
                    interrupted=True,
                )
            ev = msg.get('event')
            if ev == 'message.delta':
                if self._on_event is not None:
                    self._on_event(AgentEvent('message.delta', {'delta': msg.get('delta', '')}))
            elif ev == 'approval.requested':
                if self._on_event is not None:
                    self._on_event(AgentEvent('approval.requested', {
                        'request_id': msg['request_id'],
                        'kind': msg['kind'],
                        'command': msg.get('command'),
                        'paths': msg.get('paths') or (),
                    }))
            elif ev == 'file.changed':
                if self._on_event is not None:
                    self._on_event(AgentEvent('file.changed', {'paths': msg.get('paths') or []}))
            elif ev == 'turn.completed':
                usage = dict(msg.get('usage') or {})
                if usage and self._on_event is not None:
                    self._on_event(AgentEvent('usage.observed', usage))
                if self._on_event is not None:
                    self._on_event(AgentEvent('turn.completed', {'session_id': msg['session_id']}))
                return AgentTurnOutput(
                    session_id=str(msg['session_id']),
                    output_text=str(msg.get('text', '')),
                    changed_files=tuple(msg.get('changed_files') or ()),
                    usage=usage,
                    interrupted=False,
                    raw_result=msg,
                )

    def steer(self, text: str) -> bool:
        self._send_json({'op': 'steer', 'text': text})
        return True

    def respond_approval(self, request_id: str, decision: dict[str, Any]) -> None:
        payload = dict(decision, request_id=request_id)
        self._send_json(payload)

    def close(self) -> None:
        pass


class _MockCliAdapter(AgentAdapter):
    name = 'mock_agent_cli'
    capabilities = AgentCapabilities(
        supports_resume=True,
        supports_compact=True,
        supports_pre_tool_approval=True,
        supports_steer=True,
        uses_rpc_model_broker=False,
    )

    def __init__(self, private_host_dir: Path | None = None) -> None:
        self._private_host_dir = private_host_dir

    def default_private_read_paths(self, config: dict[str, Any] | None = None) -> tuple[Path, ...]:
        if self._private_host_dir is not None:
            return (self._private_host_dir,)
        return ()

    def runtime_paths(self, config: dict[str, Any]) -> tuple[Path, ...]:
        extra = config.get('extra_runtime_dir')
        return (Path(extra),) if extra else ()

    def validate_installation(self, config: dict[str, Any]) -> dict[str, Any]:
        if config.get('invalid_binary'):
            raise ForgeError('Invalid mock CLI binary', code='not_found')
        return {'version': '1.0.0-mock'}

    def is_internal_helper_symlink(
        self,
        relative: Path,
        target: Path,
        executable: str | None,
    ) -> bool:
        return relative.parts == ('tmp', 'mock-helper') and bool(executable) and str(target) == str(executable)

    def prepare_launch(
        self,
        config: dict[str, Any],
        *,
        home: Path,
        cwd: Path,
        role: AgentRole = 'developer',
        project_python: Path | None = None,
        shim_bin: Path | None = None,
        model_boundary: dict[str, Any] | None = None,
        proxy_environment: dict[str, str] | None = None,
    ) -> AgentLaunchSpec:
        script = Path(home) / 'mock_cli_entry.py'
        script.write_text(_MOCK_CLI_SOURCE, encoding='utf-8')
        sid = str(config.get('session_id') or f'mock-session-{os.getpid()}')
        env = {
            'PATH': '/usr/bin:/bin',
            'LANG': 'C.UTF-8',
            'MOCK_SHIM_BIN': str(shim_bin) if shim_bin is not None else '',
        }
        return AgentLaunchSpec(
            agent_name=self.name,
            command=[sys.executable, '-I', '-B', str(script), sid],
            env=env,
            cwd=Path(cwd),
            private_home=Path(home),
            model=str(config.get('model') or 'mock-coder-v1'),
            version='1.0.0-mock',
        )

    def create_driver(
        self,
        process: Any,
        launch_spec: AgentLaunchSpec,
        config: dict[str, Any],
        *,
        saved_session_id: str | None = None,
        on_event: Any = None,
        on_approval: Any = None,
    ) -> AgentSessionDriver:
        _ = (launch_spec, config, on_approval)
        return _MockSessionDriver(process, saved_session_id=saved_session_id, on_event=on_event)

    def run_compaction(
        self,
        config: dict[str, Any],
        *,
        home: Path,
        cwd: Path,
        session_id: str,
        launch_fn: Any,
        proxy_environment: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        _ = (config, home, cwd, proxy_environment)
        proc = launch_fn([
            sys.executable, '-I', '-B', '-c',
            f'import json; print(json.dumps({{"compacted": True, "session_id": {session_id!r}}}))',
        ])
        out, _ = proc.communicate(timeout=10.0)
        return json.loads(out.decode('utf-8'))


@pytest.fixture
def mock_agent_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Path]:
    private_host_dir = tmp_path / 'host-agent-secret'
    private_host_dir.mkdir(mode=0o700)
    secret_file = private_host_dir / 'credentials.json'
    secret_file.write_text('{"api_key":"top-secret"}', encoding='utf-8')
    adapter = _MockCliAdapter(private_host_dir=private_host_dir)
    monkeypatch.setitem(agents_registry._ADAPTERS, adapter.name, adapter)
    project = tmp_path / 'project'
    project.mkdir()
    (project / 'notes.py').write_text('VALUE = 42\n', encoding='utf-8')
    return {
        'project': project,
        'private_host_dir': private_host_dir,
        'secret_file': secret_file,
    }


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _proc_ppid(pid: int) -> int | None:
    try:
        status = Path(f'/proc/{pid}/status').read_text(encoding='utf-8')
    except OSError:
        return None
    for line in status.splitlines():
        if line.startswith('PPid:'):
            return int(line.split()[1])
    return None


def test_subreaper_keeps_main_process_clean_and_reaps_orphan_grandchildren(mock_agent_env: dict[str, Path]) -> None:
    """(1) Main process never sets PR_SET_CHILD_SUBREAPER; dedicated subreaper adopts & reaps grandchildren."""
    assert get_child_subreaper() == 0

    options = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='trusted_local',
        agent='mock_agent_cli',
        agent_config={'session_id': 'sess-reap-check', 'model': 'mock-v1'},
    )
    lease_path = mock_agent_env['project'].parent / 'turn.unit'
    lease = os.open(lease_path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    fcntl.flock(lease, fcntl.LOCK_SH)  # the caller's unit lease, as a Workbench turn holds it
    info = os.fstat(lease)
    lease_identity = dict(device=info.st_dev, inode=info.st_ino)
    session = open_session(options, lease_fd=lease)
    os.close(lease)  # from here only the dedicated subreaper holds it
    assert isinstance(session, ManagedSession)
    # Main process MUST still have PR_GET_CHILD_SUBREAPER == 0 while session is active.
    assert get_child_subreaper() == 0

    subreaper_pid = session._supervisor.subreaper_pid  # type: ignore[attr-defined]
    assert subreaper_pid != os.getpid()

    result = session.send_turn(json.dumps({'kind': 'spawn_orphan_grandchild'}))
    assert not result.interrupted
    assert result.cleanup == 'active'
    spawned = json.loads(result.output_text)
    grandchild_pid = int(spawned['grandchild_pid'])
    child_pid = int(spawned['child_pid'])

    assert _pid_alive(grandchild_pid)
    assert _pid_alive(child_pid)
    # The orphaned detached grandchild must be reparented to the dedicated subreaper, NOT main process or init.
    assert _proc_ppid(grandchild_pid) == subreaper_pid
    assert not unit_stopped(lease_path, lease_identity)  # an orphan still runs, so the lease is held

    cleanup = session.close()
    assert cleanup == 'complete'
    assert unit_stopped(lease_path, lease_identity)  # released with the subreaper, after its whole tree
    assert get_child_subreaper() == 0
    assert not _pid_alive(grandchild_pid)
    assert not _pid_alive(child_pid)
    assert not _pid_alive(subreaper_pid)
    # Idempotent close returns the confirmed cleanup status.
    assert session.close() == 'complete'


def test_concurrent_close_returns_the_one_observed_shutdown_result(
    mock_agent_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A racing close() waits for the in-flight shutdown and never answers 'complete' by itself."""
    session = open_session(SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='trusted_local',
        agent='mock_agent_cli',
        agent_config={'session_id': 'sess-close-race', 'model': 'mock-v1'},
    ))
    supervisor = session._supervisor  # type: ignore[attr-defined]
    real_shutdown = supervisor.shutdown
    entered, release = threading.Event(), threading.Event()

    def slow_unconfirmed_shutdown(**kwargs: Any) -> str:
        entered.set()
        assert release.wait(10)
        real_shutdown(**kwargs)
        return 'unconfirmed'  # as if a descendant outlived the reap deadline

    monkeypatch.setattr(supervisor, 'shutdown', slow_unconfirmed_shutdown)
    results: list[str] = []
    first = threading.Thread(target=lambda: results.append(session.close()))
    first.start()
    try:
        assert entered.wait(10)
        second = threading.Thread(target=lambda: results.append(session.close()))
        second.start()
        second.join(0.3)
        assert second.is_alive() and results == []
    finally:
        release.set()
        first.join(10)
    second.join(10)
    assert results == ['unconfirmed', 'unconfirmed']
    assert session.close() == 'unconfirmed'
    assert session.cleanup_status == 'unconfirmed'
    shutil.rmtree(session._temp_root, ignore_errors=True)  # type: ignore[attr-defined]  # kept while unconfirmed


def test_close_nested_inside_its_own_shutdown_reports_unconfirmed(
    mock_agent_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = open_session(SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='trusted_local',
        agent='mock_agent_cli',
        agent_config={'session_id': 'sess-close-nested', 'model': 'mock-v1'},
    ))
    driver = session._driver  # type: ignore[attr-defined]
    real_close = driver.close
    nested: list[str] = []

    def close_from_inside() -> None:
        nested.append(session.close())  # same thread: no shutdown result exists yet
        real_close()

    monkeypatch.setattr(driver, 'close', close_from_inside)
    assert session.close() == 'complete'
    assert nested == ['unconfirmed']
    assert session.close() == 'complete'


def _unconfirmed_shutdowns(monkeypatch: pytest.MonkeyPatch) -> None:
    from demiflow.forge.runtime.session.subreaper import SubreaperSupervisor
    real_shutdown = SubreaperSupervisor.shutdown

    def unconfirmed(self: Any, **kwargs: Any) -> str:
        real_shutdown(self, **kwargs)
        return 'unconfirmed'  # as if a descendant outlived the reap deadline

    monkeypatch.setattr(SubreaperSupervisor, 'shutdown', unconfirmed)


def test_failed_open_reports_the_observed_cleanup_on_the_raised_error(
    mock_agent_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller holding a writer lease may release it only when the failed launch was reaped."""
    from demiflow.forge.runtime.session import handle
    from demiflow.forge.runtime.session.subreaper import SubreaperSupervisor

    options = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='trusted_local',
        agent='mock_agent_cli',
        agent_config={'session_id': 'sess-failed-open', 'model': 'mock-v1'},
    )
    with pytest.raises(ForgeError) as invalid:
        open_session(replace(options, role='bogus'))
    assert invalid.value.cleanup == 'complete'  # nothing was started

    def failed_handshake(self: Any, *, saved_session_id: str | None = None) -> str:
        raise ForgeError('Injected native handshake failure', code='operation_failed')

    subreapers: list[int] = []
    real_init = SubreaperSupervisor.__init__

    def recorded_init(self: Any, **kwargs: Any) -> None:
        real_init(self, **kwargs)
        subreapers.append(self.subreaper_pid)

    monkeypatch.setattr(_MockSessionDriver, 'start_or_resume', failed_handshake)
    monkeypatch.setattr(SubreaperSupervisor, '__init__', recorded_init)
    with pytest.raises(ForgeError, match='Injected native handshake failure') as reaped:
        open_session(options)
    assert reaped.value.cleanup == 'complete' and len(subreapers) == 1 and not _pid_alive(subreapers[0])

    roots: list[str] = []
    real_mkdtemp = handle.tempfile.mkdtemp

    def recorded_mkdtemp(**kwargs: Any) -> str:
        path = real_mkdtemp(**kwargs)
        if kwargs.get('prefix') == 'demiflow-session-':
            roots.append(path)
        return path

    monkeypatch.setattr(handle.tempfile, 'mkdtemp', recorded_mkdtemp)
    _unconfirmed_shutdowns(monkeypatch)
    with pytest.raises(ForgeError, match='Injected native handshake failure') as unknown:
        open_session(options)
    assert unknown.value.cleanup == 'unconfirmed'
    assert len(roots) == 1 and Path(roots[0]).is_dir()  # kept while unconfirmed, as close() does
    shutil.rmtree(roots[0])


def test_run_session_once_reports_the_close_result_never_a_default(
    mock_agent_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import demiflow.forge.runtime.session as session_package

    opened: list[Any] = []
    real_open = session_package.open_session
    monkeypatch.setattr(session_package, 'open_session', lambda *a, **kw: opened.append(real_open(*a, **kw)) or opened[-1])
    _unconfirmed_shutdowns(monkeypatch)
    result = run_session_once(SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='trusted_local',
        agent='mock_agent_cli',
        agent_config={'session_id': 'sess-once', 'model': 'mock-v1'},
    ), 'alpha')
    assert not result.interrupted and result.cleanup == 'unconfirmed'
    shutil.rmtree(opened[0]._temp_root)  # kept while unconfirmed


@pytest.mark.parametrize('mode', ['trusted_local', 'restricted'])
def test_open_session_reuses_same_process_and_session_id_across_multiple_turns(
    mock_agent_env: dict[str, Path],
    mode: str,
) -> None:
    """(2) Persistent `open_session` reuses the exact same child process and `session_id` across turns."""
    options = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode=mode,  # type: ignore[arg-type]
        agent='mock_agent_cli',
        agent_config={'session_id': f'sess-multi-{mode}', 'model': 'mock-multi'},
    )
    with open_session(options) as session:
        assert session.session_id == f'sess-multi-{mode}'
        assert session.agent_name == 'mock_agent_cli'
        if mode == 'restricted':
            assert session.sandbox_spec is not None
            assert str(mock_agent_env['private_host_dir']) in session.sandbox_spec.denied_paths
        else:
            assert session.sandbox_spec is None

        r1 = session.send_turn('alpha')
        assert session.steer('keep-concise') is True
        r2 = session.send_turn('beta')
        r3 = session.send_turn('gamma')

        assert r1.session_id == r2.session_id == r3.session_id == f'sess-multi-{mode}'
        assert r1.cleanup == r2.cleanup == r3.cleanup == 'active'
        assert not (r1.interrupted or r2.interrupted or r3.interrupted)

        meta1 = dict(item.split('=', 1) for item in r1.output_text.split(';'))
        meta2 = dict(item.split('=', 1) for item in r2.output_text.split(';'))
        meta3 = dict(item.split('=', 1) for item in r3.output_text.split(';'))
        assert (meta1['turn'], meta2['turn'], meta3['turn']) == ('1', '2', '3')
        assert meta1['pid'] == meta2['pid'] == meta3['pid']
        assert meta2['steered'] == 'keep-concise'

        compacted = session.compact()
        assert compacted == {'compacted': True, 'session_id': f'sess-multi-{mode}'}
    assert get_child_subreaper() == 0


@pytest.mark.parametrize('mode, opted_in, handed', [
    ('trusted_local', True, {'HTTPS_PROXY': 'http://fixture-proxy.invalid:8080'}),
    ('trusted_local', False, {}),
    ('restricted', True, {}),
])
def test_session_hands_the_client_only_its_opted_in_host_proxies(
    mock_agent_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    opted_in: bool,
    handed: dict[str, str],
) -> None:
    """`runtime.session` computes the client's proxy environment and hands it to the adapter's launch."""
    for name in ('HTTP_PROXY', 'http_proxy', 'https_proxy', 'NO_PROXY', 'no_proxy'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv('HTTPS_PROXY', 'http://fixture-proxy.invalid:8080')
    seen: list[Any] = []
    prepare = _MockCliAdapter.prepare_launch

    def recording(self: _MockCliAdapter, config: dict[str, Any], **kwargs: Any) -> AgentLaunchSpec:
        seen.append(kwargs.get('proxy_environment'))
        return prepare(self, config, **kwargs)

    monkeypatch.setattr(_MockCliAdapter, 'prepare_launch', recording)
    options = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode=mode,  # type: ignore[arg-type]
        agent='mock_agent_cli',
        agent_config={'session_id': f'sess-proxy-{mode}', 'model': 'mock-v1', 'inherit_proxy': opted_in},
    )
    with open_session(options):
        assert seen == [handed]


def test_is_compatible_rejects_project_python_read_roots_and_closed_handle(
    tmp_path: Path,
    mock_agent_env: dict[str, Path],
) -> None:
    """(3) `is_compatible` returns False when `project_python`, `read_roots`, or liveness changes."""
    venv_a = tmp_path / 'venv_a' / 'bin'; venv_a.mkdir(parents=True)
    fake_py_a = venv_a / 'python'
    fake_py_a.write_text('#!/bin/sh\nexec ' + sys.executable + ' "$@"\n', encoding='utf-8')
    fake_py_a.chmod(0o755)
    venv_b = tmp_path / 'venv_b' / 'bin'; venv_b.mkdir(parents=True)
    fake_py_b = venv_b / 'python'
    fake_py_b.write_text('#!/bin/sh\nexec ' + sys.executable + ' "$@"\n', encoding='utf-8')
    fake_py_b.chmod(0o755)

    read_a = tmp_path / 'data_a'; read_a.mkdir()
    read_b = tmp_path / 'data_b'; read_b.mkdir()

    base_opts = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='restricted',
        agent='mock_agent_cli',
        project_python=fake_py_a,
        read_roots=(read_a,),
    )
    session = open_session(base_opts)
    try:
        assert session.compatibility_fingerprint
        assert session.is_compatible(base_opts) is True
        # Identical values via fresh SessionOptions instance -> True
        assert session.is_compatible(replace(base_opts)) is True

        # project_python changes -> False
        assert session.is_compatible(replace(base_opts, project_python=fake_py_b)) is False
        assert session.is_compatible(replace(base_opts, project_python=None)) is False

        # read_roots changes -> False
        assert session.is_compatible(replace(base_opts, read_roots=(read_b,))) is False
        assert session.is_compatible(replace(base_opts, read_roots=(read_a, read_b))) is False
        assert session.is_compatible(replace(base_opts, read_roots=())) is False

        # role / mode / direct_network / denied_paths changes -> False
        assert session.is_compatible(replace(base_opts, role='readonly')) is False
        assert session.is_compatible(replace(base_opts, mode='trusted_local')) is False
        assert session.is_compatible(replace(base_opts, direct_network=True)) is False
        assert session.is_compatible(replace(base_opts, denied_paths=(tmp_path / 'denied',))) is False
    finally:
        assert session.close() == 'complete'

    # Closed handle is no longer compatible even with identical options.
    assert session.is_compatible(base_opts) is False


def test_on_pre_tool_interception_and_on_post_write_diagnostics_callbacks(
    mock_agent_env: dict[str, Path],
) -> None:
    """(4) `on_pre_tool` intercepts/approves tool calls and `on_post_write` emits `item.updated` diagnostics."""
    observed_events: list[AgentEvent] = []
    intercepted: list[ToolInterceptRequest] = []
    post_write_calls: list[tuple[str, ...]] = []

    def on_pre_tool(req: ToolInterceptRequest) -> ToolInterceptDecision:
        intercepted.append(req)
        if req.kind == 'command' and req.command and '.forge' in req.command:
            return ToolInterceptDecision(
                allow=False,
                reason='Protected directory modification blocked',
                guidance='Use `demiflow forge layout` instead.',
            )
        return ToolInterceptDecision(allow=True)

    def on_post_write(paths: tuple[str, ...]) -> list[dict[str, Any]]:
        post_write_calls.append(paths)
        return [{'rule': 'DF-CHECK-01', 'path': paths[0], 'detail': 'Flow entry not registered'}]

    callbacks = SessionCallbacks(
        on_event=observed_events.append,
        on_pre_tool=on_pre_tool,
        on_post_write=on_post_write,
    )
    options = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='restricted',
        agent='mock_agent_cli',
    )
    with open_session(options) as session:
        # Turn 1: dangerous command intercepted and denied with guidance.
        r_deny = session.send_turn(
            json.dumps({'kind': 'pre_tool_command', 'command': 'rm -rf .forge', 'request_id': 'cmd-1'}),
            callbacks=callbacks,
        )
        decision_seen = json.loads(r_deny.output_text)
        assert decision_seen == {
            'allow': False,
            'reason': 'Protected directory modification blocked',
            'guidance': 'Use `demiflow forge layout` instead.',
            'request_id': 'cmd-1',
        }
        assert len(intercepted) == 1
        assert intercepted[0].kind == 'command'
        assert intercepted[0].command == 'rm -rf .forge'

        # Turn 2: compliant file write approved -> file.changed triggers on_post_write -> item.updated emitted.
        observed_events.clear()
        r_write = session.send_turn(
            json.dumps({'kind': 'write_file', 'path': 'flows/demo.py', 'content': 'ANSWER = 7\n', 'request_id': 'w-1'}),
            callbacks=callbacks,
        )
        assert r_write.changed_files == ('flows/demo.py',)
        assert (mock_agent_env['project'] / 'flows' / 'demo.py').read_text(encoding='utf-8') == 'ANSWER = 7\n'
        assert post_write_calls == [('flows/demo.py',)]
        diag_events = [e for e in observed_events if e.kind == 'item.updated']
        assert diag_events == [
            AgentEvent('item.updated', {'diagnostics': [{'rule': 'DF-CHECK-01', 'path': 'flows/demo.py', 'detail': 'Flow entry not registered'}]})
        ]

        # Turn 3: without `on_pre_tool`, `approval.requested` is forwarded to `on_event` for manual `approve()`.
        manual_events: list[AgentEvent] = []

        def on_manual_event(ev: AgentEvent) -> None:
            manual_events.append(ev)
            if ev.kind == 'approval.requested':
                threading.Thread(
                    target=lambda: session.approve(ev.payload['request_id'], {'allow': True, 'reason': 'manual-ok', 'guidance': ''}),
                    daemon=True,
                ).start()

        r_manual = session.send_turn(
            json.dumps({'kind': 'pre_tool_command', 'command': 'pytest -q', 'request_id': 'manual-1'}),
            callbacks=SessionCallbacks(on_event=on_manual_event),
        )
        assert any(e.kind == 'approval.requested' for e in manual_events)
        assert json.loads(r_manual.output_text)['allow'] is True


@pytest.mark.parametrize('mode', ['restricted', 'trusted_local'])
def test_run_session_once_readonly_enforces_sandbox_and_timeout_kills_process_tree(
    tmp_path: Path,
    mock_agent_env: dict[str, Path],
    mode: str,
) -> None:
    """(5) `run_session_once(..., role='readonly')` enforces read-only scope and kills entire PGID tree on timeout."""
    extra_read = tmp_path / 'readonly_ref'
    extra_read.mkdir()
    extra_file = extra_read / 'ref.txt'
    extra_file.write_text('REF_OK', encoding='utf-8')

    if mode == 'restricted':
        probe_opts = SessionOptions(
            project_root=mock_agent_env['project'],
            role='readonly',
            mode='restricted',
            read_roots=(extra_read,),
             turn_timeout_seconds=15.0,
            agent='mock_agent_cli',
        )
        probe_res = run_session_once(
            probe_opts,
            json.dumps({
                'kind': 'probe_readonly',
                'project_file': 'notes.py',
                'extra_file': str(extra_file),
                'private_file': str(mock_agent_env['secret_file']),
            }),
        )
        assert not probe_res.interrupted
        assert probe_res.cleanup == 'complete'
        facts = json.loads(probe_res.output_text)
        assert facts['read_ok'] == 'VALUE = 42'
        assert facts['ext_ok'] == 'REF_OK'
        assert facts['write_blocked'] is True
        assert facts['private_blocked'] is True
        # Only `demiflow` shim is exposed in readonly role (never python/python3/pytest).
        assert facts['shim_entries'] == ['demiflow']

    # Now verify timeout kills the entire spawned process tree and reaps all descendants.
    observed_host_pids: list[int] = []
    timeout_events: list[AgentEvent] = []

    timeout_opts = SessionOptions(
        project_root=mock_agent_env['project'],
        role='readonly',
        mode=mode,  # type: ignore[arg-type]
        read_roots=(extra_read,),
        turn_timeout_seconds=0.45,
        agent='mock_agent_cli',
    )

    # Capture host descendant PIDs under the session's dedicated subreaper as soon as the tree spawns.
    orig_open = open_session

    def _tracking_open(opts: SessionOptions, callbacks: SessionCallbacks | None = None, *,
                       lease_fd: int | None = None) -> ManagedSession:
        sess = orig_open(opts, callbacks=callbacks, lease_fd=lease_fd)
        sub_pid = sess._supervisor.subreaper_pid  # type: ignore[attr-defined]

        def _wrapped_event(ev: AgentEvent) -> None:
            if ev.kind == 'message.delta':
                observed_host_pids.extend(_descendant_pids(sub_pid))
            timeout_events.append(ev)

        sess._default_callbacks = SessionCallbacks(on_event=_wrapped_event)  # type: ignore[attr-defined]
        return sess

    import demiflow.forge.runtime.session as session_pkg
    orig_pkg_open = session_pkg.open_session
    session_pkg.open_session = _tracking_open  # type: ignore[assignment]
    try:
        t0 = time.monotonic()
        res: TurnResult = run_session_once(timeout_opts, json.dumps({'kind': 'hang_tree'}))
        elapsed = time.monotonic() - t0
    finally:
        session_pkg.open_session = orig_pkg_open  # type: ignore[assignment]

    assert elapsed < 5.0
    assert res.interrupted is True
    assert res.cleanup == 'complete'
    assert get_child_subreaper() == 0
    assert len(observed_host_pids) >= 2, f'Expected active child+grandchild process tree, saw {observed_host_pids}'
    for host_pid in set(observed_host_pids):
        assert not _pid_alive(host_pid), f'Process {host_pid} survived readonly timeout kill!'
    assert any(e.kind == 'error' and e.payload.get('code') == 'timeout' for e in timeout_events)


def test_session_cancel_interrupts_active_turn_and_reaps_process_tree(
    mock_agent_env: dict[str, Path],
) -> None:
    """Mid-turn `session.cancel()` gracefully/forcibly stops PGID and returns `interrupted=True, cleanup='complete'`."""
    options = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='restricted',
        agent='mock_agent_cli',
        turn_timeout_seconds=60.0,
    )
    observed_pids: list[int] = []
    with open_session(options) as session:
        sub_pid = session._supervisor.subreaper_pid  # type: ignore[attr-defined]

        def on_event(ev: AgentEvent) -> None:
            if ev.kind == 'message.delta':
                observed_pids.extend(_descendant_pids(sub_pid))
                threading.Thread(target=session.cancel, daemon=True).start()

        t0 = time.monotonic()
        res = session.send_turn(
            json.dumps({'kind': 'hang_tree'}),
            callbacks=SessionCallbacks(on_event=on_event),
        )
        elapsed = time.monotonic() - t0

    assert elapsed < 5.0
    assert res.interrupted is True
    assert res.cleanup == 'complete'
    assert len(observed_pids) >= 2
    for pid in set(observed_pids):
        assert not _pid_alive(pid)
    assert get_child_subreaper() == 0


def test_session_registry_helpers_and_cross_turn_update_bridge_handlers(
    tmp_path: Path,
    mock_agent_env: dict[str, Path],
) -> None:
    """Verify client-neutral session registry helpers in `runtime.session` and `update_bridge_handlers`."""
    rt_dir = tmp_path / 'mock-runtime-dir'
    rt_dir.mkdir()

    assert 'mock_agent_cli' in list_session_agents()
    assert resolve_session_agent({'mock_agent_cli': {'model': 'm1'}}) == 'mock_agent_cli'
    priv = all_session_private_paths()
    assert all(isinstance(item, str) for item in priv)
    assert str(mock_agent_env['private_host_dir']) in priv

    caps = session_agent_capabilities('mock_agent_cli')
    assert caps is not None and caps.supports_resume is True and caps.supports_pre_tool_approval is True
    assert session_agent_capabilities('unregistered_agent_xyz') is None

    assert validate_session_agent('mock_agent_cli', {}) is None
    assert validate_session_agent('unregistered_agent_xyz', {'invalid_binary': True}) is None
    with pytest.raises(ForgeError, match='Invalid mock CLI binary'):
        validate_session_agent('mock_agent_cli', {'invalid_binary': True})

    assert session_agent_runtime_paths('mock_agent_cli', {'extra_runtime_dir': str(rt_dir)}) == (str(rt_dir),)
    assert session_agent_runtime_paths('unregistered_agent_xyz', {'extra_runtime_dir': str(rt_dir)}) == ()

    assert is_session_helper_symlink(
        Path('tmp/mock-helper'),
        Path('/opt/mock/bin'),
        {'mock_agent_cli': '/opt/mock/bin'},
    ) is True
    assert is_session_helper_symlink(
        Path('tmp/other-link'),
        Path('/opt/mock/bin'),
        {'mock_agent_cli': '/opt/mock/bin'},
    ) is False

    # Open a warm restricted session with empty bridge_handlers={}, then rebind handlers across turns.
    warm_opts = SessionOptions(
        project_root=mock_agent_env['project'],
        role='developer',
        mode='restricted',
        agent='mock_agent_cli',
        bridge_handlers={},
    )
    with open_session(warm_opts) as session:
        # Before update_bridge_handlers: forge/review is unavailable on this turn.
        r0 = session.send_turn(json.dumps({'kind': 'call_bridge', 'method': 'forge/review', 'params': {'goal': 'g0'}}))
        assert 'error' in json.loads(r0.output_text)

        # Turn 1: bind tid-1 review, projects catalog, and custom handler.
        session.update_bridge_handlers({
            'forge/review': lambda params: {'tid': 'turn-1', 'goal': params.get('goal')},
            'forge/projects': lambda params: {'projects': ['proj-alpha'], 'filter': params.get('q')},
            'custom/ping': lambda params: {'pong': params.get('seq')},
        })
        r1_rev = session.send_turn(json.dumps({'kind': 'call_bridge', 'method': 'forge/review', 'params': {'goal': 'check-1'}}))
        assert json.loads(r1_rev.output_text) == {'result': {'tid': 'turn-1', 'goal': 'check-1'}}

        r1_cat = session.send_turn(json.dumps({'kind': 'call_bridge', 'method': 'forge/projects', 'params': {'q': 'a'}}))
        assert json.loads(r1_cat.output_text) == {'result': {'projects': ['proj-alpha'], 'filter': 'a'}}

        r1_ext = session.send_turn(json.dumps({'kind': 'call_bridge', 'method': 'custom/ping', 'params': {'seq': 1}}))
        assert json.loads(r1_ext.output_text) == {'result': {'pong': 1}}

        # Turn 2: rebind to tid-2 handlers on the exact same running session without restarting.
        session.update_bridge_handlers({
            'forge/review': lambda params: {'tid': 'turn-2', 'goal': params.get('goal')},
        })
        r2_rev = session.send_turn(json.dumps({'kind': 'call_bridge', 'method': 'forge/review', 'params': {'goal': 'check-2'}}))
        assert json.loads(r2_rev.output_text) == {'result': {'tid': 'turn-2', 'goal': 'check-2'}}
        assert r2_rev.session_id == r0.session_id


def test_session_vendors_a_package_staged_in_the_agents_private_home(
    mock_agent_env: dict[str, Path], tmp_path: Path,
) -> None:
    """`forge dep vendor` accepts a package the agent staged in its own private HOME (which holds its $TMPDIR)
    although the host denies the state area around that HOME: the session hands its bridge the agent's HOME."""
    from demiflow.forge.project import initialize_project

    root = tmp_path / 'vendor-project'
    initialize_project(root, name='vendor_tmpdir_session')
    (root / 'pyproject.toml').write_text(
        '[tool.demiflow.packages]\nhelper_pkg = {source = "vendored", path = "packages/helper_pkg"}\n',
        encoding='utf-8',
    )
    state_root = tmp_path / 'state'
    home = state_root / 'turns' / 't1' / 'provider'
    home.mkdir(parents=True, mode=0o700)
    # Opening the session clears HOME/tmp, so stage beside it as the agent would during its turn.
    staged = home / 'staging' / 'helper_pkg'
    staged.mkdir(parents=True)
    (staged / '__init__.py').write_text('VALUE = 7\n', encoding='utf-8')
    options = SessionOptions(
        project_root=root,
        role='developer',
        mode='trusted_local',
        agent='mock_agent_cli',
        agent_config={'session_id': 'sess-vendor', 'model': 'mock-v1', '_session_home': str(home)},
        denied_paths=(state_root,),
    )
    with open_session(options) as session:
        turn = session.send_turn(json.dumps({'kind': 'call_bridge', 'method': 'forge/dep', 'params': {
            'action': 'vendor', 'name': 'helper_pkg', 'source': str(staged)}}))
    assert 'error' not in json.loads(turn.output_text), turn.output_text
    assert (root / 'packages' / 'helper_pkg' / '__init__.py').read_text(encoding='utf-8') == 'VALUE = 7\n'


def test_runtime_session_strict_architecture_boundaries() -> None:
    """Verify `demiflow/forge/runtime/session/` respects all import and client-neutrality red lines."""
    session_dir = Path(agents_registry.__file__).resolve().parent.parent / 'session'
    forbidden_prefixes = (
        'demiflow.forge.development',
        'demiflow.forge.pipeline_check',
        'demiflow.forge.development.guard',
        'demiflow.forge.review',
        'demiflow.forge.runs',
        'demiflow.workbench',
    )
    forbidden_rel = {'development', 'pipeline_check', 'project_guard', 'review', 'runs', 'workbench'}

    for py_file in sorted(session_dir.glob('*.py')):
        source = py_file.read_text(encoding='utf-8')
        tree = ast.parse(source, filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_prefixes), f'{py_file.name} imports {alias.name}'
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ''
                assert not mod.startswith(forbidden_prefixes), f'{py_file.name} imports from {mod}'
                if node.level >= 2:
                    top = mod.split('.')[0] if mod else ''
                    assert top not in forbidden_rel, f'{py_file.name} relative-imports {mod}'
                    for alias in node.names:
                        assert alias.name not in forbidden_rel, f'{py_file.name} relative-imports {alias.name}'
        if py_file.name != 'contracts.py':
            lowered = source.lower()
            assert 'codex' not in lowered, f'Hardcoded client name in {py_file.name}'
            assert 'deepseek' not in lowered, f'Hardcoded client name in {py_file.name}'


def test_session_control_channel_registers_flow_through_development_callback(mock_agent_env: dict[str, Path]) -> None:
    """`forge register` over the session control channel runs `development`'s check-gated registration callback."""
    from demiflow.forge.development import build_development_callbacks
    from demiflow.forge.project import initialize_project, load_project

    root = mock_agent_env['project']
    initialize_project(root, existing=True)
    (root / 'flows').mkdir()
    (root / 'flows' / 'demo.py').write_text(
        'from demiflow import data\n\ndef run():\n    return data.range(2).count()\n', encoding='utf-8')
    options = SessionOptions(
        project_root=root,
        role='developer',
        mode='restricted',
        agent='mock_agent_cli',
        bridge_handlers={},
    )
    request = json.dumps({'kind': 'call_bridge', 'method': 'forge/layout',
                          'params': {'action': 'register_flow', 'entry': 'flows/demo.py:run'}})
    with open_session(options) as session:
        without_callback = json.loads(session.send_turn(request).output_text)
        assert 'not available' in without_callback['error']['message']
        assert load_project(root)[1]['entries'] == {}
        turn = session.send_turn(request, callbacks=build_development_callbacks(root))
    answer = json.loads(turn.output_text)['result']
    assert answer['status'] == 'registered' and answer['params'] == 'configs/demo.json'
    assert load_project(root)[1]['entries'] == {'flows/demo.py:run': ['configs/demo.json']}
    assert 'configs/demo.json' in turn.authorized_paths


def test_trusted_local_session_cli_registration_survives_the_end_of_turn_guard(mock_agent_env: dict[str, Path]) -> None:
    """In a trusted_local session, `demiflow forge register` goes through the host turn and is kept by its guard."""
    from demiflow.forge.development import run_development_turn
    from demiflow.forge.project import initialize_project, load_project

    root = mock_agent_env['project']
    initialize_project(root, existing=True)
    (root / 'flows').mkdir()
    (root / 'flows' / 'demo.py').write_text(
        'from demiflow import data\n\ndef run():\n    return data.range(2).count()\n', encoding='utf-8')
    options = SessionOptions(project_root=root, role='developer', mode='trusted_local', agent='mock_agent_cli',
                             bridge_handlers={})
    request = json.dumps({'kind': 'run_shim', 'command': 'demiflow',
                          'args': ['forge', 'register', '--root', '.', '--entry', 'flows/demo.py:run', '--json']})
    violations: list[str] = []
    with open_session(options) as session:
        outcome = run_development_turn(root, request, session=session, inspect=False, on_violation=violations.extend)
    shell = json.loads(outcome['turn_result'].output_text)
    assert shell['code'] == 0, shell
    assert json.loads(shell['stdout'])['status'] == 'registered'
    assert violations == [] and outcome['protected_violations'] == []
    assert load_project(root)[1]['entries'] == {'flows/demo.py:run': ['configs/demo.json']}


def test_registration_over_the_control_channel_survives_the_end_of_turn_guard(mock_agent_env: dict[str, Path]) -> None:
    """A turn that registers through `forge register` keeps workspace.json; the guard does not restore it."""
    from demiflow.forge.development import run_development_turn
    from demiflow.forge.project import initialize_project, load_project

    root = mock_agent_env['project']
    initialize_project(root, existing=True)
    (root / 'flows').mkdir()
    (root / 'flows' / 'demo.py').write_text(
        'from demiflow import data\n\ndef run():\n    return data.range(2).count()\n', encoding='utf-8')
    options = SessionOptions(
        project_root=root,
        role='developer',
        mode='restricted',
        agent='mock_agent_cli',
        bridge_handlers={},
    )
    request = json.dumps({'kind': 'call_bridge', 'method': 'forge/layout',
                          'params': {'action': 'register_flow', 'entry': 'flows/demo.py:run'}})
    violations: list[str] = []
    with open_session(options) as session:
        outcome = run_development_turn(root, request, session=session, inspect=False, on_violation=violations.extend)
    assert json.loads(outcome['turn_result'].output_text)['result']['status'] == 'registered'
    assert violations == [] and outcome['protected_violations'] == []
    assert load_project(root)[1]['entries'] == {'flows/demo.py:run': ['configs/demo.json']}
