"""Forge owns engineering turn decisions, guardrails, and same-session rework loops.

 Coding Agent harnesses own model/tool loops via `demiflow.forge.runtime.session`;
this module has zero knowledge of a browser, conversation database, or specific Agent CLI.
"""
from __future__ import annotations

from contextlib import nullcontext
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shlex
import time
from typing import Any, Callable, Sequence
from uuid import uuid4

from ..platform import content_digest
from ..platform_environment import read_bounded
from ..project import ASSET_DIRS
from ..project_io import _CONTROL_FILES
from ..review import MAX_GOAL_BYTES, MAX_REVIEW_CALLS, REVIEW_SECONDS, review_project
from ..review.activity import ReviewActivity, tool_command
from ..runtime import session as _session_mod
from ..runtime.env import redact_dependency_urls
from ..runtime.session import (
    ManagedSession,
    SessionCallbacks,
    SessionOptions,
    ToolInterceptDecision,
    ToolInterceptRequest,
    TurnResult,
    resolve_session_agent,
)
from ..runtime.session.contracts import AgentEvent
from ..schema import ForgeError, canonical, diagnostic
from .check import check_project, quick_check_file, register_flow, result as check_result
from .guard import (
    apply_control_writes,
    capture_protected_files,
    enforce_protected_files,
    prepare_control_writes,
)
from .testing_evidence import RunLedger

REVIEW_PROGRESS_TEXT = '正在执行回合后静态检查与独立评审… 评审完成前本轮尚未定稿'

# Provider events that occur only inside an active turn; observing one proves the author received its input.
TURN_OUTPUT_EVENTS = frozenset({
    'message.delta', 'message.completed', 'item.updated', 'tool.started', 'tool.completed',
    'file.changed', 'approval.requested', 'turn.completed',
})
# Author cleanup states that admit a post-turn assessment. 'complete' is a confirmed close; 'active' is a live,
# idle session the host keeps for same-session rework, whose candidate is re-verified before any feedback.
# 'unconfirmed' (and the legacy 'unknown') never pass: its processes may still write.
_ASSESSABLE_CLEANUP = frozenset({'complete', 'active'})

_ROOT_OBSERVE_SKIP = frozenset({'workspace.json', 'AGENTS.md', 'PIPELINE_SPEC.md', *ASSET_DIRS})
_PROTECTED_EXACT = frozenset({'workspace.json', 'AGENTS.md', 'PIPELINE_SPEC.md', '.env', '.env.local'})
_PROTECTED_PREFIXES = ('.forge', 'packages')
_DESTRUCTIVE_DATA_TREES = frozenset({'data', 'runs'})

_GIT_HARD_RESET_RE = re.compile(r'(?:^|[;&|()\n])\s*git\s+(?:-\S+\s+)*reset\b[^;&|\n]*--hard\b')
_GIT_CLEAN_FORCE_RE = re.compile(r'(?:^|[;&|()\n])\s*git\s+(?:-\S+\s+)*clean\b[^;&|\n]*-[A-Za-z]*f')
_SHELL_MUTATE_VERBS = frozenset({
    'rm', 'rmdir', 'unlink', 'mv', 'cp', 'install', 'dd', 'truncate',
    'touch', 'mkdir', 'chmod', 'chown', 'ln', 'tee',
})


def has_code_changes(changes):
    """True when at least one non-documentation business code/config file changed."""
    code_dirs = {'flows', 'operators', 'prompts', 'configs', 'parameters', 'tests', 'src', 'lib', 'packages'}
    code_exts = {'.py', '.yaml', '.yml', '.json', '.toml', '.js', '.ts'}
    for change in changes or ():
        rel = str(change.get('path') or '').lstrip('/')
        if not rel:
            continue
        parts = rel.split('/')
        if parts[0] in code_dirs or (parts[0] == 'workflows' and Path(rel).suffix == '.json'):
            return True
        if len(parts) == 1 and Path(rel).suffix.lower() in code_exts:
            return True
    return False


def project_has_business_python(project_root, *, project_python=None) -> bool | None:
    """Return True if a business Python is configured in workbench or workspace.json, False if omitted, None if unavailable."""
    if isinstance(project_python, str) and project_python.strip():
        return True
    if not project_root:
        return None
    ws_file = Path(project_root) / 'workspace.json'
    if not ws_file.is_file():
        return None
    try:
        doc = json.loads(read_bounded(ws_file, 256 * 1024).decode('utf-8'))
    except (OSError, ValueError):
        return None
    if not isinstance(doc, dict):
        return None
    env = doc.get('environment') if isinstance(doc.get('environment'), dict) else {}
    py = doc.get('python') or env.get('python')
    return isinstance(py, str) and bool(py.strip())


def _protected_guidance(rel: str) -> str:
    clean = rel.strip('/')
    if clean == 'workspace.json':
        return (
            '登记 Flow 或参数请运行 `demiflow forge add flow --root . --register --entry FILE:FUNCTION [--params FILE]` '
            '或 `demiflow forge register --root . --entry FILE:FUNCTION [--params FILE]`（已登记的入口再给一个参数文件即追加，'
            '每对都会检查）；去掉参数文件或入口请运行 `demiflow forge unregister --root . --entry FILE:FUNCTION [--params FILE]`；'
            '登记工作流请运行 `demiflow forge add workflow --root . --register --path workflows/<name>.json`；'
            '参数改绑与清单整理请使用 `demiflow forge layout bind-params / slim-manifest --root .`。'
        )
    if clean == 'packages' or clean.startswith('packages/'):
        return (
            '受管源码包 `packages/` 禁止手工改动；请先在 `pyproject.toml` 的 `[tool.demiflow.packages]` 声明，'
            '再执行 `demiflow forge dep vendor --root . <NAME> <SOURCE>` 或 `demiflow forge dep remove --root . <NAME>`。'
        )
    if clean == '.env' or clean.startswith('.env.'):
        return '凭据文件 `.env*` 受 Forge 保护；同步非敏感变量名模板请运行 `demiflow forge layout sync-env-example --root . --var KEY`。'
    return '工程治理与状态文件（`.forge/` / `AGENTS.md` / `PIPELINE_SPEC.md`）受保护，请通过标准 `demiflow forge` 命令操作。'


def _normalize_project_rel(root: Path, raw_path: str) -> str | None:
    if not isinstance(raw_path, str) or not raw_path.strip():
        return None
    token = raw_path.strip().strip('\'"')
    if not token or token.startswith('-'):
        return None
    cand = Path(token)
    if cand.is_absolute():
        try:
            rel = cand.resolve(strict=False).relative_to(root.resolve(strict=False)).as_posix()
        except ValueError:
            try:
                rel = cand.relative_to(root).as_posix()
            except ValueError:
                return None
    else:
        norm = os.path.normpath(token).replace('\\', '/')
        if norm.startswith('../') or norm == '..':
            return None
        rel = norm
        while rel.startswith('./'):
            rel = rel[2:]
    return rel


def _is_protected_rel(rel: str | None) -> bool:
    if not rel or rel == '.':
        return False
    parts = Path(rel).parts
    if not parts:
        return False
    if rel in _PROTECTED_EXACT or parts[0] in _PROTECTED_PREFIXES:
        return True
    if len(parts) == 1 and parts[0].startswith('.env.') and parts[0] not in {'.env.example', '.env.sample'}:
        return True
    return False


def _is_forge_cli_segment(tokens: list[str]) -> bool:
    for idx, tok in enumerate(tokens):
        base = Path(tok).name
        if base == 'demiflow' and idx + 1 < len(tokens) and tokens[idx + 1] == 'forge':
            return True
        if tok == '-m' and idx + 2 < len(tokens) and tokens[idx + 1] in {'demiflow', 'demiflow.cli'} and tokens[idx + 2] == 'forge':
            return True
    return False


def _split_shell_segments(command: str) -> list[str]:
    return [seg.strip() for seg in re.split(r'(?:&&|\|\||[;\n|])', command) if seg.strip()]


def _inspect_pre_tool_command(root: Path, command: str) -> ToolInterceptDecision | None:
    if _GIT_HARD_RESET_RE.search(command) or _GIT_CLEAN_FORCE_RE.search(command):
        return ToolInterceptDecision(
            allow=False,
            reason='禁止执行 `git reset --hard` 或 `git clean -fd` 等破坏性 Git 操作，以保护既有未提交改动与项目历史。',
            guidance='请仅针对目标业务文件做精确编辑；清理明确的冗余非数据文件请使用 `demiflow forge layout remove-path --root . <PATH>`。',
        )

    for segment in _split_shell_segments(command):
        try:
            tokens = shlex.split(segment, posix=True)
        except ValueError:
            tokens = segment.split()
        if not tokens:
            continue
        if _is_forge_cli_segment(tokens):
            continue

        # Check shell redirections (`> target`, `>> target`, `1> target`).
        redirect_targets = re.findall(r'(?:^|\s)(?:\d?>>?)\s*([^\s;&|]+)', segment)
        for redir in redirect_targets:
            rel = _normalize_project_rel(root, redir)
            if _is_protected_rel(rel):
                return ToolInterceptDecision(
                    allow=False,
                    reason=f'禁止通过重定向直接写入受保护文件 `{rel}`。',
                    guidance=_protected_guidance(rel or ''),
                )
            if rel and Path(rel).parts[:1] and Path(rel).parts[0] in _DESTRUCTIVE_DATA_TREES:
                return ToolInterceptDecision(
                    allow=False,
                    reason=f'禁止直接重定向覆盖 `{rel}` 下的数据或历史运行资产。',
                    guidance='请通过 Pipeline 受管运行 `demiflow forge run` 产出数据，保留既有 `data/` 与 `runs/`。',
                )

        # Strip leading env assignments (`VAR=val cmd ...`).
        cmd_idx = 0
        while cmd_idx < len(tokens) and '=' in tokens[cmd_idx] and not tokens[cmd_idx].startswith('-'):
            cmd_idx += 1
        if cmd_idx >= len(tokens):
            continue
        verb = Path(tokens[cmd_idx]).name
        args = tokens[cmd_idx + 1:]

        # Check `find <dir> ... -delete`.
        if verb == 'find' and '-delete' in args:
            for arg in args:
                if arg.startswith('-'):
                    break
                rel = _normalize_project_rel(root, arg)
                if rel == '.' or (rel and Path(rel).parts[0] in _DESTRUCTIVE_DATA_TREES):
                    return ToolInterceptDecision(
                        allow=False,
                        reason=f'禁止使用 `find ... -delete` 删除 `{rel}` 下的数据或历史运行记录。',
                        guidance='请使用 `demiflow forge layout remove-path --root . <PATH>` 安全清理非数据冗余文件。',
                    )
                if _is_protected_rel(rel):
                    return ToolInterceptDecision(
                        allow=False,
                        reason=f'禁止删除受保护路径 `{rel}`。',
                        guidance=_protected_guidance(rel or ''),
                    )

        # Check inline `sed -i` / `perl -i`.
        in_place_edit = verb in {'sed', 'perl'} and any(a == '-i' or a.startswith('-i') for a in args)

        # Check inline python destructive rmtree/unlink/write on protected or data/runs paths.
        if verb.startswith('python') and '-c' in args:
            c_idx = args.index('-c')
            code_arg = args[c_idx + 1] if c_idx + 1 < len(args) else ''
            if re.search(r'(?:rmtree|unlink|remove)\s*\([^)]*(?:["\'/])(data|runs)(?:["\'/])', code_arg):
                return ToolInterceptDecision(
                    allow=False,
                    reason='禁止在脚本中破坏性删除 `data/` 或 `runs/` 目录。',
                    guidance='请保留既有数据与历史运行记录；受管清理请使用 `demiflow forge layout remove-path --root . <PATH>`。',
                )
            for prot in ('workspace.json', '.forge', 'packages', 'AGENTS.md', 'PIPELINE_SPEC.md', '.env'):
                if prot in code_arg and re.search(r'(?:write_text|write_bytes|open\s*\([^)]*["\'][wa]|unlink|rmtree|remove|replace)', code_arg):
                    return ToolInterceptDecision(
                        allow=False,
                        reason=f'禁止通过内联脚本直接修改受保护路径 `{prot}`。',
                        guidance=_protected_guidance(prot),
                    )

        if verb in _SHELL_MUTATE_VERBS or in_place_edit:
            is_delete = verb in {'rm', 'rmdir', 'unlink'}
            for idx_a, arg in enumerate(args):
                if arg.startswith('-'):
                    continue
                rel = _normalize_project_rel(root, arg)
                if is_delete and (rel == '.' or (rel and Path(rel).parts[0] in _DESTRUCTIVE_DATA_TREES)):
                    return ToolInterceptDecision(
                        allow=False,
                        reason=f'禁止破坏性删除 `{rel}`（`data/` 与 `runs/` 受保护）。',
                        guidance='请保留既有数据与历史运行资产；整理非数据冗余文件请使用 `demiflow forge layout remove-path --root . <PATH>`。',
                    )
                # For `cp src dst`, reading protected `src` (not the destination) is allowed; mutating dst or mv/rm is blocked.
                if verb == 'cp' and idx_a < len(args) - 1:
                    continue
                if _is_protected_rel(rel):
                    return ToolInterceptDecision(
                        allow=False,
                        reason=f'禁止直接修改受保护路径 `{rel}`。',
                        guidance=_protected_guidance(rel or ''),
                    )
    return None


def _table_resolver(run_result):
    if run_result is None:
        return None
    from demiflow.forge.table_bindings import make_resolver
    from demiflow.forge.project_workspace import table_binding
    return make_resolver(table_binding, run_result)


def build_development_callbacks(
    root: str | Path,
    *,
    run_result=None,
    protected_snapshot: dict[str, tuple[bytes, int]] | None = None,
    control_snapshot: dict[str, tuple[bytes, int]] | None = None,
    authorized_paths: Callable[[], Sequence[str]] | Sequence[str] = (),
    on_event: Callable[[AgentEvent], None] | None = None,
    on_violation: Callable[[list[str]], None] | None = None,
    on_quick_check: Callable[[str, list[dict[str, Any]]], None] | None = None,
    check_cancel: Callable[[], None] | None = None,
    on_test_run: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
) -> SessionCallbacks:
    """Build standard Forge `SessionCallbacks` (`on_pre_tool`, `on_post_write`, checked `register_flow`) for developer turns.

    `protected_snapshot` turns on the guard after each write. Control files the host publishes over the control
    channel (`forge register`, `forge add ... --register`) are recorded in `control_snapshot`, by default the
    same snapshot, so the guard that ends the turn keeps them. `on_test_run` records the pytest sessions the
    sandbox reports (`RunLedger.record`).
    """
    root_path = Path(root).absolute()

    def _current_authorized() -> Sequence[str]:
        return authorized_paths() if callable(authorized_paths) else authorized_paths

    def on_pre_tool(req: ToolInterceptRequest) -> ToolInterceptDecision:
        if req.command:
            decision = _inspect_pre_tool_command(root_path, req.command)
            if decision is not None:
                return decision
        for raw_p in req.paths or ():
            rel = _normalize_project_rel(root_path, raw_p)
            if _is_protected_rel(rel):
                return ToolInterceptDecision(
                    allow=False,
                    reason=f'`{rel}` 属于 Forge 受保护路径，禁止直接修改。',
                    guidance=_protected_guidance(rel or ''),
                )
            action = str((req.raw or {}).get('action') or '').lower()
            if action in {'delete', 'remove', 'unlink'} and rel and Path(rel).parts[0] in _DESTRUCTIVE_DATA_TREES:
                return ToolInterceptDecision(
                    allow=False,
                    reason=f'禁止删除 `{rel}` 下的数据或历史运行资产。',
                    guidance='请保留既有 `data/` 与 `runs/` 内容。',
                )
        return ToolInterceptDecision(allow=True)

    def on_post_write(written_paths: tuple[str, ...]) -> list[dict[str, Any]]:
        diagnostics: list[dict[str, Any]] = []
        reverted: set[str] = set()
        if protected_snapshot is not None:
            violations = enforce_protected_files(root_path, protected_snapshot, authorized=_current_authorized())
            if violations:
                reverted.update(violations)
                if on_violation is not None:
                    on_violation(list(violations))
                for rel in violations:
                    diagnostics.append(diagnostic(
                        'DF-02',
                        rel,
                        f'受保护路径 `{rel}` 未获授权的改动已自动还原。{_protected_guidance(rel)}',
                    ))
        seen: set[str] = set()
        for raw_p in written_paths or ():
            rel = _normalize_project_rel(root_path, raw_p)
            if not rel or rel in seen or rel in reverted or _is_protected_rel(rel):
                continue
            seen.add(rel)
            file_diags = quick_check_file(root_path, rel)
            if file_diags:
                diagnostics.extend(file_diags)
                if on_quick_check is not None:
                    on_quick_check(rel, file_diags)
        return diagnostics

    from functools import partial
    return SessionCallbacks(
        on_event=on_event,
        on_pre_tool=on_pre_tool,
        on_post_write=on_post_write,
        check_cancel=check_cancel,
        register_flow=partial(register_flow, table_resolver=_table_resolver(run_result)),
        control_snapshot=protected_snapshot if control_snapshot is None else control_snapshot,
        on_test_run=on_test_run,
    )


def _with_turn_sources(stored, current):
    """The session's observed sources with this turn's edits layered on top.

    A host records a turn's observed changes when the turn ends, but the turn is reviewed before that (its first
    review and any repair round). Without this turn's edits, a file edited in an earlier turn and again now still
    carries the earlier edit (the review then stops with "Source changed since the observed edit"), and a file first
    edited in this turn is left out of the review. Each file keeps its earliest recorded content as ``before``.
    """
    merged = dict(stored or {})
    for name, source in current.items():
        earlier = merged.get(name)
        merged[name] = dict(before=earlier['before'] if earlier else source['before'],
                            after_sha256=source['after_sha256'])
    return merged


_PLAN_INPUTS = ('flows/', 'operators/', 'prompts/', 'configs/', 'packages/')


def _plan_relevant(paths):
    """Whether a turn changed what a registered entry's execution plan is built from."""
    return any(p.startswith(_PLAN_INPUTS) or p in {'pyproject.toml', 'workspace.json'} for p in paths)


def build_rework_prompt(pipeline_checks, review_report, *, project_root=None, project_python=None,
                        protected_violations=(), tests=None):
    """Construct a bounded, deduplicated structured rework prompt for hard check failures or blocking findings.

    `tests` is the turn's test evidence (`RunLedger.evidence`) when the turn must carry it: a failing complete run,
    or no complete run after the last change, is reworked like a failed check.
    """
    issues = []
    for rel in (protected_violations or ()):
        issues.append(
            f"- [受保护文件拦截] `{rel}` 属于 Forge 受保护范围（`.env*` / `.forge/state.json` / `workspace.json` / `AGENTS.md` / `PIPELINE_SPEC.md` / `packages/`），"
            "开发助手不能直接修改，已自动还原；登记入口请使用 `demiflow forge add flow --root DIR --register --entry FILE:FUNCTION`，"
            "受管源码包请使用 `demiflow forge dep vendor/remove`，其他目录操作查询 `demiflow forge layout --help`。"
            "保留未获授权的项目规范、环境及受管依赖内容。"
        )
    if isinstance(pipeline_checks, dict):
        for key, label in (('native_flow', '原生数据流检查'), ('project_layout', '项目目录检查')):
            item = pipeline_checks.get(key)
            if isinstance(item, dict) and item.get('status') == 'failed':
                diags = item.get('diagnostics') or []
                if diags:
                    grouped = {}
                    for d in diags:
                        loc = (d.get('path') or '') + (f":{d['line']}" if d.get('line') else '')
                        rule = d.get('rule', 'ERROR')
                        detail = d.get('detail', '')
                        line = f"- [{label} · {rule}] {loc} {detail}".strip()
                        grouped[line] = grouped.get(line, 0) + 1
                    for line, count in grouped.items():
                        issues.append(f"{line}（共 {count} 处）" if count > 1 else line)
                else:
                    issues.append(f"- [{label}] 检查未通过，请排查并修复相关改动。")
    if isinstance(tests, dict) and tests.get('status') == 'failed':
        failing = '、'.join(d['detail'].removeprefix('测试未通过：') for d in tests.get('diagnostics') or ())
        issues.append(
            f"- [测试回执 · DF-07] 最后一次完整测试未通过：{tests.get('summary', '')}"
            + (f"；未通过的用例：{failing}" if failing else '')
            + "。请修复后在项目根目录重新完整运行 `python -m pytest`（或 `pytest`）。"
        )
    elif isinstance(tests, dict) and tests.get('status') == 'incomplete':
        issues.append(
            f"- [测试回执 · DF-07] 最后一次改动后没有跑完整测试：{tests.get('summary', '')}。"
            "请在项目根目录完整运行一次 `python -m pytest`（或 `pytest`），不加 `-k`/`-m`、不只跑部分文件或用例，"
            "通过后再交付；平台会自动记下这次运行的结果。"
        )
    if isinstance(review_report, dict) and review_report.get('status') == 'invalid' and review_report.get('current', True):
        seen_findings = set()
        for f in (review_report.get('findings') or []):
            if f.get('severity') != 'blocking':
                continue
            loc = (f.get('path') or '') + (f":{f['line']}" if f.get('line') else '')
            parts = [p for p in (f.get('trigger'), f.get('impact')) if p]
            sug = f"（建议：{f['suggestion']}）" if f.get('suggestion') else ''
            line = f"- [独立评审阻断] {loc} {' · '.join(parts)}{sug}".strip()
            if line in seen_findings:
                continue
            seen_findings.add(line)
            issues.append(line)
    if not issues:
        return None
    has_python = project_has_business_python(project_root, project_python=project_python)
    if has_python is False:
        header = (
            '[Forge 自动返工 1/1] 上一轮静态检查或独立评审发现以下阻断项，请直接修复并复跑 '
            'demiflow forge check --root . --json 确认清零后直接交付（该项目未配置业务 Python，无需探测宿主机环境或强行运行 pytest）：\n'
        )
    else:
        header = (
            '[Forge 自动返工 1/1] 上一轮静态检查或独立评审发现以下阻断项，请直接修复并复跑 '
            'demiflow forge check；项目测试验证仅使用项目明确的命令和业务 Python，不探测宿主解释器：\n'
        )
    prompt = header + '\n'.join(issues)
    if len(prompt.encode()) > 30000:
        raise ForgeError('完整阻断反馈超过30KB，自动修正未派发；请查看完整检查和评审报告后拆分修正范围。', code='resource_limit')
    return prompt


def review_requested(*, changes, auto_review, selection):
    """Discussion turns with no business code changes only run review when explicitly requested."""
    return selection is not None or (bool(auto_review) and has_code_changes(changes))


def candidate_identity(snapshot):
    return content_digest({name: (fact or {}).get('sha256') for name, fact in snapshot.items()})


def dependency_candidate_digest(root, *, allowed_roots=None, denied_paths=()):
    """Current content digest for declared project dependencies, including external local_ref trees."""
    from demiflow.forge.runtime.env.packages import declaration, inspect_dependencies
    if declaration(root) is None:
        return None
    inspected = inspect_dependencies(
        root,
        allowed_roots=allowed_roots,
        denied_paths=denied_paths,
        check_imports=False,
        check_environment=False,
        allow_partial=True,
    )
    return inspected['digest']


def feedback_current(root, options, author, *, allowed_roots=None, denied_paths=()):
    """Recheck the original author, project source tree, and declared dependencies before feedback transport."""
    from demiflow.forge.runtime.env.packages import declaration
    from ..source_snapshot import capture
    expected = options.get('author') or {}
    if any(expected.get(key) != author.get(key) for key in ('provider', 'session')):
        return False
    basis = options.get('candidate')
    if not isinstance(basis, dict):
        return False
    if candidate_identity(capture(root, basis['watch'], exclude=basis['exclude'])) != basis['digest']:
        return False
    try:
        if 'dependencies_digest' in basis:
            current_dep = dependency_candidate_digest(
                root, allowed_roots=allowed_roots, denied_paths=denied_paths,
            )
            if current_dep != basis['dependencies_digest']:
                return False
        else:
            config = declaration(root)
            if config is not None and any(
                item.get('source') == 'local_ref' for item in (config.get('packages') or {}).values()
            ):
                return False
    except (OSError, ValueError):
        return False
    return True


def _static_review_observation(source, check, definitions, stage):
    detail = dict(stage=stage, status=check['status'], diagnostic_count=check.get('diagnostic_count', 0))
    samples = {'diagnostics': check.get('diagnostics', ())[:4]}
    if source == 'project_layout':
        workflows = [dict(path=item['path'], status=item['status']) for item in definitions
                     if item['path'].startswith('workflows/') and 'status' in item]
        if workflows:
            detail['workflow_count'] = len(workflows)
            samples['workflow_checks'] = workflows[:4]
    detail.update({field: [] for field in samples})
    for field, rows in samples.items():
        for row in rows:
            detail[field].append(row)
            if len(canonical(detail)) > 2048:
                detail[field].pop()
    return dict(source=source, detail=canonical(detail).decode())


def _test_run_observation(tests):
    """What the reviewer reads of the turn's test evidence: the platform's pytest record bound to this candidate,
    with the tests it skipped or expected to fail and pytest's reason for each (``run.skipped_tests``)."""
    run = dict(tests.get('run') or {})
    detail = dict(status=tests['status'], kind=tests.get('kind'), summary=tests.get('summary', ''),
                  test_files=tests.get('test_files', 0), run=run or None,
                  basis='pytest results the platform recorded for the author run on this exact candidate source')
    while len(canonical(detail)) > 2048 and (run.get('failing') or run.get('skipped_tests')):
        key = 'skipped_tests' if len(run.get('skipped_tests') or ()) >= len(run.get('failing') or ()) else 'failing'
        run[key] = run[key][:-1]
    return dict(source='test_run', detail=canonical(detail).decode()[:2048])


def assess_turn(root, *, author, goal, run_result=None, changes=(), prior_sources=None, selection=None,
                auto_review=False, round=0, budget=None, reference=None, exclude=(),
                reviewer=None, check_cancel=None, source_current=None, protected_violations=(),
                project_python=None, submission=None, on_review=None, inspect=True, on_budget=None, observations=None,
                allowed_roots=None, denied_paths=(), on_progress=None, require_candidate=False,
                previous_review=None, reviewer_identity=None, tests=None):
    """Finish one engineering interval and produce a durable, candidate-bound next action.

    Serializes post-turn gate: protected-file violations -> `check_project` -> `review_project`.
    Discussion turns without business changes skip review unless explicitly requested (`selection`).
    `tests` is the turn's test evidence for its final candidate (`RunLedger.evidence`), None when the host collects
    none. A turn that changed code must carry a complete passing run on its final code; it is checked with the static
    checks, shown to the reviewer as a host observation, and reworked like a failed check when missing or failing.
    """
    if type(round) is not int or not 0 <= round <= 1:
        raise ForgeError('Invalid engineering repair round', code='invalid_request')
    root = Path(root).absolute()
    budget = dict(budget or dict(calls=MAX_REVIEW_CALLS, seconds=float(REVIEW_SECONDS)))
    receipt = dict(format='demiflow_forge_development_v1', id=submission or uuid4().hex,
                   root=str(root), author=dict(author), round=round, status='incomplete',
                   budget=budget, checks=None, review=None, feedback=None,
                   options=dict(auto_review=bool(auto_review), selection=selection))
    if check_cancel:
        check_cancel()
    if not (author.get('completed') and author.get('acknowledged') and author.get('cleanup') in _ASSESSABLE_CLEANUP):
        receipt['reason'] = '作者回合未完成、输入未确认或清理未确认。'
        return receipt
    want_review = review_requested(changes=changes, auto_review=auto_review, selection=selection)
    selected = {} if auto_review and has_code_changes(changes) else selection or {}
    paths = [item['path'] for item in changes]
    definitions = ()
    if inspect and (paths or want_review or protected_violations or require_candidate):
        if on_progress is not None:
            on_progress({
                'stage': 'static_check',
                'status': 'running',
                'round': round,
                'detail': REVIEW_PROGRESS_TEXT,
            })
        try:
            project_wide = any(p == 'pyproject.toml' or p.startswith('packages/') for p in paths)
            check = check_project(
                root,
                paths=paths if 0 < len(paths) <= 256 and not project_wide else (),
                reference=reference,
                exclude=exclude,
                include_hygiene=True,
                table_resolver=_table_resolver(run_result),
                python=project_python,
                allowed_roots=allowed_roots,
                denied_paths=denied_paths,
            )
            definitions = check.get('definitions', ())
            receipt['checks'] = {key: check[key] for key in (
                'status', 'native_flow', 'project_layout', 'catalog_id', 'rules_id',
                'source_digest', 'source_count', 'check_digest', 'coverage', 'project_dependencies',
            ) if key in check}
            if receipt['checks'].get('status') == 'passed' and _plan_relevant(paths):
                from demiflow.forge.development.plan import check_plans
                from demiflow.forge.project_bindings import registered_pairs
                plan = check_plans(root, registered_pairs(root), python=project_python, read_roots=allowed_roots,
                                   run_result=run_result)
                receipt['checks']['execution_plan'] = plan
                if plan['status'] in {'failed', 'incomplete'}:
                    # Resolving the plan is part of the native dataflow check that hosts already show and the
                    # rework prompt already carries; its DF-08 findings join that item.
                    receipt['checks']['status'] = plan['status']
                    flow = dict(receipt['checks'].get('native_flow') or {})
                    flow['status'] = plan['status']
                    flow['diagnostics'] = [*(flow.get('diagnostics') or ()), *plan['diagnostics']]
                    receipt['checks']['native_flow'] = flow
            if require_candidate and not paths and not check.get('entries') and not definitions:
                missing = check_result(
                    [diagnostic('DF-02', 'workspace.json', '实施交付需要已登记并通过检查的业务候选或既有入口。')],
                    ('workspace.json',),
                )
                receipt['checks']['status'] = 'failed'
                receipt['checks']['project_layout'] = missing
        except (OSError, ValueError, KeyError, RecursionError) as exc:
            incomplete = check_result([diagnostic('DF-01', '', str(exc), status='incomplete')], ())
            receipt['checks'] = dict(status='incomplete', native_flow=incomplete, project_layout=incomplete)
    tests_required = has_code_changes(changes)
    if isinstance(tests, dict) and receipt['checks'] is not None:
        evidence = dict(tests)
        if not tests_required and evidence['status'] == 'incomplete':
            evidence.update(status='not_applicable', kind='no_code_changes', summary='本轮没有代码改动，不要求测试回执',
                            diagnostics=[], diagnostic_count=0)
        receipt['checks']['tests'] = evidence
    if source_current is not None and not source_current():
        receipt['reason'] = 'SDK 或源码在检查期间改变，需重新核验。'
        return receipt
    if want_review:
        try:
            text, prior = goal() if callable(goal) else (goal, prior_sources)
            if callable(goal) and prior_sources:
                prior = _with_turn_sources(prior, prior_sources)
            if on_progress is not None:
                on_progress({
                    'stage': 'independent_review',
                    'status': 'running',
                    'round': round,
                    'detail': REVIEW_PROGRESS_TEXT,
                })
            if on_review:
                on_review()
            if reviewer is None:
                raise ForgeError('独立评审模型尚未配置。', code='inspection_incomplete')
            obs_rows = list(observations(definitions)) if observations else []
            stage = 'recheck_after_feedback' if round else 'author_submission'
            for key in ('native_flow', 'project_layout'):
                item = (receipt['checks'] or {}).get(key)
                if item:
                    obs_rows.append(_static_review_observation(key, item, definitions, stage))
            if (receipt['checks'] or {}).get('tests'):
                obs_rows.append(_test_run_observation(receipt['checks']['tests']))
            receipt['review'] = review_project(
                root,
                goal=text,
                **selected,
                paths=() if selected else tuple(prior or paths),
                prior_sources=None if selected else prior,
                exclude=exclude,
                observations=obs_rows,
                reviewer=reviewer,
                budget=budget,
                check_cancel=check_cancel,
                on_budget=on_budget,
                allowed_roots=allowed_roots,
                denied_paths=denied_paths,
                on_event=on_progress,
                previous=previous_review,
                reviewer_identity=reviewer_identity,
            )
        except (OSError, ValueError, RecursionError) as exc:
            receipt['review'] = dict(
                status='incomplete',
                current=False,
                complete=False,
                findings=[],
                diagnostics=[dict(code=getattr(exc, 'code', 'inspection_incomplete'), detail=str(exc)[:2048])],
            )
    if check_cancel:
        check_cancel()
    current = source_current is None or source_current()
    report = receipt['review']
    if not current or report is not None and not report.get('current', False):
        receipt['reason'] = '候选已变化或评审证据未验真，不能据此自动修改。'
        if not current:
            return receipt
    evidence = (receipt['checks'] or {}).get('tests') if tests_required else None
    try:
        message = build_rework_prompt(
            receipt['checks'],
            report,
            project_root=root,
            project_python=project_python,
            protected_violations=protected_violations,
            tests=evidence,
        )
        # A turn whose only issue is that its final code has no complete test run is unverified, not wrong.
        unverified_only = bool(message) and (evidence or {}).get('status') == 'incomplete' and build_rework_prompt(
            receipt['checks'],
            report,
            project_root=root,
            project_python=project_python,
            protected_violations=protected_violations,
        ) is None
    except ForgeError as exc:
        receipt.update(status='invalid', reason=str(exc))
        return receipt
    checks = receipt['checks'] or {}
    incomplete = any(checks.get(k, {}).get('status') == 'incomplete' for k in ('native_flow', 'project_layout'))
    if message:
        receipt['status'] = 'incomplete' if unverified_only else 'invalid'
        if round == 0:
            receipt['feedback'] = dict(
                id='forge-' + sha256(receipt['id'].encode()).hexdigest()[:40],
                text=message,
                status='pending',
                author=dict(author),
                round=1,
                options=dict(
                    auto_review=bool(auto_review),
                    selection=selected if want_review and (
                        auto_review or report and report.get('current') and report['status'] == 'invalid'
                    ) else None,
                    budget=dict(budget),
                    round=1,
                ),
            )
    elif incomplete or report is not None and report['status'] != 'passed':
        receipt['status'] = 'incomplete'
    else:
        receipt['status'] = 'passed' if report is not None else 'checked'
    return receipt


def receipt_summary(receipt):
    """Small projection for a host terminal record; full evidence is saved separately."""
    result = {key: receipt[key] for key in ('format', 'id', 'root', 'author', 'round', 'status', 'budget', 'options')}
    if receipt.get('reason'):
        result['reason'] = receipt['reason']
    if receipt.get('feedback'):
        result['feedback'] = {key: receipt['feedback'][key] for key in ('id', 'status', 'round')}
    return result


_FENCE = re.compile(r'```(?:json)?\s*\r?\n(.*?)\r?\n```', flags=re.DOTALL)


def _json_object(text):
    """The text as exactly one JSON object (surrounding whitespace allowed), else None."""
    target = text.strip()
    try:
        obj, end = json.JSONDecoder().raw_decode(target)
    except ValueError:
        return None
    return obj if isinstance(obj, dict) and not target[end:].strip() else None


def _line_objects(text):
    """JSON objects that start a line, outside fences; nested objects are skipped with their parent."""
    decoder, found, position = json.JSONDecoder(), [], 0
    text = _FENCE.sub(lambda match: ' ' * len(match.group(0)), text)
    for match in re.finditer(r'(?m)^[ \t]*\{', text):
        start = match.end() - 1
        if start < position:
            continue
        try:
            obj, end = decoder.raw_decode(text, start)
        except ValueError:
            continue
        if isinstance(obj, dict):
            found.append(obj)
            position = end
    return found


def extract_json_report(raw_text: str) -> dict[str, Any]:
    """Parse the one JSON report object in reviewer output: the whole text, a ```json fence, or a JSON object that
    starts a line among explanatory prose. Two report objects are ambiguous. A failure quotes the output's tail.
    """
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise ForgeError('独立评审未返回有效 JSON 报告。', code='inspection_incomplete')
    whole = _json_object(raw_text)
    if whole is not None:
        return whole
    fenced = [obj for obj in map(_json_object, _FENCE.findall(raw_text)) if obj is not None]
    found = fenced or _line_objects(raw_text)
    if len(found) == 1:
        return found[0]
    if len(found) > 1:
        raise ForgeError('独立评审返回了多个 JSON 报告，结果存在歧义。', code='inspection_incomplete')
    tail = ' '.join(raw_text.strip()[-400:].split())
    raise ForgeError(f'独立评审输出里没有 JSON 报告对象。输出末尾：{tail}', code='inspection_incomplete')


def build_session_reviewer(
    root: str | Path,
    *,
    mode: str = 'restricted',
    agent: str | None = None,
    agent_config: dict[str, Any] | None = None,
    providers_config: dict[str, dict[str, Any]] | None = None,
    read_roots: Sequence[str | Path] = (),
    denied_paths: Sequence[str | Path] = (),
    grant: SessionOptions | None = None,
    model_channel_config: dict[str, Any] | None = None,
    default_timeout: float = float(REVIEW_SECONDS),
    check_cancel: Callable[[], None] | None = None,
    on_event: Callable[[dict[str, Any]], None] | None = None,
    references: Callable[[], Sequence[str | Path]] | None = None,
) -> Callable[..., dict[str, Any]]:
    """Construct a read-only `runtime.session` reviewer callback with zero client-specific hardcoding.

    `grant`: the author session's options; the review then runs read-only under the same granted facts.
    A call's `lease_fd` is the turn's unit lease: the review session's subreaper holds it until the
    review's process tree is reaped, so the turn's unit is released only after the review has stopped.
    `references` returns the external reference material the review reads like the author does
    (`sessions.review_references`); it joins the review's scoped read roots when the review starts.
    """

    def _reviewer(prompt: str, *, timeout: float | None = None, lease_fd: int | None = None) -> dict[str, Any]:
        eff_timeout = float(default_timeout if timeout is None else timeout)
        if eff_timeout <= 0:
            raise ForgeError('Independent review budget exhausted', code='resource_limit')
        providers = dict(providers_config or {})
        selected_agent = agent or resolve_session_agent(providers or None)
        cfg = dict(agent_config if agent_config is not None else providers.get(selected_agent) or {})
        if not cfg:
            raise ForgeError('独立评审缺少代理配置。', code='inspection_incomplete')

        # Every command the reviewer's tools run is kept with the review (`activity`), with or without a listener.
        activity = ReviewActivity()

        def _forward_review_event(ev: AgentEvent) -> None:
            payload = ev.payload or {}
            activity.observe(ev.kind, payload)
            if on_event is None:
                return
            if ev.kind in {'tool.started', 'tool.completed', 'item.updated'}:
                title = (tool_command(ev.kind, payload)
                         or str(payload.get('title') or payload.get('name') or payload.get('command') or '').strip())
                title = redact_dependency_urls(title)
                detail = f'{REVIEW_PROGRESS_TEXT}（{title[:96]}）' if title else REVIEW_PROGRESS_TEXT
                on_event({
                    'type': 'review.progress',
                    'stage': 'independent_review',
                    'phase': 'inspecting',
                    'status': 'running',
                    'detail': detail,
                })
            elif ev.kind == 'message.delta':
                on_event({
                    'type': 'review.progress',
                    'stage': 'independent_review',
                    'phase': 'inspecting',
                    'status': 'running',
                    'detail': REVIEW_PROGRESS_TEXT,
                })

        try:
            extra_reads = tuple(references()) if references is not None else ()
        except (OSError, ValueError):
            extra_reads = ()  # ForgeError is a ValueError: the review then reads only its standing scope
        opts = replace(
            grant if grant is not None else SessionOptions(project_root=Path(root).absolute()),
            project_root=Path(root).absolute(),
            role='readonly',
            mode=mode,  # type: ignore[arg-type]
            agent=selected_agent,
            agent_config=cfg,
            providers_config=providers,
            project_python=None,
            read_roots=tuple(dict.fromkeys(Path(p) for p in (*read_roots, *extra_reads))),
            denied_paths=tuple(Path(p) for p in denied_paths),
            extra_env={},
            resume_session_id=None,
            bridge_handlers={},
            model_channel_config=model_channel_config or (cfg if mode == 'restricted' else None),
            turn_timeout_seconds=eff_timeout,
            direct_network=False,
        )
        review_cb = SessionCallbacks(on_event=_forward_review_event, check_cancel=check_cancel)
        try:
            res = _session_mod.run_session_once(opts, prompt, callbacks=review_cb, lease_fd=lease_fd)
            report = extract_json_report(res.output_text)
        except Exception as exc:
            exc.review_activity = activity.summary()  # what the reviewer ran before the call failed
            raise
        return {
            'provider': res.agent_name or selected_agent,
            'model': res.model or str(cfg.get('model') or 'reviewer'),
            'session_id': res.session_id or ('review-' + uuid4().hex[:16]),
            'report': report,
            'activity': activity.summary(),
        }

    return _reviewer


def open_author_session(
    options: SessionOptions,
    *,
    callbacks: SessionCallbacks | None = None,
    protected_snapshot: dict[str, tuple[bytes, int]] | None = None,
    authorized_paths: Callable[[], Sequence[str]] | Sequence[str] = (),
    lease_fd: int | None = None,
) -> ManagedSession:
    """Open a persistent or single-turn `ManagedSession` with Forge engineering hooks attached."""
    eff_callbacks = callbacks
    if options.role == 'developer' and (
        eff_callbacks is None or (eff_callbacks.on_pre_tool is None and eff_callbacks.on_post_write is None)
    ):
        built = build_development_callbacks(
            options.project_root,
            protected_snapshot=protected_snapshot,
            authorized_paths=authorized_paths,
            on_event=eff_callbacks.on_event if eff_callbacks else None,
            check_cancel=eff_callbacks.check_cancel if eff_callbacks else None,
        )
        eff_callbacks = built
    return _session_mod.open_session(options, callbacks=eff_callbacks, lease_fd=lease_fd)


def compact_author_session(
    options: SessionOptions,
    *,
    session: ManagedSession | None = None,
) -> dict[str, Any]:
    """Run native session context compaction through `runtime.session`."""
    if session is not None:
        return session.compact()
    with open_author_session(options) as managed:
        return managed.compact()


def root_entry_names(project_root: str | Path) -> set[str]:
    """Visible top-level project entries used to observe newly created root files/directories."""
    from ..source_snapshot import IGNORED_DIRS
    names: set[str] = set()
    try:
        with os.scandir(project_root) as entries:
            for count, entry in enumerate(entries):
                if count >= 4096:
                    break
                if (entry.name.startswith('.') or entry.name in IGNORED_DIRS or entry.name in _ROOT_OBSERVE_SKIP
                        or entry.is_symlink()):
                    continue
                names.add(entry.name)
    except OSError:
        pass
    return names


def run_development_turn(
    root: str | Path,
    prompt: str,
    *,
    run_result=None,
    session: ManagedSession | None = None,
    options: SessionOptions | None = None,
    goal: str | Callable[[], tuple[str, dict | None]] | None = None,
    watched: Sequence[str] | None = None,
    writes: Sequence[str] | None = None,
    exclude: Sequence[str] = (),
    source_dir: Path | None = None,
    guided: bool = True,
    pipeline_implementation: bool = True,
    auto_review: bool = False,
    selection: dict[str, Any] | None = None,
    round: int = 0,
    max_rework_rounds: int = 1,
    inline_rework: bool = False,
    can_rework: Callable[[], bool] | None = None,
    budget: dict[str, Any] | None = None,
    reference: dict[str, Any] | None = None,
    reviewer: Callable[..., dict[str, Any]] | None = None,
    project_python: str | None = None,
    allowed_roots: Sequence[str | Path] | None = None,
    denied_paths: Sequence[str | Path] = (),
    authorized_paths: Callable[[], Sequence[str]] | Sequence[str] = (),
    observations: Callable[..., Sequence[dict[str, Any]]] | None = None,
    on_event: Callable[[AgentEvent], None] | None = None,
    on_violation: Callable[[list[str]], None] | None = None,
    on_quick_check: Callable[[str, list[dict[str, Any]]], None] | None = None,
    on_progress: Callable[[dict[str, Any]], None] | None = None,
    on_review: Callable[[], None] | None = None,
    on_budget: Callable[[dict[str, Any]], None] | None = None,
    on_rework: Callable[[dict[str, Any]], None] | None = None,
    check_cancel: Callable[[], None] | None = None,
    submission: str | None = None,
    timeout_seconds: float | None = None,
    inspect: bool = True,
    require_candidate: bool = False,
    previous_review: dict[str, Any] | None = None,
    reviewer_identity: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute an author turn on a `ManagedSession` followed by guard, static check, review, and rework.

    `previous_review` (with `reviewer_identity`) lets an unchanged candidate keep its passing review.
    """
    from ..runtime.context.sdk import sdk_identity
    from ..source_snapshot import capture, differences, read_source

    root_path = Path(root).absolute()
    if session is None and options is None:
        raise ForgeError('run_development_turn requires either an open session or SessionOptions', code='invalid_request')

    watched_list = list(watched) if watched is not None else sorted(root_entry_names(root_path))
    excluded_tuple = tuple(exclude or ())
    baseline = capture(root_path, watched_list, exclude=excluded_tuple, source_dir=source_dir) if watched_list or guided else {}
    before_roots = root_entry_names(root_path) if guided else None
    protected_snapshot = capture_protected_files(root_path)
    mid_turn_violations: list[str] = []

    def _record_violation(paths: list[str]) -> None:
        for p in paths:
            if p not in mid_turn_violations:
                mid_turn_violations.append(p)
        if on_violation is not None:
            on_violation(paths)

    turn_output_seen = False

    def _observe(event: AgentEvent) -> None:
        nonlocal turn_output_seen
        if event.kind in TURN_OUTPUT_EVENTS:
            turn_output_seen = True
        if on_event is not None:
            on_event(event)

    def _watched_now() -> list[str]:
        """The watch list the turn's final candidate is captured with, as it stands at this moment."""
        if before_roots is None:
            return list(watched_list)
        fresh = sorted(root_entry_names(root_path) - before_roots - set(watched_list) - set(excluded_tuple))
        return [*watched_list, *fresh]

    # The pytest sessions the sandbox's business Python reports, bound to the source they ran on. Without a business
    # Python the session cannot run the project's tests and the turn carries no test evidence.
    test_runs = RunLedger(
        lambda: capture(root_path, _watched_now(), exclude=excluded_tuple),
        candidate_identity,
    ) if guided and project_python else None

    callbacks = build_development_callbacks(
        root_path, run_result=run_result,
        protected_snapshot=protected_snapshot,
        authorized_paths=authorized_paths,
        on_event=_observe,
        on_violation=_record_violation,
        on_quick_check=on_quick_check,
        check_cancel=check_cancel,
        on_test_run=test_runs.record if test_runs is not None else None,
    )

    owns_session = session is None
    active_session = open_author_session(options, callbacks=callbacks) if owns_session else session  # type: ignore[arg-type]
    assert active_session is not None

    current_prompt = prompt
    current_round = round
    current_auto_review = auto_review
    current_selection = selection
    current_budget = dict(budget or dict(calls=MAX_REVIEW_CALLS, seconds=float(REVIEW_SECONDS)))
    prior_sources: dict[str, Any] = {}
    history: list[dict[str, Any]] = []
    last_turn_result: TurnResult | None = None
    final_changes: list[dict[str, Any]] = []
    final_after: dict[str, Any] = {}
    final_watched = list(watched_list)
    all_violations: list[str] = []
    receipt: dict[str, Any] | None = None
    scope_violation = False
    delivering: dict[str, Any] | None = None  # rework feedback currently transmitted to the author

    try:
        while True:
            turn_output_seen = False
            try:
                last_turn_result = active_session.send_turn(
                    current_prompt,
                    callbacks=callbacks,
                    timeout_seconds=timeout_seconds,
                )
            except BaseException:
                if delivering is not None:
                    delivering['status'] = 'acknowledged' if turn_output_seen else 'unknown'
                raise
            # A completed turn proves that its input was received; an interrupted one only through
            # output that exists inside that turn.
            acknowledged = not last_turn_result.interrupted or turn_output_seen
            if delivering is not None:
                delivering['status'] = 'acknowledged' if acknowledged else 'unknown'
                delivering = None
            author_facts = {
                'provider': last_turn_result.agent_name or active_session.agent_name,
                'session': last_turn_result.session_id or active_session.session_id,
                'completed': not last_turn_result.interrupted,
                'acknowledged': acknowledged,
                # The session's real state: 'active' while it is kept for rework or the next turn,
                # otherwise its termination result ('complete' only when confirmed, else 'unconfirmed').
                'cleanup': last_turn_result.cleanup,
            }
            auth_list = list(dict.fromkeys([
                *(authorized_paths() if callable(authorized_paths) else authorized_paths),
                *last_turn_result.authorized_paths,
            ]))
            end_violations = enforce_protected_files(root_path, protected_snapshot, authorized=auth_list)
            if end_violations and on_violation is not None:
                on_violation(end_violations)
            turn_violations = list(dict.fromkeys([*mid_turn_violations, *end_violations]))
            mid_turn_violations.clear()
            for v in turn_violations:
                if v not in all_violations:
                    all_violations.append(v)

            new_entries: list[str] = []
            if before_roots is not None:
                new_entries = sorted(root_entry_names(root_path) - before_roots - set(watched_list) - set(excluded_tuple))
            final_watched = [*watched_list, *new_entries]
            if final_watched:
                try:
                    final_after = capture(root_path, final_watched, exclude=excluded_tuple, source_dir=source_dir)
                except ForgeError:
                    final_watched = list(watched_list)
                    final_after = capture(root_path, final_watched, exclude=excluded_tuple, source_dir=source_dir)
            else:
                final_after = {}

            if pipeline_implementation:
                effective_writes = list(dict.fromkeys([*(writes or ()), *final_watched, *auth_list]))
            else:
                effective_writes = list(dict.fromkeys([*(writes or ()), *auth_list]))
            final_changes = list(differences(baseline, final_after, effective_writes, root=root_path)) if (baseline or final_after) else []
            if any(not ch.get('within_scope', True) for ch in final_changes):
                scope_violation = True
                break

            if source_dir is not None:
                for ch in final_changes:
                    name = ch['path']
                    orig = prior_sources.get(name, {}).get('before') if name in prior_sources else read_source(source_dir, baseline.get(name))
                    prior_sources[name] = dict(before=orig, after_sha256=(final_after.get(name) or {}).get('sha256'))

            if not guided or last_turn_result.interrupted:
                break

            try:
                dep_digest_after = dependency_candidate_digest(
                    root_path, allowed_roots=allowed_roots, denied_paths=denied_paths,
                )
                dep_digest_valid = True
            except (OSError, ValueError):
                dep_digest_after = None
                dep_digest_valid = False

            def _source_current() -> bool:
                if reference and sdk_identity(reference['catalog']) != reference['sdk_revision']:
                    return False
                if final_watched and capture(root_path, final_watched, exclude=excluded_tuple, source_dir=source_dir) != final_after:
                    return False
                if not dep_digest_valid:
                    return False
                try:
                    return dependency_candidate_digest(
                        root_path, allowed_roots=allowed_roots, denied_paths=denied_paths,
                    ) == dep_digest_after
                except (OSError, ValueError):
                    return False

            effective_goal = goal if goal is not None else (prompt, prior_sources or None)
            sub_id = (f'{submission}-{current_round}' if current_round and submission else (submission or uuid4().hex))
            receipt = assess_turn(
                root_path,
                submission=sub_id, run_result=run_result,
                author=author_facts,
                goal=effective_goal,
                changes=final_changes,
                prior_sources=prior_sources or None,
                selection=current_selection,
                auto_review=current_auto_review,
                round=current_round,
                budget=current_budget,
                reference=reference,
                exclude=excluded_tuple,
                reviewer=reviewer,
                check_cancel=check_cancel,
                source_current=_source_current,
                protected_violations=turn_violations,
                project_python=project_python,
                on_review=on_review,
                inspect=inspect,
                on_budget=on_budget,
                observations=observations,
                allowed_roots=allowed_roots,
                denied_paths=denied_paths,
                on_progress=on_progress,
                require_candidate=require_candidate,
                previous_review=previous_review,
                reviewer_identity=reviewer_identity,
                tests=test_runs.evidence(final_after) if test_runs is not None else None,
            )
            current_budget = dict(receipt['budget'])
            review_now = receipt.get('review') or {}
            if review_now.get('status') == 'passed' and review_now.get('current'):
                # A rework round that leaves the candidate as it was (for example, only running the tests) keeps this
                # passing review instead of repeating it.
                previous_review = review_now
            if receipt.get('feedback'):
                receipt['feedback']['candidate'] = dict(
                    watch=final_watched,
                    exclude=list(excluded_tuple),
                    digest=candidate_identity(final_after),
                    dependencies_digest=dep_digest_after,
                )
            history.append(receipt)

            feedback = receipt.get('feedback')
            allow_rework = (
                inline_rework
                and feedback is not None
                and author_facts['cleanup'] == 'active'
                and current_round < max_rework_rounds
                and (can_rework is None or can_rework())
            )
            if not allow_rework:
                break

            assert feedback is not None
            # Acknowledged only once the same live author session has received it (next turn).
            feedback['status'] = 'sending'
            delivering = feedback
            if on_rework is not None:
                on_rework(feedback)
            if on_progress is not None:
                on_progress({
                    'stage': 'rework',
                    'status': 'running',
                    'round': feedback['round'],
                    'detail': REVIEW_PROGRESS_TEXT,
                })
            current_prompt = feedback['text']
            current_round = int(feedback['round'])
            fb_opts = feedback.get('options') or {}
            current_auto_review = bool(fb_opts.get('auto_review', current_auto_review))
            current_selection = fb_opts.get('selection')
            protected_snapshot = capture_protected_files(root_path)
            callbacks = build_development_callbacks(
                root_path, run_result=run_result,
                protected_snapshot=protected_snapshot,
                authorized_paths=authorized_paths,
                on_event=_observe,
                on_violation=_record_violation,
                on_quick_check=on_quick_check,
                check_cancel=check_cancel,
                on_test_run=test_runs.record if test_runs is not None else None,
            )
    finally:
        if owns_session:
            cleanup_status = 'complete' if active_session.close() == 'complete' else 'unconfirmed'
        else:
            # The caller keeps the session; report its real state after the last turn.
            cleanup_status = last_turn_result.cleanup if last_turn_result is not None else 'active'

    return {
        'session_id': (last_turn_result.session_id if last_turn_result else None) or active_session.session_id,
        'turn_result': last_turn_result,
        'baseline': baseline,
        'after': final_after,
        'watched_after': final_watched,
        'changes': final_changes,
        'protected_violations': all_violations,
        'scope_violation': scope_violation,
        'receipt': receipt,
        'review': receipt.get('review') if receipt else None,
        'history': history,
        'cleanup': cleanup_status,
    }


def run_development(store, *, goal, binding, author, reviewer, run_result=None, auto_review=True,
                    seconds=3600, review_seconds=REVIEW_SECONDS, resume=False, project_python=None,
                    allowed_roots=None, denied_paths=(), author_controls=None, reviewer_identity=None):
    """Drive the complete CLI engineering loop, persisting before every author send."""
    import fcntl
    from ..source_snapshot import IGNORED_DIRS, capture, differences, read_source
    from .state import claim_writer, retire_writer, start_writer, writer_key

    root = Path(store.root['path'])
    if resume:
        state = store.load()
        if state['binding'] != binding:
            raise ForgeError('Original author executable/profile/configuration changed', code='conflict')
        if state['phase'] not in {'ready', 'feedback_pending', 'assessing'}:
            if state.get('writer') and state['author'].get('cleanup') == 'complete':
                retire_writer(state['writer'], terminal=True, cleanup='complete')
            return state  # A sending/unknown interval is deliberately never replayed.
        if state.get('author', {}).get('cleanup') not in (None, 'complete'):
            raise ForgeError('Original author cleanup is unconfirmed', code='busy')
    else:
        if store.path.exists():
            raise ForgeError('Use --resume or --status for this existing engineering operation', code='conflict')
        if not isinstance(goal, str) or not goal.strip() or len(goal.encode()) > MAX_GOAL_BYTES:
            raise ForgeError('A complete development goal within 128KiB is required', code='invalid_request')
        state = dict(
            format='demiflow_forge_development_state_v1',
            id=uuid4().hex,
            root=store.root,
            binding=binding,
            goal=goal,
            auto_review=auto_review,
            phase='ready',
            status='incomplete',
            round=0,
            deadline=time.time() + seconds,
            budget=dict(calls=MAX_REVIEW_CALLS, seconds=float(review_seconds)),
            author=dict(provider=binding['provider'], session=None, cleanup='complete'),
            history=[],
        )
        store.save(state)
    if state['deadline'] <= time.time():
        state.update(status='incomplete', reason='工程交付总时间预算已用尽。')
        store.save(state)
        return state
    old_claim = state.get('writer')
    if old_claim:
        if state['author'].get('cleanup') != 'complete':
            raise ForgeError('Previous author interval has no cleanup proof', code='busy')
        retire_writer(old_claim, terminal=True, cleanup='complete')
    unit = store.directory / ('unit-' + uuid4().hex)
    fd = os.open(unit, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    fcntl.flock(fd, fcntl.LOCK_SH)
    info = os.fstat(fd)
    key = None
    try:
        key = writer_key(state['id'])
        state['writer'] = key
        store.save(state)
        claim_writer(root, state['id'], unit, dict(device=info.st_dev, inode=info.st_ino))
        start_writer(key)

        def feedback_status(status):
            feedback = state.get('feedback')
            if feedback is not None:
                feedback['status'] = status
                for item in state['history']:
                    if (item.get('feedback') or {}).get('id') == feedback['id']:
                        item['feedback']['status'] = status

        def roots():
            values = []
            with os.scandir(root) as entries:
                for entry in entries:
                    if entry.name.startswith('.') or entry.name in IGNORED_DIRS | set(ASSET_DIRS):
                        continue
                    if len(values) >= 256:
                        raise ForgeError('Author root inventory exceeds budget', code='resource_limit')
                    values.append(entry.name)
            return sorted(values)

        while True:
            if time.time() >= state['deadline']:
                state.update(status='incomplete', phase='finished', reason='工程交付总时间预算已用尽。')
                store.save(state)
                break
            source_dir = store.directory / ('sources-' + str(state['round']))
            if state['phase'] != 'assessing':
                if state['phase'] == 'feedback_pending':
                    if not feedback_current(root, state['feedback'], state['author'],
                                            allowed_roots=allowed_roots, denied_paths=denied_paths):
                        state.update(status='incomplete', phase='finished', reason='修正反馈对应的源码或作者已变化。')
                        store.save(state)
                        break
                    prompt = state['feedback']['text']
                else:
                    prompt = state['goal']
                watched = roots()
                before = capture(root, watched, source_dir=source_dir)
                guarded = capture_protected_files(root)
                originals = {name: guarded.get(name) for name in _CONTROL_FILES}
                control_path = store.directory / ('controls-' + str(state['round']) + '.json')
                if author_controls is None:
                    prepare_control_writes(root, control_path, state['id'] + '-' + str(state['round']))
                state.update(phase='author_sending', before=before, watch=watched, delivery='prepared')
                # Until the interval reports a confirmed close, its processes may still exist.
                state['author']['cleanup'] = 'unconfirmed'
                store.save(state)

                def notify(facts):
                    if 'session' in facts:
                        state['author']['session'] = facts['session']
                    if 'delivery' in facts:
                        state['delivery'] = facts['delivery']
                        feedback_status(facts['delivery'])
                    store.save(state)

                controls = author_controls(guarded) if author_controls else nullcontext()
                with controls as authorized_writes:
                    result = author(
                        root,
                        prompt,
                        binding=binding,
                        session=state['author'].get('session'),
                        lease_fd=fd,
                        deadline=state['deadline'],
                        notify=notify,
                        control_path=None if author_controls else control_path,
                        control_snapshot=guarded,
                    )
                if author_controls is None:
                    recorded = {}
                    authorized_writes = apply_control_writes(
                        root, control_path, state['id'] + '-' + str(state['round']), recorded
                    )
                    for name, version in recorded.items():
                        # A local publication under CONTROL_ENV wins; otherwise keep what the host published
                        # over the sandbox control channel into `guarded` during the interval.
                        if version[0] != (originals.get(name) or (None,))[0]:
                            guarded[name] = version
                merged_authorized = list(dict.fromkeys([
                    *(authorized_writes or ()),
                    *(result.get('authorized_paths') or ()),
                ]))
                result = {k: v for k, v in result.items() if k != 'authorized_paths'}
                state['author'] = result
                state['protected_violations'] = enforce_protected_files(root, guarded, authorized=merged_authorized)
                if not (result.get('completed') and result.get('acknowledged') and result['cleanup'] == 'complete'):
                    state.update(
                        phase='unknown' if state.get('delivery') == 'sending' else 'finished',
                        status='incomplete',
                        reason=result.get('reason') or (
                            '作者回合未完成。' if not result.get('completed')
                            else '作者输入未确认。' if not result.get('acknowledged')
                            else '作者进程清理未确认，保留写入所有权与租约。'
                        ),
                    )
                    if state.get('delivery') == 'sending':
                        state['delivery'] = 'unknown'
                        feedback_status('unknown')
                    store.save(state)
                    break
                state.update(phase='assessing', delivery='acknowledged')
                feedback_status('acknowledged')
                store.save(state)
            before = state['before']
            watched = sorted(set(state['watch']) | set(roots()))
            after = capture(root, watched, source_dir=source_dir)
            changes = list(differences(before, after, watched, root=root))
            prior = dict(state.get('prior', {}))
            for change in changes:
                name = change['path']
                original = prior.get(name, {}).get('before') if name in prior else read_source(source_dir, before.get(name))
                prior[name] = dict(before=original, after_sha256=(after.get(name) or {}).get('sha256'))
            state['prior'] = prior
            identity = candidate_identity(after)
            try:
                dep_digest = dependency_candidate_digest(
                    root, allowed_roots=allowed_roots, denied_paths=denied_paths,
                )
                dep_digest_valid = True
            except (OSError, ValueError):
                dep_digest = None
                dep_digest_valid = False

            def current():
                if candidate_identity(capture(root, watched)) != identity:
                    return False
                if not dep_digest_valid:
                    return False
                try:
                    return dependency_candidate_digest(
                        root, allowed_roots=allowed_roots, denied_paths=denied_paths,
                    ) == dep_digest
                except (OSError, ValueError):
                    return False

            review_deadline = min(state['deadline'], state.get('review_deadline', time.time() + state['budget']['seconds']))
            state['review_deadline'] = review_deadline
            state['budget'] = dict(state['budget'], seconds=max(0.0, review_deadline - time.time()))
            store.save(state)

            def save_budget(remaining):
                state['budget'] = dict(remaining)
                store.save(state)

            def review_once(prompt):
                remaining = review_deadline - time.time()
                if remaining <= 0:
                    raise ForgeError('Independent review budget exhausted', code='resource_limit')
                return reviewer(prompt, timeout=remaining, lease_fd=fd)

            options = state['feedback']['options'] if state['round'] else dict(auto_review=state['auto_review'], selection=None)
            receipt = assess_turn(
                root,
                submission=state['id'] + '-' + str(state['round']), run_result=run_result,
                author=state['author'],
                goal=state['goal'],
                changes=changes,
                prior_sources=prior or None,
                selection=options['selection'],
                auto_review=options['auto_review'],
                round=state['round'],
                budget=state['budget'],
                reviewer=review_once,
                source_current=current,
                protected_violations=state.get('protected_violations', ()),
                project_python=project_python,
                on_budget=save_budget,
                allowed_roots=allowed_roots,
                denied_paths=denied_paths,
                previous_review=next((r['review'] for r in reversed(state['history']) if r.get('review')), None),
                reviewer_identity=reviewer_identity,
            )
            state['budget'] = dict(receipt['budget'])
            state['history'].append(receipt)
            state['status'] = receipt['status']
            feedback = receipt['feedback']
            if feedback is None:
                state['phase'] = 'finished'
                store.save(state)
                break
            feedback['candidate'] = dict(watch=watched, exclude=[], digest=identity, dependencies_digest=dep_digest)
            state.update(phase='feedback_pending', feedback=feedback, round=feedback['round'])
            store.save(state)
    except (OSError, ValueError, KeyboardInterrupt) as exc:
        state.update(status='incomplete', reason=str(exc)[:2048] or '工程交付已取消。')
        if state.get('delivery') == 'sending':
            state.update(phase='unknown', delivery='unknown')
            feedback_status('unknown')
        store.save(state)
    finally:
        os.close(fd)
        if key and state['author'].get('cleanup') == 'complete':
            try:
                retire_writer(key, terminal=True, cleanup='complete')
            except (OSError, ValueError):
                pass
    return state


__all__ = [
    'REVIEW_PROGRESS_TEXT',
    'TURN_OUTPUT_EVENTS',
    'assess_turn',
    'build_development_callbacks',
    'build_rework_prompt',
    'build_session_reviewer',
    'candidate_identity',
    'compact_author_session',
    'dependency_candidate_digest',
    'extract_json_report',
    'feedback_current',
    'has_code_changes',
    'open_author_session',
    'project_has_business_python',
    'receipt_summary',
    'review_requested',
    'root_entry_names',
    'run_development',
    'run_development_turn',
]
