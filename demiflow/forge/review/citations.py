"""Strict source-line citation verification, report rendering, and Workbench/Forge review helpers."""
from __future__ import annotations

import json
import math
from typing import Any

from demiflow.forge.schema import ForgeError
from demiflow.forge.source_snapshot import plain_path, reject

REVIEW_TOPICS = ('intent', 'wiring', 'execution', 'verification')
MAX_REPORT_BYTES = 128 * 1024
MAX_CHECKS = 256
MAX_FINDINGS = 256
MAX_GAPS = 48
MAX_RUNTIME_CHECKS = 32


class ReviewFormatError(ForgeError):
    """A completed, identified reviewer returned text requiring one format repair."""

    def __init__(self, message: str, response: Any = None):
        super().__init__(message, code='inspection_incomplete')
        self.response = response


def _wire(value: Any, maximum: int = 1024 * 1024) -> bytes:
    chunks: list[bytes] = []
    size = 0
    encoder = json.JSONEncoder(ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    try:
        for part in encoder.iterencode(value):
            encoded = part.encode('utf-8')
            size += len(encoded)
            if size > maximum:
                raise ForgeError('Review payload exceeds configured byte budget', code='resource_limit')
            chunks.append(encoded)
    except ValueError as exc:
        raise ForgeError(str(exc), code='resource_limit') from exc
    return b''.join(chunks)


def _strict_json(raw: str) -> Any:
    def unique_pairs(pairs):
        out = {}
        for key, item in pairs:
            if key in out:
                raise ForgeError('Duplicate JSON field: ' + key[:128], code='invalid_request')
            out[key] = item
        return out

    def finite_number(val: str) -> float:
        parsed = float(val)
        if not math.isfinite(parsed):
            raise ValueError('Non-finite JSON number')
        return parsed

    try:
        return json.loads(
            raw,
            object_pairs_hook=unique_pairs,
            parse_float=finite_number,
            parse_constant=finite_number,
        )
    except ForgeError:
        raise
    except (ValueError, RecursionError) as exc:
        raise ForgeError(f'Invalid JSON report: {exc}', code='inspection_incomplete') from exc


def extract_report_object(content: str) -> dict[str, Any]:
    """Extract one unambiguous JSON report object from model output text (with optional fences/prose)."""
    if not isinstance(content, str) or not content.strip():
        raise ForgeError('Reviewer returned empty output', code='inspection_incomplete')
    depth = 0
    quoted = False
    escaped = False
    start: int | None = None
    objects: list[str] = []
    for index, char in enumerate(content):
        if depth:
            if quoted:
                if escaped:
                    escaped = False
                elif char == '\\':
                    escaped = True
                elif char == '"':
                    quoted = False
            elif char == '"':
                quoted = True
            elif char == '{':
                depth += 1
            elif char == '}':
                depth -= 1
                if depth == 0 and start is not None:
                    objects.append(content[start:index + 1])
                    start = None
        elif char == '{':
            depth = 1
            start = index
    if depth:
        raise ForgeError('Reviewer returned truncated JSON report', code='inspection_incomplete')
    if len(objects) != 1:
        # Allow prose fragments like `{uri}` only when exactly one candidate is valid JSON.
        parsed_dicts: list[dict[str, Any]] = []
        for raw_obj in objects:
            try:
                candidate = _strict_json(raw_obj)
            except ForgeError:
                continue
            if isinstance(candidate, dict):
                parsed_dicts.append(candidate)
        if len(parsed_dicts) != 1:
            raise ForgeError('Reviewer returned an invalid JSON report (expected one object)', code='inspection_incomplete')
        return parsed_dicts[0]
    result = _strict_json(objects[0])
    if not isinstance(result, dict):
        raise ForgeError('Reviewer returned an invalid JSON report', code='inspection_incomplete')
    return result


def _report_error(reason: str | None = None) -> ForgeError:
    prefix = '独立评审报告缺少必要字段或源码依据'
    if reason:
        return ForgeError(f'{prefix}（{reason}），请重新评审。', code='inspection_incomplete')
    return ForgeError(f'{prefix}，请重新评审。', code='inspection_incomplete')


def _clip(value: Any, limit: int = 80) -> str:
    text = ' '.join(str(value).split())
    return text if len(text) <= limit else text[:limit - 1] + '…'


def _text(value: Any, maximum: int, label: str = '文本字段') -> str:
    if not isinstance(value, str) or not value.strip():
        raise _report_error(f'{label} 缺失或为空')
    if len(value.encode('utf-8')) > maximum:
        raise _report_error(f'{label} 超过长度上限 ({maximum} 字节)')
    return value.strip()


def _items(value: Any, limit: int, label: str = '列表字段') -> list[Any]:
    if not isinstance(value, list):
        raise _report_error(f'{label} 不是列表')
    if len(value) > limit:
        raise _report_error(f'{label} 数量超过上限 ({len(value)} > {limit})')
    return value


def _citation(item: Any, files: dict[str, dict[str, Any]], label: str = '引用') -> dict[str, Any]:
    if not isinstance(item, dict):
        raise _report_error(f'{label} 不是对象')
    if item.get('topic') not in REVIEW_TOPICS:
        raise _report_error(f'{label}.topic 无效: {item.get("topic")!r}')
    path, side, line = item.get('path'), item.get('side'), item.get('line')
    if not isinstance(path, str) or path not in files:
        raise _report_error(f'{label}.path 不在本次评审材料中: {path!r}')
    if side not in ('before', 'after'):
        raise _report_error(f'{label}.side 必须为 before 或 after: {side!r}')
    source = files[path].get(side)
    if source is None:
        raise _report_error(f'{label} 缺少 {path} 的 {side} 版本源码')
    if 'empty_file' in item:
        other = files[path].get('before' if side == 'after' else 'after')
        if (
            item['empty_file'] is not True
            or source != ''
            or other not in (None, '')
            or 'line' in item
            or 'quote' in item
        ):
            raise _report_error(f'{label} 的空文件依据与 {path} ({side}) 不符')
        return dict(topic=item['topic'], path=path, side=side, empty_file=True)
    if type(line) is not int:
        raise _report_error(f'{label}.line 必须为整数: {line!r}')
    lines = source.splitlines()
    quote = _text(item.get('quote'), 1024, f'{label}.quote')
    if not 1 <= line <= len(lines):
        raise _report_error(f'{label} 行号越界: {path}:{line} ({side}, 共 {len(lines)} 行)')
    if quote not in lines[line - 1]:
        raise _report_error(f'{label} 引用与 {path}:{line} ({side}) 源码不匹配: {_clip(quote, 60)!r}')
    return dict(topic=item['topic'], path=path, side=side, line=line, quote=quote)


def _runtime_check(item: Any, label: str) -> dict[str, Any]:
    """A behaviour only a real run can confirm: the registered entry, its parameter file and what to observe."""
    if not isinstance(item, dict):
        raise _report_error(f'{label} 不是对象')
    checked = dict(entry=_text(item.get('entry'), 512, f'{label}.entry'))
    if item.get('params') not in (None, ''):
        checked['params'] = _text(item.get('params'), 512, f'{label}.params')
    checked['observe'] = _text(item.get('observe'), 2048, f'{label}.observe')
    return checked


def _checked_report(response: Any, files: dict[str, dict[str, Any]]):
    if not isinstance(response, dict):
        raise _report_error('评审返回顶层结构不是对象')
    identity = {
        key: _text(response.get(key), 256, f'评审身份 {key}')
        for key in ('provider', 'model', 'session_id')
    }
    body = response.get('report')
    if not isinstance(body, dict):
        raise _report_error('report 缺失或不是 JSON 对象')
    if len(json.dumps(body, ensure_ascii=False).encode('utf-8')) > MAX_REPORT_BYTES:
        raise _report_error(f'report 超过单次大小上限 ({MAX_REPORT_BYTES} 字节)')
    checks: list[dict[str, Any]] = []
    findings: list[dict[str, Any]] = []
    errors: list[str] = []
    for field, limit in (('checks', MAX_CHECKS), ('findings', MAX_FINDINGS)):
        try:
            rows = _items(body.get(field), limit, field)
        except ForgeError as exc:
            errors.append(str(exc))
            continue
        for idx, row in enumerate(rows, 1):
            try:
                item = _citation(row, files, f'{field}[{idx}]')
                if field == 'checks':
                    item['reason'] = _text(row.get('reason'), 2048, f'{field}[{idx}].reason')
                    checks.append(item)
                else:
                    severity = row.get('severity')
                    severity = severity.strip().lower() if isinstance(severity, str) else severity
                    if severity not in ('blocking', 'suggestion'):
                        raise _report_error(f'findings[{idx}].severity 无效: {severity!r}')
                    item['severity'] = severity
                    for key in ('trigger', 'impact', 'suggestion'):
                        item[key] = _text(row.get(key), 2048, f'{field}[{idx}].{key}')
                    findings.append(item)
            except ForgeError as exc:
                errors.append(str(exc))
    if not checks:
        errors.append(str(_report_error('checks 为空，至少需要 1 条带源码依据的核查')))
    try:
        gaps = [
            _text(gap, 1024, f'gaps[{idx}]')
            for idx, gap in enumerate(_items(body.get('gaps'), MAX_GAPS, 'gaps'), 1)
        ]
    except ForgeError as exc:
        errors.append(str(exc))
        gaps = []
    runtime_checks: list[dict[str, Any]] = []
    try:
        rows = _items(body.get('runtime_checks', []), MAX_RUNTIME_CHECKS, 'runtime_checks')
    except ForgeError as exc:
        errors.append(str(exc))
        rows = []
    for idx, row in enumerate(rows, 1):
        try:
            runtime_checks.append(_runtime_check(row, f'runtime_checks[{idx}]'))
        except ForgeError as exc:
            errors.append(str(exc))
    return identity, checks, findings, gaps, runtime_checks, errors


def missing_target_citations(
    files: dict[str, dict[str, Any]],
    checks: list[dict[str, Any]],
    findings: list[dict[str, Any]],
) -> list[str]:
    cited = {row['path'] for row in (*checks, *findings)}
    return [
        '评审结论缺少目标文件的源码依据：' + name
        for name, item in files.items()
        if item['role'] == 'target' and name not in cited
    ]


def _source_location(row: dict[str, Any]) -> str:
    path = str(row.get('path', '?'))
    return f"{path}:{row['line']}" if row.get('line') is not None else path


def _draft_summary(response: Any) -> str | None:
    body = response.get('report') if isinstance(response, dict) else None
    if not isinstance(body, dict):
        return None
    parts: list[str] = []
    checks = body.get('checks')
    findings = body.get('findings')
    gaps = body.get('gaps')
    if isinstance(checks, list):
        parts.append(f'checks={len(checks)}')
    if isinstance(findings, list):
        preview: list[str] = []
        for row in findings[:3]:
            if isinstance(row, dict):
                loc = _source_location(row)
                msg = row.get('impact') or row.get('suggestion') or row.get('trigger') or ''
                sev = row.get('severity') or ''
                item = ' '.join(x for x in (f'[{sev}]' if sev else '', loc, _clip(msg, 48) if msg else '') if x)
                if item:
                    preview.append(item)
        text = f'findings={len(findings)}'
        if preview:
            text += ' (' + '; '.join(preview) + ')'
        parts.append(text)
    if isinstance(gaps, list) and gaps:
        first_gap = _clip(gaps[0], 60)
        parts.append(f'gaps={len(gaps)} ({first_gap})')
    if not parts:
        return None
    return '未通过校验的评审原始输出摘要：' + _clip('，'.join(parts), 240)


def render_review(report: dict[str, Any]) -> str:
    labels = {'passed': '评审完成', 'invalid': '需要修改', 'incomplete': '评审未完成'}
    lines = [labels[report['status']] + ' · ' + report['goal']]
    scope = report.get('scope', {})
    selected = scope.get('entry') or '、'.join(scope.get('paths') or scope.get('changed') or ())
    lines.append(f"范围  {selected}  ·  {len(report.get('sources', ()))} 份材料")
    if 'reviewer' in report:
        agent = report['reviewer']
        # A reused verdict ran no new session; it names the passing review it keeps.
        origin = f"沿用评审 {report['reused_from']}" if 'reused_from' in report else agent['session_id']
        lines.append(f"独立评审  {agent['provider']} / {agent['model']}  ·  {origin}")
    for row in report['findings']:
        level = '需修改' if row['severity'] == 'blocking' else '建议'
        lines.append(f"[{level}] {_source_location(row)} ({row['side']})  {row['impact']}")
        lines.extend((f"  触发条件  {row['trigger']}", f"  修正方向  {row['suggestion']}"))
    for row in report['checks']:
        lines.append(f"已审  {_source_location(row)} ({row['side']})  {row['reason']}")
    lines.extend('待核实  ' + gap for gap in report['gaps'])
    for row in report.get('runtime_checks', ()):
        target = row['entry'] + (f" · {row['params']}" if row.get('params') else '')
        lines.append(f"运行时待验证  {target}  {row['observe']}")
    lines.extend('诊断  ' + item['detail'] for item in report['diagnostics'])
    activity = report.get('activity')
    if isinstance(activity, dict) and activity.get('total'):
        lines.append(f"评审执行的命令  {activity['total']} 条，其中运行代码 {activity.get('code_runs', 0)} 条")
    return '\n'.join(lines)


class DeliveryReview:
    """One idempotent review request in an active turn, shared by development and Workbench."""

    def __init__(self, store: Any, turn: dict[str, Any] | str):
        self.store = store
        self.turn = turn
        self.selection: dict[str, Any] | None = None

    @property
    def _turn_id(self) -> str:
        return self.turn['id'] if isinstance(self.turn, dict) else str(self.turn)

    def request(self, arguments: Any) -> dict[str, Any]:
        if type(arguments) is not dict or arguments.keys() - {'entry', 'params'}:
            reject('评审只接受入口和参数文件。', 'invalid_request')
        if 'entry' in arguments:
            entry = arguments['entry']
            if not isinstance(entry, str) or ':' not in entry:
                reject('评审入口需要文件及函数名。', 'invalid_request')
            name, symbol = entry.rsplit(':', 1)
            if not symbol.isidentifier() or not plain_path(name).endswith('.py'):
                reject('无效的评审入口。', 'invalid_request')
        if 'params' in arguments:
            if 'entry' not in arguments:
                reject('评审参数需要指定入口。', 'invalid_request')
            plain_path(arguments['params'])
        tid = self._turn_id
        if self.selection is None:
            if self.store is not None:
                self.store.event(tid, 'review.requested', {'request_id': tid, 'selection': arguments})
            self.selection = dict(arguments)
        elif self.selection != arguments:
            reject('本轮已经提交了不同范围的评审。', 'conflict')
        return {
            'request_id': tid,
            'status': 'queued',
            'detail': '评审将在本轮开发进程结束后开始，结果保存在当前会话。',
        }


def report_events(report: dict[str, Any]):
    """Emit bounded store events for each finding/gap/runtime check/diagnostic/check and completion summary.

    The completion summary carries the review's ``activity`` (the commands the reviewer ran); like the other large
    summary fields it moves to ``review.material`` parts past 8 KiB.
    """
    for field in ('findings', 'gaps', 'runtime_checks', 'diagnostics', 'checks'):
        for item in report.get(field, ()):
            yield 'review.detail', {'field': field, 'item': item}
    completed = {
        key: report[key]
        for key in (
            'status',
            'reviewer',
            'review_id',
            'reused_from',
            'scope',
            'evidence_id',
            'goal',
            'rules_id',
            'guide_digest',
            'sources',
            'observations',
            'additional_read',
            'current',
            'complete',
            'budget',
            'units',
            'activity',
        )
        if key in report
    }
    for field in ('goal', 'sources', 'units', 'scope', 'activity'):
        value = completed.get(field)
        if value is None or len(_wire(value)) <= 8192:
            continue
        encoded = json.dumps(value, ensure_ascii=False)
        parts = [encoded[offset:offset + 4096] for offset in range(0, len(encoded), 4096)]
        for index, part in enumerate(parts):
            yield 'review.material', dict(field=field, index=index, count=len(parts), json_part=part)
        kept = {'scope': ('mode', 'entry', 'params', 'base'), 'activity': ('total', 'code_runs')}.get(field, ())
        completed[field] = dict(
            details_in_events=True,
            parts=len(parts),
            **({k: v for k, v in value.items() if k in kept} if kept else {}),
        )
    yield 'review.completed', completed


__all__ = [
    'DeliveryReview',
    'MAX_REPORT_BYTES',
    'REVIEW_TOPICS',
    'ReviewFormatError',
    '_checked_report',
    '_citation',
    '_clip',
    '_draft_summary',
    '_report_error',
    '_text',
    'extract_report_object',
    'missing_target_citations',
    'render_review',
    'report_events',
]
