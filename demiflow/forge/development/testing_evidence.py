"""Test runs as development evidence: the author's own pytest results, bound to the code they ran on.

The business Python of a development sandbox reports each finished pytest session over the turn's control channel
(``forge/tests``; the sandbox shims install the reporting plugin however pytest is started). On arrival the host binds
the record to the project source it observes at that moment. At the end of the turn the latest complete run on the
final candidate is the turn's test evidence; without one the author is asked to run the whole suite after its last
change. The platform never runs the tests itself. A skipped test verifies nothing, so the tests a run skipped or
expected to fail, with pytest's reason for each, travel with the evidence to the author, the reviewer and the page.
"""
from __future__ import annotations

from fnmatch import fnmatch
import json
from pathlib import PurePosixPath
import threading
from typing import Any, Callable, Mapping

from ..schema import ForgeError

FORMAT = 'demiflow_forge_test_run_v1'
MAX_RUNS = 32
RULE = 'DF-07'
OUTCOMES = ('passed', 'failed', 'errors', 'skipped', 'xfailed', 'xpassed')
# A skipped test: ``skip`` (counted in ``skipped``) or ``xfail`` (expected to fail, counted in ``xfailed``).
SKIP_KINDS = {'skip': 'skipped', 'xfail': 'xfailed'}
# pytest's own defaults, used when a run did not report its settings.
DEFAULT_PYTHON_FILES = ('test_*.py', '*_test.py')
DEFAULT_NORECURSEDIRS = ('*.egg', '.*', '_darcs', 'build', 'CVS', 'dist', 'node_modules', 'venv', '{arch}')
_TEXT = 300
_SHOWN_FAILURES = 8
_SHOWN_SKIPS = 8
_SKIPS_BYTES = 1536


def _invalid(field: str):
    raise ForgeError(f'Invalid test-run record: {field}', code='invalid_request')


def normalize_record(params: Any) -> dict[str, Any]:
    """The record a sandboxed test runner sent, validated and bounded; anything else is rejected."""
    if type(params) is not dict or params.get('format') != FORMAT:
        _invalid('format')

    def text(key, limit=_TEXT):
        value = params.get(key, '')
        if not isinstance(value, str) or len(value) > limit:
            _invalid(key)
        return value

    def count(value, key):
        if type(value) is not int or not 0 <= value <= 10_000_000:
            _invalid(key)
        return value

    def strings(key, limit):
        value = params.get(key, [])
        if not isinstance(value, list) or len(value) > limit or any(
                not isinstance(item, str) or len(item) > _TEXT for item in value):
            _invalid(key)
        return list(value)

    def flag(key):
        value = params.get(key, False)
        if type(value) is not bool:
            _invalid(key)
        return value

    outcomes = params.get('outcomes')
    if type(outcomes) is not dict or set(outcomes) != set(OUTCOMES):
        _invalid('outcomes')
    counts = {key: count(outcomes[key], 'outcomes') for key in OUTCOMES}
    exitstatus = params.get('exitstatus')
    if type(exitstatus) is not int or not -1 <= exitstatus <= 255:
        _invalid('exitstatus')
    roots = strings('roots', 32)
    if any(root.startswith('/') or '..' in PurePosixPath(root).parts for root in roots):
        _invalid('roots')
    skipped = params.get('skipped_tests', [])
    if not isinstance(skipped, list) or len(skipped) > 20 or any(
            type(item) is not dict or set(item) != {'nodeid', 'kind', 'reason'} or item['kind'] not in SKIP_KINDS
            or any(not isinstance(item[key], str) or len(item[key]) > _TEXT for key in ('nodeid', 'reason'))
            for item in skipped):
        _invalid('skipped_tests')
    if any(sum(item['kind'] == kind for item in skipped) > counts[key] for kind, key in SKIP_KINDS.items()):
        _invalid('skipped_tests')
    return dict(
        pytest=text('pytest', 32),
        roots=roots,
        outside_roots=flag('outside_roots'),
        node_ids=flag('node_ids'),
        keyword=text('keyword'),
        markexpr=text('markexpr'),
        deselected=count(params.get('deselected', 0), 'deselected'),
        collect_only=flag('collect_only'),
        testpaths=strings('testpaths', 16),
        python_files=strings('python_files', 16),
        norecursedirs=strings('norecursedirs', 32),
        selected=count(params.get('selected', 0), 'selected'),
        ran=count(params.get('ran', 0), 'ran'),
        outcomes=counts,
        collect_errors=count(params.get('collect_errors', 0), 'collect_errors'),
        failing=strings('failing', 20),
        skipped_tests=[dict(nodeid=item['nodeid'], kind=item['kind'], reason=item['reason']) for item in skipped],
        exitstatus=exitstatus,
        stopped=flag('stopped'),
    )


def _within(name: str, root: str) -> bool:
    root = root.strip('/')
    return root in ('', '.') or name == root or name.startswith(root + '/') or fnmatch(name, root + '/*')


def suite_files(facts: Mapping[str, Any], record: Mapping[str, Any] | None = None) -> list[str]:
    """The project's test files in a source snapshot, by the pytest settings a run reported (pytest's defaults otherwise)."""
    record = record or {}
    patterns = record.get('python_files') or DEFAULT_PYTHON_FILES
    norecurse = record.get('norecursedirs') or DEFAULT_NORECURSEDIRS
    testpaths = [path for path in (record.get('testpaths') or ()) if path.strip('/')]
    found = []
    for name, fact in facts.items():
        if fact is None or not name.endswith('.py'):
            continue
        parts = name.split('/')
        if parts[-1] == 'conftest.py' or not any(
                fnmatch(name if '/' in pattern else parts[-1], pattern) for pattern in patterns):
            continue
        if any(fnmatch(part, pattern) for part in parts[:-1] for pattern in norecurse):
            continue
        if testpaths and not any(_within(name, path) for path in testpaths):
            continue
        found.append(name)
    return sorted(found)


def shortfalls(record: Mapping[str, Any], files: list[str]) -> list[str]:
    """Why a run does not stand for the whole suite on that code (empty for a complete run)."""
    reasons = []
    if record['collect_only']:
        reasons.append('只收集了测试、没有运行（--collect-only）')
    if record['keyword']:
        reasons.append(f"用 -k 筛选了测试（{record['keyword'][:60]}）")
    if record['markexpr']:
        reasons.append(f"用 -m 筛选了测试（{record['markexpr'][:60]}）")
    if record['node_ids']:
        reasons.append('只运行了指定的测试用例')
    if record['deselected']:
        reasons.append(f"有 {record['deselected']} 项测试被排除")
    if record['exitstatus'] in (3, 4) or (record['exitstatus'] == 2 and not record['collect_errors']):
        reasons.append('pytest 没有正常结束')
    if record['stopped'] and record['ran'] < record['selected']:
        reasons.append('遇到失败后提前停止（-x / --maxfail）')
    uncovered = [name for name in files if not any(_within(name, root) for root in record['roots'])]
    if uncovered:
        reasons.append(f'没有覆盖 {len(uncovered)} 个测试文件（如 {uncovered[0]}）')
    return reasons


def outcome(record: Mapping[str, Any]) -> str:
    """``passed``, ``failed`` or ``no_tests``, as pytest itself decided the run."""
    counts = record['outcomes']
    if record['collect_errors'] or counts['failed'] or counts['errors'] or record['exitstatus'] in (1, 2, 3, 4):
        return 'failed'
    if record['exitstatus'] == 5 or not record['ran']:
        return 'no_tests'
    return 'passed'


def _shown_skips(items: list[dict[str, str]]) -> list[dict[str, str]]:
    """The first skipped tests, shortened to fit a small budget: a turn's result document has a display budget."""
    shown: list[dict[str, str]] = []
    size = 0
    for item in items[:_SHOWN_SKIPS]:
        entry = dict(nodeid=item['nodeid'][:160], kind=item['kind'], reason=item['reason'][:120])
        size += len(json.dumps(entry, ensure_ascii=False).encode('utf-8'))
        if shown and size > _SKIPS_BYTES:
            break
        shown.append(entry)
    return shown


def run_summary(record: Mapping[str, Any]) -> dict[str, Any]:
    """The counts a host shows and a reviewer reads, without anything that changes between identical runs.

    ``skipped_tests`` lists the first skipped or expected-to-fail tests with pytest's reason for each; ``skipped``
    plus ``xfailed`` is how many there were in all.
    """
    return dict(
        selected=record['selected'],
        ran=record['ran'],
        **record['outcomes'],
        collect_errors=record['collect_errors'],
        exitstatus=record['exitstatus'],
        failing=record['failing'][:_SHOWN_FAILURES],
        skipped_tests=_shown_skips(record['skipped_tests']),
    )


def _counts_text(record: Mapping[str, Any]) -> str:
    counts = record['outcomes']
    parts = [f"{counts['passed']} 项通过"]
    for key, label in (('failed', '失败'), ('errors', '出错'), ('skipped', '跳过'), ('xfailed', '预期失败')):
        if counts[key]:
            parts.append(f'{counts[key]} 项{label}')
    if record['collect_errors']:
        parts.append(f"{record['collect_errors']} 处收集错误")
    return '，'.join(parts)


def _skips_line(record: Mapping[str, Any]) -> str:
    """One line naming the tests a run skipped or expected to fail, with pytest's reasons; empty when there are none."""
    total = record['outcomes']['skipped'] + record['outcomes']['xfailed']
    if not total:
        return ''
    head = '[Forge] 跳过或预期失败的测试（用例与原因随测试回执交给评审）：'
    shown: list[str] = []
    for item in record['skipped_tests']:
        reason = ('预期失败：' if item['kind'] == 'xfail' else '') + (item['reason'][:80] or '未写原因')
        entry = f"{item['nodeid'][:160]}（{reason}）"
        if shown and len(head) + len('；'.join([*shown, entry])) > 340:
            break
        shown.append(entry)
    rest = '' if len(shown) == total else ('；' if shown else '') + f'共 {total} 项'
    return head + '；'.join(shown) + rest + '。'


def _notice(record: Mapping[str, Any], reasons: list[str], result: str, bound: bool) -> str:
    if not bound:
        return '[Forge] 已收到本次测试结果，但运行期间源码在变化，无法对应到代码版本；交付前请在改动完成后完整运行一次 pytest。'
    if reasons:
        return ('[Forge] 已记录：这次是部分运行（' + '；'.join(reasons[:2]) + '）。'
                '交付前需要在最后一次改动之后完整运行一次 pytest。')
    if result == 'failed':
        text = f'[Forge] 已记录：完整测试未通过（{_counts_text(record)}），对应当前代码。修复后请再完整运行一次。'
    elif result == 'no_tests':
        text = '[Forge] 已记录：完整运行，但没有收集到测试。'
    else:
        text = f'[Forge] 已记录测试回执：完整测试，{_counts_text(record)}，对应当前代码。'
    skips = _skips_line(record)
    return text + '\n' + skips if skips else text


class RunLedger:
    """The test runs one development turn reported, each bound to the candidate source observed when it arrived.

    ``snapshot`` returns the project's current source facts (``source_snapshot.capture``) and ``identity`` their
    candidate digest; the turn's final candidate is identified the same way, so a run counts only for the exact code
    it ran on.
    """

    def __init__(self, snapshot: Callable[[], Mapping[str, Any]], identity: Callable[[Mapping[str, Any]], str]):
        self._snapshot = snapshot
        self._identity = identity
        self._lock = threading.Lock()
        self._runs: list[dict[str, Any]] = []

    def record(self, params: Any) -> dict[str, Any]:
        """Bind one reported run to the current source; the answer (with a short notice) goes back to the runner."""
        run = normalize_record(params)
        try:
            facts = self._snapshot()
            digest = self._identity(facts)
        except (ForgeError, OSError, ValueError):
            facts, digest = {}, None
        reasons = shortfalls(run, suite_files(facts, run)) if digest is not None else ['运行期间源码在变化']
        result = outcome(run)
        with self._lock:
            self._runs.append(dict(run=run, digest=digest, reasons=reasons, outcome=result))
            del self._runs[:-MAX_RUNS]
        return dict(recorded=True, complete=not reasons, outcome=result,
                    notice=_notice(run, reasons, result, digest is not None))

    @property
    def runs(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._runs)

    def evidence(self, facts: Mapping[str, Any]) -> dict[str, Any]:
        """The turn's test evidence for the final candidate ``facts``, as a ``checks`` item.

        ``status`` is ``passed`` / ``failed`` for a complete run on exactly this candidate, ``incomplete`` when the
        candidate has test files but no such run (``kind``: ``missing``, ``partial`` or ``stale``), and
        ``not_applicable`` when it has no test files.
        """
        runs = self.runs
        try:
            digest = self._identity(facts)
        except (ForgeError, OSError, ValueError):
            digest = None
        files = suite_files(facts, runs[-1]['run'] if runs else None)
        final = [item for item in runs if digest is not None and item['digest'] == digest]
        complete = [item for item in final if not item['reasons']]
        item: dict[str, Any] = dict(test_files=len(files), runs=len(runs), diagnostics=[])
        if complete:
            chosen = complete[-1]
            record = chosen['run']
            item['run'] = run_summary(record)
            if chosen['outcome'] == 'failed':
                failing = record['failing'] or ['(详见测试输出)']
                item.update(status='failed', kind='failed',
                            summary=f'完整测试未通过：{_counts_text(record)}（对应最终代码）')
                item['diagnostics'] = [dict(rule=RULE, path=name.split('::')[0], detail=f'测试未通过：{name}')
                                       for name in failing[:_SHOWN_FAILURES]]
            elif not files and chosen['outcome'] == 'no_tests':
                item.update(status='not_applicable', kind='no_tests', summary='候选中没有测试文件')
            else:
                item.update(status='passed', kind='passed', summary=f'完整测试：{_counts_text(record)}（对应最终代码）')
        elif not files:
            item.update(status='not_applicable', kind='no_tests', summary='候选中没有测试文件')
        elif final:
            reasons = final[-1]['reasons']
            item.update(status='incomplete', kind='partial',
                        summary='最后一次改动后只跑了部分测试：' + '；'.join(reasons[:3]))
        elif any(not run['reasons'] for run in runs):
            item.update(status='incomplete', kind='stale', summary='完整测试之后源码又有改动，最后一次改动后没有再完整运行')
        else:
            item.update(status='incomplete', kind='missing', summary='本轮改动后平台没有收到完整运行 pytest 的结果')
        if item['status'] == 'incomplete':
            item['diagnostics'] = [dict(rule=RULE, path='', detail='最后一次改动后没有跑完整测试：' + item['summary'])]
        item['diagnostic_count'] = len(item['diagnostics'])
        return item


__all__ = [
    'FORMAT',
    'RunLedger',
    'normalize_record',
    'outcome',
    'run_summary',
    'shortfalls',
    'suite_files',
]
