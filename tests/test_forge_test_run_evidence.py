"""A turn that changed code carries a complete pytest run on its final code as test evidence (development loop).

The evidence is the platform's record of the author's own run; the platform never runs the tests. Missing or partial
evidence is reworked like a failed check, and the reviewer reads the record instead of running anything.
"""
import json

import pytest

from demiflow.forge.development import assess_turn, build_rework_prompt
from demiflow.forge.development import loop
from demiflow.forge.development.testing_evidence import FORMAT, RunLedger, shortfalls, suite_files
from demiflow.forge.review import review_project
from test_forge_development_loop import response_for

AUTHOR = dict(provider='codex', session='s', completed=True, acknowledged=True, cleanup='active')
FACTS = {
    'operators/value.py': dict(sha256='a'),
    'tests/test_value.py': dict(sha256='b'),
    'tests/conftest.py': dict(sha256='c'),
    'tests/fixtures/sample_test.py': dict(sha256='d'),
    'build/tests/test_copy.py': dict(sha256='e'),
    'README.md': dict(sha256='f'),
}


def record(**overrides):
    value = dict(format=FORMAT, pytest='9.1.1', roots=['tests'], outside_roots=False, node_ids=False, keyword='',
                 markexpr='', deselected=0, collect_only=False, testpaths=['tests'],
                 python_files=['test_*.py', '*_test.py'], norecursedirs=[], selected=4, ran=4,
                 outcomes=dict(passed=4, failed=0, errors=0, skipped=0, xfailed=0, xpassed=0),
                 collect_errors=0, failing=[], exitstatus=0, stopped=False)
    value.update(overrides)
    return value


class Source:
    """The project source a ledger observes; ``version`` stands for the candidate digest."""

    def __init__(self):
        self.version = 'v1'
        self.facts = dict(FACTS)

    def snapshot(self):
        return dict(self.facts, __version__=dict(sha256=self.version))


def ledger_for(source):
    return RunLedger(source.snapshot, lambda facts: facts['__version__']['sha256'])


def test_suite_files_follow_the_runs_pytest_settings():
    assert suite_files(FACTS, record()) == ['tests/fixtures/sample_test.py', 'tests/test_value.py']
    assert suite_files(FACTS, record(testpaths=[], norecursedirs=['build'])) == [
        'tests/fixtures/sample_test.py', 'tests/test_value.py']
    # pytest's own defaults when a run reported nothing (build/ is not collected by default).
    assert suite_files(FACTS) == ['tests/fixtures/sample_test.py', 'tests/test_value.py']


def test_shortfalls_name_every_way_a_run_can_miss_part_of_the_suite():
    files = ['tests/a/test_x.py', 'tests/test_y.py']
    assert shortfalls(record(), files) == []
    assert shortfalls(record(roots=['']), files) == []
    assert shortfalls(record(roots=['tests/a']), files) == ['没有覆盖 1 个测试文件（如 tests/test_y.py）']
    assert shortfalls(record(keyword='slow and not gpu'), files) == ['用 -k 筛选了测试（slow and not gpu）']
    assert shortfalls(record(markexpr='unit'), files) == ['用 -m 筛选了测试（unit）']
    assert shortfalls(record(node_ids=True), files) == ['只运行了指定的测试用例']
    assert shortfalls(record(deselected=2), files) == ['有 2 项测试被排除']
    assert shortfalls(record(collect_only=True, ran=0), files) == ['只收集了测试、没有运行（--collect-only）']
    assert shortfalls(record(stopped=True, ran=1), files) == ['遇到失败后提前停止（-x / --maxfail）']
    assert shortfalls(record(exitstatus=2), files) == ['pytest 没有正常结束']
    # Collection errors interrupt pytest too, but that run is complete and failing, not partial.
    assert shortfalls(record(exitstatus=2, collect_errors=1, ran=0), files) == []


def test_evidence_is_the_latest_complete_run_on_exactly_the_final_code():
    source = Source()
    ledger = ledger_for(source)
    assert ledger.evidence(source.snapshot())['kind'] == 'missing'
    answer = ledger.record(record(roots=['tests/test_value.py']))
    assert answer['complete'] is False and '部分运行' in answer['notice']
    assert ledger.evidence(source.snapshot())['kind'] == 'partial'
    answer = ledger.record(record())
    assert answer == dict(recorded=True, complete=True, outcome='passed',
                          notice='[Forge] 已记录测试回执：完整测试，4 项通过，对应当前代码。')
    passed = ledger.evidence(source.snapshot())
    assert (passed['status'], passed['run']['passed'], passed['diagnostic_count']) == ('passed', 4, 0)
    # A later partial run on the same code leaves the complete run standing.
    ledger.record(record(keyword='value'))
    assert ledger.evidence(source.snapshot())['status'] == 'passed'
    source.version = 'v2'
    stale = ledger.evidence(source.snapshot())
    assert (stale['status'], stale['kind']) == ('incomplete', 'stale')
    ledger.record(record(outcomes=dict(passed=3, failed=1, errors=0, skipped=0, xfailed=0, xpassed=0),
                         failing=['tests/test_value.py::test_edge'], exitstatus=1))
    failed = ledger.evidence(source.snapshot())
    assert failed['status'] == 'failed'
    assert failed['diagnostics'] == [dict(rule='DF-07', path='tests/test_value.py', detail='测试未通过：tests/test_value.py::test_edge')]
    source.facts, source.version = {'operators/value.py': dict(sha256='a')}, 'v3'
    assert ledger.evidence(source.snapshot())['status'] == 'not_applicable'


def test_records_are_validated_and_a_source_that_moves_during_the_run_binds_nothing():
    source = Source()
    ledger = ledger_for(source)
    for bad in ({}, record(format='x'), record(roots=['../escape']), record(selected=-1),
                record(outcomes=dict(passed=1)), record(failing=['x'] * 21)):
        with pytest.raises(ValueError, match='Invalid test-run record'):
            ledger.record(bad)

    def moving():
        raise loop.ForgeError('Source changed during snapshot', code='conflict')

    unbound = RunLedger(moving, lambda facts: 'never')
    answer = unbound.record(record())
    assert answer['complete'] is False and '无法对应到代码版本' in answer['notice']
    assert unbound.evidence(source.snapshot())['kind'] == 'missing'


@pytest.fixture
def checked(monkeypatch):
    """Static checks that pass, so a test exercises only the test-evidence part of the turn's gate."""
    passing = dict(status='passed', diagnostics=[], diagnostic_count=0)
    monkeypatch.setattr(loop, 'check_project', lambda root, **kw: dict(
        status='passed', native_flow=dict(passing), project_layout=dict(passing), definitions=(), entries=['e']))
    monkeypatch.setattr(loop, '_plan_relevant', lambda paths: False)


def evidence(status, kind, **extra):
    item = dict(status=status, kind=kind, summary=extra.pop('summary', kind), test_files=1, runs=1,
                diagnostics=extra.pop('diagnostics', []), **extra)
    item['diagnostic_count'] = len(item['diagnostics'])
    return item


MISSING = evidence('incomplete', 'missing', summary='本轮改动后平台没有收到完整运行 pytest 的结果',
                   diagnostics=[dict(rule='DF-07', path='', detail='最后一次改动后没有跑完整测试：…')])
PASSED = evidence('passed', 'passed', summary='完整测试：4 项通过（对应最终代码）', run=dict(selected=4, passed=4))
FAILED = evidence('failed', 'failed', summary='完整测试未通过：3 项通过，1 项失败（对应最终代码）',
                  run=dict(selected=4, passed=3, failed=1),
                  diagnostics=[dict(rule='DF-07', path='tests/test_value.py', detail='测试未通过：tests/test_value.py::test_edge')])


def test_a_code_change_without_a_complete_run_is_unverified_and_reworked(tmp_path, checked):
    (tmp_path / 'operators').mkdir()
    (tmp_path / 'operators' / 'value.py').write_text('def run(row):\n    return row\n')
    receipt = assess_turn(tmp_path, author=AUTHOR, goal='Keep rows', changes=[dict(path='operators/value.py')],
                          tests=MISSING)
    assert receipt['checks']['tests']['status'] == 'incomplete'
    assert receipt['status'] == 'incomplete' and receipt['feedback']['round'] == 1
    assert '[测试回执 · DF-07] 最后一次改动后没有跑完整测试' in receipt['feedback']['text']
    assert '不加 `-k`/`-m`' in receipt['feedback']['text']


def test_a_failing_complete_run_needs_changes_and_names_the_failing_tests(tmp_path, checked):
    receipt = assess_turn(tmp_path, author=AUTHOR, goal='Keep rows', changes=[dict(path='operators/value.py')],
                          tests=FAILED)
    assert receipt['status'] == 'invalid'
    assert '最后一次完整测试未通过' in receipt['feedback']['text']
    assert 'tests/test_value.py::test_edge' in receipt['feedback']['text']


def test_a_turn_without_code_changes_needs_no_test_run(tmp_path, checked):
    receipt = assess_turn(tmp_path, author=AUTHOR, goal='Explain', changes=[dict(path='README.md')], tests=MISSING)
    assert receipt['checks']['tests']['status'] == 'not_applicable'
    assert receipt['feedback'] is None and receipt['status'] == 'checked'


def test_the_reviewer_reads_the_test_record_and_a_passing_turn_passes(tmp_path, checked):
    (tmp_path / 'operators').mkdir()
    (tmp_path / 'operators' / 'value.py').write_text('def run(row):\n    return row\n')
    prompts = []

    def reviewer(prompt):
        prompts.append(prompt)
        return response_for(prompt)

    receipt = assess_turn(tmp_path, author=AUTHOR, goal='Keep rows', changes=[dict(path='operators/value.py')],
                          auto_review=True, reviewer=reviewer, tests=PASSED)
    observations = json.loads(prompts[0].split('\n\n')[-1])['host_observations']
    (test_run,) = [row for row in observations if row['source'] == 'test_run']
    assert json.loads(test_run['detail'])['status'] == 'passed'
    assert receipt['status'] == 'passed' and receipt['feedback'] is None
    assert 'The review is static' in prompts[0] and '`runtime_checks`' in prompts[0]


def test_a_round_that_only_runs_the_tests_keeps_the_rounds_passing_review(tmp_path):
    (tmp_path / 'operators').mkdir()
    (tmp_path / 'operators' / 'value.py').write_text('def run(row):\n    return row\n')
    calls = []

    def reviewer(prompt):
        calls.append(prompt)
        return response_for(prompt)

    def observations(stage, test_status):
        static = dict(source='native_flow', detail=json.dumps(dict(stage=stage, status='passed', diagnostic_count=0)))
        return [static, loop._test_run_observation(evidence(test_status, test_status))]

    identity = dict(provider='fixture', model='deterministic')
    review = dict(goal='Keep rows', paths=('operators/value.py',), reviewer=reviewer, reviewer_identity=identity)
    first = review_project(tmp_path, **review, observations=observations('author_submission', 'incomplete'))
    assert first['status'] == 'passed' and len(calls) == 1
    kept = review_project(tmp_path, **review, observations=observations('recheck_after_feedback', 'passed'),
                          previous=first)
    assert kept['reused_from'] == first['review_id'] and len(calls) == 1
    # The kept verdict shows its grounds: the citations still hold for the identical candidate.
    assert kept['checks'] == first['checks'] and kept['checks']


def test_rework_prompt_keeps_its_signature_for_callers_without_test_evidence():
    assert build_rework_prompt(None, None) is None
    assert build_rework_prompt(None, None, tests=PASSED) is None
    assert '最后一次改动后没有跑完整测试' in build_rework_prompt(None, None, tests=MISSING)
