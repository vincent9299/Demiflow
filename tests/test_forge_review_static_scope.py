"""The independent review is static: it reads the candidate, the host's checks and the platform's test record, lists
what only a real run can confirm as runtime checks instead of gaps, and reads the reference material the author reads."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from demiflow.forge.development import loop, review_references
from demiflow.forge.review import render_review, report_events, review_project
from demiflow.forge.review.service import GUIDE, RESPONSE_INSTRUCTIONS
from demiflow.forge.runtime.sandbox.policy import authorized_read_roots
from test_forge_development_loop import response_for

RUNTIME = dict(entry='flows/train.py:run', params='configs/train.json', observe='训练产出两个检查点并写入模型清单')


@pytest.fixture
def project(tmp_path):
    root = tmp_path / 'proj'
    (root / 'flows').mkdir(parents=True)
    (root / 'flows' / 'train.py').write_text('def run(rows):\n    return rows\n')
    return root


def reviewer_with(extra, calls=None):
    def reviewer(prompt):
        if calls is not None:
            calls.append(prompt)
        response = response_for(prompt)
        response['report'].update(extra)
        return response
    return reviewer


def test_runtime_checks_are_reported_but_never_hold_back_a_passing_review(project):
    result = review_project(project, goal='Train the adapter', paths=('flows/train.py',),
                            reviewer=reviewer_with(dict(runtime_checks=[RUNTIME])))
    assert result['status'] == 'passed' and result['gaps'] == []
    assert result['runtime_checks'] == [RUNTIME]
    assert '运行时待验证  flows/train.py:run · configs/train.json  训练产出两个检查点并写入模型清单' in render_review(result)
    details = [data for kind, data in report_events(result) if kind == 'review.detail']
    assert dict(field='runtime_checks', item=RUNTIME) in details
    # A material gap still leaves the review incomplete.
    gapped = review_project(project, goal='Train the adapter', paths=('flows/train.py',),
                            reviewer=reviewer_with(dict(gaps=['上游交付表不在读取范围内，无法核对字段'])))
    assert gapped['status'] == 'incomplete'


def test_a_malformed_runtime_check_is_repaired_once(project):
    calls = []
    answers = iter([dict(runtime_checks=[dict(entry='flows/train.py:run')]), dict(runtime_checks=[RUNTIME])])

    def reviewer(prompt):
        calls.append(prompt)
        response = response_for(calls[0])  # the repair request appends its errors after the original request
        response['report'].update(next(answers))
        return response

    result = review_project(project, goal='Train the adapter', paths=('flows/train.py',), reviewer=reviewer)
    assert len(calls) == 2 and 'runtime_checks[1].observe' in calls[1]
    assert result['status'] == 'passed' and result['runtime_checks'] == [RUNTIME]


def test_reports_without_runtime_checks_stay_valid(project):
    result = review_project(project, goal='Train the adapter', paths=('flows/train.py',),
                            reviewer=reviewer_with({}))
    assert result['status'] == 'passed' and result['runtime_checks'] == []


def test_instructions_and_guide_state_the_static_review_and_its_report_fields():
    assert 'The review is static: read and reason, never execute.' in RESPONSE_INSTRUCTIONS
    assert '`runtime_checks`' in RESPONSE_INSTRUCTIONS and '"runtime_checks":[{"entry"' in RESPONSE_INSTRUCTIONS
    assert 'A missing or partial `test_run` is enforced by the' in RESPONSE_INSTRUCTIONS
    assert 'skipped or expected to fail are in its `skipped_tests`' in RESPONSE_INSTRUCTIONS
    guide = GUIDE.read_text(encoding='utf-8')
    assert '评审不运行任何代码' in guide and '`test_run`' in guide and '"runtime_checks"' in guide
    assert '`skipped_tests`' in guide and '按原因判断跳过是否成立' in guide
    assert '运行是否通过需有对应记录' not in guide  # the review no longer asks for evidence a static review cannot hold


def _reference_tree(tmp_path, project):
    original = tmp_path / 'legacy' / 'training'
    original.mkdir(parents=True)
    (original / 'train.py').write_text('LR = 1e-4\n')
    table = tmp_path / 'deliveries' / 'pairs.lance'
    table.mkdir(parents=True)
    (project / 'configs').mkdir(exist_ok=True)
    (project / 'configs' / 'train.json').write_text(json.dumps({'pairs': {'uri': str(table), 'version': 3}}))
    secret = tmp_path / 'secret'
    secret.mkdir()
    return original, table, secret


def test_review_references_follow_the_requirement_and_the_declared_tables_within_the_authors_grant(tmp_path, project):
    original, table, secret = _reference_tree(tmp_path, project)
    requirement = (f'原有实现在这里（只读参考）：{original}。\n'
                   f'不要动 {project}/flows，参考 {tmp_path} 也不行；{tmp_path}/missing 与 {secret}、'
                   f'{tmp_path}/.hidden 都不算。')
    (tmp_path / '.hidden').mkdir()
    refs = review_references(project, requirement, denied_paths=(secret,))
    # The named implementation and the declared external table; not the project, an ancestor of it, a missing
    # or hidden path, nor a denied one.
    assert set(refs) == {original.resolve(), table.resolve()}
    # An author confined to explicit read roots never lends the review more than those roots.
    assert review_references(project, requirement, read_roots=(original.parent,)) == (original.resolve(),)
    # The review sandbox admits them the way it admits any granted read root.
    granted = authorized_read_roots(project, read_roots=refs)
    assert str(original.resolve()) in granted and str(table.resolve()) in granted


def test_the_review_session_reads_the_references_with_its_standing_scope(tmp_path, project, monkeypatch):
    original, table, _ = _reference_tree(tmp_path, project)
    seen = []

    def run_session_once(options, prompt, *, callbacks=None, lease_fd=None):
        seen.append(options)
        return SimpleNamespace(agent_name='fake', model='m', session_id='s',
                               output_text='{"checks":[],"findings":[],"gaps":[]}')

    monkeypatch.setattr(loop._session_mod, 'run_session_once', run_session_once)
    standing = tmp_path / 'standing'
    standing.mkdir()
    reviewer = loop.build_session_reviewer(
        project, mode='restricted', agent='fake', agent_config=dict(model='m'), read_roots=(standing,),
        references=lambda: review_references(project, f'参考 {original}'),
    )
    reviewer('prompt')
    assert seen[0].role == 'readonly' and seen[0].project_python is None
    assert seen[0].read_roots == (standing, original.resolve(), table.resolve())

    def broken():
        raise loop.ForgeError('requirement unavailable', code='conflict')

    loop.build_session_reviewer(project, mode='restricted', agent='fake', agent_config=dict(model='m'),
                                read_roots=(standing,), references=broken)('prompt')
    assert seen[1].read_roots == (standing,)
