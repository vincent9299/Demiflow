from hashlib import sha256
import json

from click.testing import CliRunner
import pytest

from demiflow.cli import main
import demiflow.forge.review as review_pkg
from demiflow.forge.review import render_review, review_project
from demiflow.forge.schema import ForgeError


@pytest.fixture
def project(tmp_path):
    module = tmp_path / 'operators' / 'normalize.py'
    module.parent.mkdir()
    module.write_text('def normalize(row):\n    return row["name"].lower()\n', encoding='utf-8')
    return tmp_path


def response():
    reference = dict(
        topic='intent',
        path='operators/normalize.py',
        line=2,
        side='after',
        quote='return row["name"].lower()',
    )
    return dict(
        provider='fixture-agent',
        model='fixture-model',
        session_id='fixture-session',
        report=dict(
            checks=[dict(reference, reason='The implementation lowercases names.')],
            findings=[],
            gaps=[],
        ),
    )


def invoke(project, payload):
    return review_project(
        project,
        paths=('operators/normalize.py',),
        goal='Normalize names',
        reviewer=lambda prompt: payload,
    )


def test_each_review_has_its_own_identity_and_bound_evidence(project):
    outcome = invoke(project, response())
    assert outcome['status'] == 'passed' and outcome['reviewer']['session_id'] == 'fixture-session'
    assert outcome['checks'][0]['line'] == 2
    assert outcome['review_id'] != invoke(project, response())['review_id']


@pytest.mark.parametrize(('before', 'after', 'side', 'expected'), [
    (None, '', 'after', 'passed'),
    ('', None, 'before', 'passed'),
    ('', None, 'after', 'incomplete'),
    (None, 'value = 2\n', 'after', 'incomplete'),
    ('', 'value = 2\n', 'before', 'incomplete'),
    ('value = 2\n', '', 'after', 'incomplete'),
])
def test_empty_file_citation_matches_the_present_side_and_only_empty_content(project, before, after, side, expected):
    name = 'operators/__init__.py'
    if after is not None:
        (project / name).write_text(after, encoding='utf-8')
    prior = {
        name: dict(
            before=before,
            after_sha256=sha256(after.encode('utf-8')).hexdigest() if after is not None else None,
        )
    }
    candidate = response()
    candidate['report']['checks'] = [
        dict(
            topic='wiring',
            path=name,
            side=side,
            empty_file=True,
            reason='Checked presence of the package initializer.',
        )
    ]
    result = review_project(
        project,
        paths=(name,),
        prior_sources=prior,
        goal='Check the initializer',
        reviewer=lambda prompt: candidate,
    )
    assert result['status'] == expected
    if expected == 'passed':
        assert result['checks'][0]['empty_file'] and 'line' not in result['checks'][0]
        assert f'{name} ({side})' in render_review(result)


def test_removed_target_reaches_the_reviewer_marked_deleted_and_is_cited_on_its_before_side(project):
    name, added = 'operators/legacy.py', 'operators/normalize.py'
    prior = {
        name: dict(before='def legacy(row):\n    return row\n', after_sha256=None),
        added: dict(before=None, after_sha256=sha256((project / added).read_bytes()).hexdigest()),
    }
    seen = []

    def reviewer(prompt):
        seen.append(prompt)
        candidate = response()
        candidate['report']['checks'].append(dict(
            topic='intent',
            path=name,
            side='before',
            line=2,
            quote='return row',
            reason='The removed pass-through had no remaining caller.',
        ))
        return candidate

    result = review_project(
        project,
        paths=(added, name),
        prior_sources=prior,
        goal='Normalize names and remove the legacy pass-through',
        reviewer=reviewer,
    )
    files = json.loads(seen[0].split('\n')[-1])['files']
    assert files[name]['deleted'] is True and files[name]['role'] == 'target'
    assert 'after' not in files[name] and files[name]['before_lines'] == 2
    assert 'deleted' not in files[added] and 'before' not in files[added]
    assert '"deleted": true' in seen[0]
    # The review is static: it relies on the host's checks and runs nothing itself.
    assert 'Do not run project code, tests, scripts or Forge\nchecks' in seen[0]
    assert 'Rely on them instead of re-running anything' in seen[0]
    assert result['status'] == 'passed' and result['checks'][1]['side'] == 'before'


def test_dependency_credentials_stay_out_of_provider_requests_and_still_invalidate_review(project):
    config = project / 'pyproject.toml'
    req = 'widgets @ https://fixture-user:fixture-pass@packages.example.org/widgets.whl?token=fixture-signature'
    declared = f'[project]\ndependencies = ["{req}", "packaging>=20"]\n[tool.demiflow.packages]\n'
    config.write_text(declared, encoding='utf-8')
    sent = []

    def reviewer(prompt):
        sent.append(prompt)
        return response()

    def review():
        return review_project(
            project,
            goal='Check dependencies',
            paths=['operators/normalize.py'],
            observations=[{'source': 'forge_check', 'detail': f'Missing {req}'}],
            reviewer=reviewer,
        )

    first = review()
    config.write_text(declared.replace('fixture-pass', 'rotated-pass'), encoding='utf-8')
    second = review()
    assert first['status'] == second['status'] == 'passed'
    assert first['evidence_id'] != second['evidence_id']
    assert len(sent) == 2
    request = json.loads(sent[0].split('\n')[-1])
    assert request['project_dependencies']['declaration_sha256'] == sha256(declared.encode('utf-8')).hexdigest()
    assert request['project_dependencies']['requirements'][1] == 'packaging>=20'
    assert '2 | dependencies' in request['files']['pyproject.toml']['after']
    for prompt in sent:
        assert 'packages.example.org/widgets.whl' in prompt
        assert all(
            value not in prompt
            for value in ('fixture-user', 'fixture-pass', 'fixture-signature', 'rotated-pass')
        )


def test_review_must_cite_source_at_the_claimed_location(project):
    cases = (
        ({'line': 1}, '源码不匹配'),
        ({'line': 99}, '行号越界'),
        ({'line': True}, 'line 必须为整数'),
        ({'path': '../elsewhere'}, 'path 不在本次评审材料中'),
        ({'side': 'before'}, '缺少 operators/normalize.py 的 before 版本源码'),
        ({'quote': 'return row["name"].upper()'}, '源码不匹配'),
    )
    for updates, expected in cases:
        candidate = response()
        candidate['report']['checks'][0].update(updates)
        outcome = invoke(project, candidate)
        assert outcome['status'] == 'incomplete' and outcome['diagnostics']
        detail = outcome['diagnostics'][0]['detail']
        assert '独立评审报告缺少必要字段或源码依据' in detail
        assert expected in detail, (updates, detail)


def test_incomplete_review_includes_specific_reason_and_draft_summary(project):
    candidate = response()
    candidate['report']['findings'] = [
        dict(
            topic='wiring',
            path='operators/normalize.py',
            line=2,
            side='after',
            quote='wrong quote',
            severity='blocking',
            trigger='missing key',
            impact='KeyError on name',
            suggestion='use row.get("name")',
        )
    ]
    outcome = invoke(project, candidate)
    assert outcome['status'] == 'incomplete'
    details = [row['detail'] for row in outcome['diagnostics']]
    assert any('findings[1]' in d and '源码不匹配' in d for d in details), details
    assert any('原始输出摘要' in d and 'KeyError on name' in d for d in details), details

    empty_checks = response()
    empty_checks['report']['checks'] = []
    outcome_empty = invoke(project, empty_checks)
    assert outcome_empty['status'] == 'incomplete'
    assert 'checks 为空' in outcome_empty['diagnostics'][0]['detail']


def test_blocker_optional_suggestion_and_gap_have_distinct_effects(project):
    candidate = response()
    reference = candidate['report']['checks'][0]
    candidate['report']['findings'] = [
        dict(
            reference,
            severity='suggestion',
            trigger='when input is missing',
            impact='the sample is skipped',
            suggestion='include a sample',
        )
    ]
    assert invoke(project, candidate)['status'] == 'passed'
    candidate['report']['gaps'].append('Missing business output contract')
    assert invoke(project, candidate)['status'] == 'incomplete'
    candidate['report']['findings'][0]['severity'] = 'blocking'
    assert invoke(project, candidate)['status'] == 'invalid'


def test_inflight_changes_cannot_receive_a_current_report(project):
    def reviewer(prompt):
        assert '2 | ' in prompt and 'Normalize names' in prompt
        (project / 'operators' / 'normalize.py').write_text('def normalize(row): return row\n', encoding='utf-8')
        return response()

    outcome = review_project(project, goal='Normalize names', paths=['operators/normalize.py'], reviewer=reviewer)
    assert outcome['status'] == 'incomplete' and outcome['gaps']


def test_model_unavailable_and_fabricated_pass_are_incomplete(project):
    def unavailable(prompt):
        raise ForgeError('Provider unavailable', code='inspection_incomplete')

    outcome = review_project(project, goal='Check', paths=['operators/normalize.py'], reviewer=unavailable)
    assert outcome['status'] == 'incomplete' and outcome['diagnostics'][0]['detail'] == 'Provider unavailable'
    assert invoke(project, {'status': 'passed'})['status'] == 'incomplete'


def test_multiple_deliverables_need_individual_source_evidence(project):
    (project / 'operators' / 'extra.py').write_text('def extra(): return 1\n', encoding='utf-8')
    result = review_project(
        project,
        paths=('operators/normalize.py', 'operators/extra.py'),
        goal='Check both',
        reviewer=lambda p: response(),
    )
    assert result['status'] == 'incomplete' and 'extra.py' in str(result['gaps'])


def test_readme_and_on_demand_project_files_are_legitimate_citations_while_private_paths_fail(project):
    (project / 'README.md').write_text('# Name Pipeline\nAll names must be lowercase.\n', encoding='utf-8')
    (project / 'configs').mkdir()
    (project / 'configs' / 'policy.json').write_text('{\n  "lowercase": true\n}\n', encoding='utf-8')
    (project / 'configs' / 'credentials.json').write_text('{"secret": "nope"}\n', encoding='utf-8')

    candidate = response()
    candidate['report']['checks'].extend([
        dict(
            topic='intent',
            path='README.md',
            side='after',
            line=2,
            quote='All names must be lowercase.',
            reason='Matches top-level README specification.',
        ),
        dict(
            topic='wiring',
            path='configs/policy.json',
            side='after',
            line=2,
            quote='"lowercase": true',
            reason='Inspected config on demand in readonly workspace.',
        ),
    ])
    result = review_project(
        project,
        goal='Normalize names',
        paths=['operators/normalize.py'],
        reviewer=lambda prompt: candidate,
    )
    assert result['status'] == 'passed' and result['complete'] and result['current']
    source_paths = {row['path'] for row in result['sources']}
    assert {'operators/normalize.py', 'README.md', 'configs/policy.json'} <= source_paths

    for forbidden in ('../outside.py', 'configs/credentials.json', 'tests/absent.py', 'data_tools/legacy.py'):
        bad = response()
        bad['report']['checks'].append(
            dict(topic='wiring', path=forbidden, side='after', line=1, quote='{', reason='Invalid scope')
        )
        rejected = review_project(
            project,
            goal='Check forbidden scope',
            paths=['operators/normalize.py'],
            reviewer=lambda prompt: bad,
        )
        assert rejected['status'] == 'incomplete' and rejected['diagnostics'], forbidden


def test_large_candidate_avoids_prompt_overflow_and_reviews_in_single_pass(project):
    paths = ['operators/normalize.py']
    for idx in range(8):
        rel = f'operators/large_{idx}.py'
        body = f'def op_{idx}(row):\n    return row["v"] + {idx}\n' + ('# padding line for size\n' * 2400)
        (project / rel).write_text(body, encoding='utf-8')
        paths.append(rel)

    calls = []

    def reviewer(prompt):
        calls.append(prompt)
        req = json.loads(prompt.split('\n')[-1])
        assert req['files']['operators/large_0.py'].get('on_demand_read') is True
        assert req['files']['operators/large_0.py']['after_lines'] > 2400
        checks = [
            dict(
                topic='intent',
                path='operators/normalize.py',
                side='after',
                line=2,
                quote='return row["name"].lower()',
                reason='Checked normalize.',
            ),
            *(
                dict(
                    topic='execution',
                    path=f'operators/large_{idx}.py',
                    side='after',
                    line=2,
                    quote=f'return row["v"] + {idx}',
                    reason=f'Read large_{idx} directly on demand.',
                )
                for idx in range(8)
            ),
        ]
        return json.dumps(dict(checks=checks, findings=[], gaps=[]))

    outcome = review_project(project, goal='Review all large modules without sharding', paths=paths, reviewer=reviewer)
    assert len(calls) == 1
    assert len(calls[0].encode('utf-8')) < 96 * 1024
    assert outcome['status'] == 'passed' and outcome['complete'] and outcome['current']


def test_cli_json_and_human_output(project, monkeypatch):
    real_review_project = review_pkg.review_project

    def stubbed_review_project(root, **kwargs):
        kwargs['reviewer'] = lambda prompt: response()
        return real_review_project(root, **kwargs)

    monkeypatch.setattr(review_pkg, 'review_project', stubbed_review_project)
    cli = CliRunner()
    args = [
        'forge',
        'review',
        '--root',
        str(project),
        '--goal',
        'Normalize names',
        '--path',
        'operators/normalize.py',
    ]
    human = cli.invoke(main, args)
    assert human.exit_code == 0 and 'operators/normalize.py:2' in human.output
    result = cli.invoke(main, [*args, '--json'])
    assert result.exit_code == 0 and json.loads(result.output)['status'] == 'passed'
    bad = cli.invoke(main, [*args, '--entry', 'module.py:run', '--json'])
    assert bad.exit_code == 2 and json.loads(bad.output)['status'] == 'failed'
