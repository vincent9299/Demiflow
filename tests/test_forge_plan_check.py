"""forge check resolves each registered execution plan the way a run does (development guide DF-08)."""
import json

from click.testing import CliRunner

from demiflow.cli import main as cli_main
from demiflow.forge.development.check import register_flow
from demiflow.forge.development.loop import _plan_relevant, build_rework_prompt
from demiflow.forge.project import initialize_project
from demiflow.forge.runs.plan import check_plan, check_plans, registered_pairs

ENTRY = 'flows/generate.py:run'
PARAMS = 'configs/generate.json'
# A platform-owned location check the static rules cannot recognize (DF-08 lists startswith("data/") as one they do):
# only resolving the plan, with the output bound to an absolute path, shows that it never holds.
GUARD = '    data.require(output_table["uri"].split("/")[0] == "data", "Answers must be written under data/")\n'


def _project(tmp_path, *, guarded, name='proj'):
    root = tmp_path / name
    initialize_project(root, name='plan-check')
    for name in ('flows', 'configs', 'data'):
        (root / name).mkdir()
    (root / 'flows' / 'generate.py').write_text(
        'from demiflow import data\n'
        'def run(*, output_table, multiplier=2):\n'
        + (GUARD if guarded else '') +
        '    rows = [{"id": i, "value": i * multiplier} for i in range(1, 5)]\n'
        '    return data.from_items(rows).write_lance(output_table["uri"], mode=output_table["mode"], return_receipt=True)\n',
        encoding='utf-8')
    (root / 'configs' / 'generate.json').write_text(
        json.dumps({'output_table': {'kind': 'output', 'uri': 'data/gen.lance'}, 'multiplier': 2}), encoding='utf-8')
    register_flow(root, ENTRY, params=PARAMS)  # the static check passes either way
    return root


def test_plan_check_reports_the_error_static_checks_cannot_see(tmp_path):
    root = _project(tmp_path, guarded=True)
    result = check_plan(root, ENTRY, PARAMS)
    assert result['status'] == 'failed'
    finding, = result['diagnostics']
    assert finding['rule'] == 'DF-08' and finding['path'] == PARAMS
    assert 'Answers must be written under data/' in finding['detail']
    reply = CliRunner().invoke(cli_main, ['forge', 'check', '--root', str(root), '--entry', ENTRY, '--params', PARAMS, '--json'])
    report = json.loads(reply.output)
    assert report['native_flow']['status'] == 'passed'
    assert report['execution_plan']['status'] == 'failed' and report['status'] == 'failed'
    assert 'Answers must be written under data/' in report['execution_plan']['diagnostics'][0]['detail']
    whole = json.loads(CliRunner().invoke(cli_main, ['forge', 'check', '--root', str(root), '--json']).output)
    assert whole['execution_plan']['covered'] == whole['execution_plan']['total'] == 1
    assert whole['status'] == 'failed'


def test_plan_check_passes_without_the_platform_owned_check(tmp_path):
    root = _project(tmp_path, guarded=False)
    assert check_plan(root, ENTRY, PARAMS) == dict(entry=ENTRY, params=PARAMS, status='passed', diagnostics=[])
    summary = check_plans(root, registered_pairs(root))
    assert summary['status'] == 'passed' and summary['covered'] == summary['total'] == 1
    report = json.loads(CliRunner().invoke(cli_main, ['forge', 'check', '--root', str(root), '--json']).output)
    assert report['status'] == 'passed' and report['execution_plan']['status'] == 'passed'
    assert not (root / 'data' / 'gen.lance').exists()  # resolving the plan writes nothing


def _reader(root):
    from demiflow import data
    for name in ('a', 'b', 'c'):
        data.from_items([{'id': 1, 'name': name}]).write_lance(str(root / 'data' / f'{name}.lance'), mode='create')
    (root / 'flows' / 'union.py').write_text(
        'from demiflow import data\n'
        'def run(*, a, b, c, output_table):\n'
        '    return data.read_lance(a["uri"], version=a["version"]).write_lance(\n'
        '        output_table["uri"], mode=output_table["mode"], return_receipt=True)\n', encoding='utf-8')
    tables = {name: {'uri': f'data/{name}.lance', 'version': 1} for name in ('a', 'b', 'c')}
    (root / 'configs' / 'union.json').write_text(
        json.dumps({**tables, 'output_table': {'kind': 'output', 'uri': 'data/union.lance'}}), encoding='utf-8')
    register_flow(root, 'flows/union.py:run', params='configs/union.json')


def test_check_describes_its_input_tables_in_one_worker(tmp_path, monkeypatch):
    from demiflow.forge import pipeline_check, platform_worker
    root = _project(tmp_path, guarded=False)
    _reader(root)
    requests = []
    original = platform_worker.capture

    def recording(argv, request, *args, **kwargs):
        requests.append(sorted(request))
        return original(argv, request, *args, **kwargs)

    monkeypatch.setattr(platform_worker, 'capture', recording)
    report = pipeline_check.check_project(root)
    assert report['status'] == 'passed', report['diagnostics']
    assert requests.count(['fixed_tables']) == 1 and ['fixed_table', 'version'] not in requests
    described = platform_worker.describe_fixed_tables([(root / 'data' / 'a.lance', 1), (root / 'data' / 'missing.lance', 1)])
    assert described[0]['metadata']['row_count'] == 1 and 'error' in described[1]


def test_plan_checks_share_project_facts_and_keep_the_pairs_order(tmp_path, monkeypatch):
    from demiflow.forge.runs import plan
    root = _project(tmp_path, guarded=False)
    _reader(root)
    calls = []
    original = plan._plan_dependencies
    monkeypatch.setattr(plan, '_plan_dependencies', lambda *args: calls.append(args) or original(*args))
    summary = check_plans(root, registered_pairs(root))
    assert summary['status'] == 'passed' and summary['covered'] == summary['total'] == 2
    assert [item['entry'] for item in summary['pairs']] == ['flows/generate.py:run', 'flows/union.py:run']
    assert len(calls) == 1


def test_workbench_preview_runs_the_same_plan_step_and_reports_the_same_error(tmp_path):
    import sys

    import pytest

    from demiflow.forge.schema import ForgeError
    from demiflow.workbench.graph.preview import preview

    root = _project(tmp_path, guarded=True)
    finding, = check_plan(root, ENTRY, PARAMS)['diagnostics']
    assert finding['status'] == 'invalid'
    with pytest.raises(ForgeError) as caught:
        preview(root, entry=ENTRY, params=PARAMS, python=sys.executable)
    assert 'Answers must be written under data/' in str(caught.value) and str(caught.value) in finding['detail']
    fixed = _project(tmp_path, guarded=False, name='fixed')
    assert check_plan(fixed, ENTRY, PARAMS)['status'] == 'passed'
    value = preview(fixed, entry=ENTRY, params=PARAMS, python=sys.executable)
    assert value['kind'] == 'write_lance' and value['basis']['params_sha256']
    assert not (fixed / 'data' / 'gen.lance').exists()


def test_declared_dependencies_need_the_project_python(tmp_path):
    root = _project(tmp_path, guarded=False)
    (root / 'pyproject.toml').write_text('[project]\nname = "plan-check"\nversion = "0.1.0"\ndependencies = ["numpy"]\n',
                                         encoding='utf-8')
    result = check_plan(root, ENTRY, PARAMS)
    assert result['status'] == 'incomplete' and '未能解析执行计划' in result['diagnostics'][0]['detail']


def test_turn_end_gate_resolves_the_plan_the_author_changed(tmp_path):
    from demiflow.forge.development import assess_turn

    root = _project(tmp_path, guarded=True)
    author = dict(provider='codex', session='s1', completed=True, acknowledged=True, cleanup='complete')
    receipt = assess_turn(root, author=author, goal='生成数据', changes=[dict(path='flows/generate.py')])
    checks = receipt['checks']
    assert checks['status'] == 'failed' and checks['execution_plan']['status'] == 'failed'
    # Hosts show the native dataflow item; the plan finding joins it with the same text.
    assert checks['native_flow']['status'] == 'failed'
    assert any('Answers must be written under data/' in d['detail'] for d in checks['native_flow']['diagnostics'])
    assert 'Answers must be written under data/' in checks['execution_plan']['diagnostics'][0]['detail']
    untouched = assess_turn(root, author=author, goal='说明', changes=[dict(path='README.md')])
    assert 'execution_plan' not in (untouched['checks'] or {})


def test_turn_end_plan_inputs_and_rework_prompt():
    assert _plan_relevant(['flows/a.py']) and _plan_relevant(['operators/ops.py']) and _plan_relevant(['configs/x.json'])
    assert _plan_relevant(['pyproject.toml']) and _plan_relevant(['workspace.json'])
    assert not _plan_relevant(['tests/test_a.py', 'README.md', 'notebooks/a.ipynb'])
    detail = '解析执行计划失败（flows/generate.py:run）：ValueError: Answers must be written under data/'
    prompt = build_rework_prompt({'native_flow': {'status': 'failed', 'diagnostics': [
        {'rule': 'DF-08', 'path': PARAMS, 'line': None, 'detail': detail}]}}, None)
    assert '原生数据流检查 · DF-08' in prompt and 'Answers must be written under data/' in prompt
