"""Dataset.map's execution and callable_scope values are checked statically, even before the callable's contract."""
import json
import re

import pytest
from click.testing import CliRunner

from demiflow.cli import main as cli_main
from demiflow.data import Dataset
from demiflow.forge.development.check import register_flow
from demiflow.forge.project import initialize_project
from demiflow.forge.schema import ForgeError

ENTRY, PARAMS = 'flows/answer.py:run', 'configs/answer.json'
# A callable class whose row parameter carries no type: the callable's contract check stops there (OP-03), and
# forge check does not report that gap, so the option values must be checked before it.
OPERATOR = ('"""Answers."""\n\n\nclass Generated:\n    """Generate an answer.\n\n    Args:\n        config: 生成设置。\n\n'
            '    Example:\n        输入: {"id": 1}\n        输出: {"id": 1, "answer": "x"}\n    """\n\n'
            '    def __init__(self, config):\n        self.config = config\n\n'
            '    def __call__(self, row):\n        return {**row, "answer": "x"}\n')


def _project(tmp_path, options):
    root = tmp_path / 'proj'
    initialize_project(root, name='map-options')
    for name in ('flows', 'configs', 'data', 'operators'):
        (root / name).mkdir()
    (root / 'operators' / 'answer.py').write_text(OPERATOR, encoding='utf-8')
    (root / 'flows' / 'answer.py').write_text(
        '"""Answer flow."""\nfrom demiflow import data\nfrom demiflow.lance import LanceWriteSpec\nfrom operators import answer\n\n\n'
        'def run(*, output_table):\n    """Answer rows."""\n'
        '    rows = data.from_items([{"id": i} for i in range(1, 5)])\n'
        f'    rows = rows.map(answer.Generated, fn_constructor_kwargs={{"config": {{}}}}, concurrency=1, {options})\n'
        '    return rows.write(LanceWriteSpec(output_table["uri"], mode=output_table["mode"]), mode=output_table["mode"]).run()\n',
        encoding='utf-8')
    (root / 'configs' / 'answer.json').write_text(json.dumps({'output_table': {'kind': 'output', 'uri': 'data/a.lance'}}))
    return root


def _check(root):
    reply = CliRunner().invoke(cli_main, ['forge', 'check', '--root', str(root), '--entry', ENTRY, '--params', PARAMS, '--json'])
    return json.loads(reply.output)


@pytest.mark.parametrize('options, rule, detail', (
    ("execution='worker'", 'FL-08', "Unsupported execution mode 'worker': execution is 'inline' (the default) or 'thread'"),
    ("execution='thread', callable_scope='workers'", 'OP-07', "Invalid callable scope 'workers': callable_scope is 'stage'"),
))
def test_invalid_values_are_reported_before_the_plan_is_resolved(tmp_path, options, rule, detail):
    root = _project(tmp_path, options)
    report = _check(root)
    finding, = report['native_flow']['diagnostics']
    assert report['status'] == report['native_flow']['status'] == 'failed'
    assert finding['rule'] == rule and finding['detail'].startswith(detail) and finding['path'] == 'flows/answer.py'
    assert 'execution_plan' not in report  # the plan check never had to find it
    with pytest.raises(ForgeError, match=re.escape(detail.split(':')[0])):
        register_flow(root, ENTRY, params=PARAMS)


def test_valid_values_pass_and_resolve(tmp_path):
    root = _project(tmp_path, "execution='thread', callable_scope='worker'")
    register_flow(root, ENTRY, params=PARAMS)
    report = _check(root)
    assert report['native_flow']['status'] == report['execution_plan']['status'] == report['status'] == 'passed'


def test_map_documents_the_two_parameters_separately():
    doc = ' '.join(Dataset.map.__doc__.split())
    assert "execution is 'inline' (the default) or 'thread', nothing else" in doc
    assert "callable_scope is 'stage' (the default) or 'worker'" in doc
    assert "With callable_scope='worker', fn must be a callable class" in doc
