"""notebooks/ and data_tools/ belong to the Workbench data page (owner decision, 2026-11-29).

Forge exempts both directories from the project layout but never depends on them: Flow and operator code may
not import their code, static wiring may not read their files, the layout tool leaves their contents alone and
the development loop does not observe them.
"""
import pytest

from demiflow.forge.development.loop import root_entry_names
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.pipeline_check import check_project, quick_check_file
from demiflow.forge.project import ASSET_DIRS
from demiflow.forge.project_workspace import run_project_layout
from demiflow.forge.schema import ForgeError
from test_forge_project_hygiene import _make_clean_project

RULE_TEXT = 'Flow 与算子代码不得引用 notebooks/、data_tools/ 中的代码'


def _asset_findings(report):
    return {d['path']: d for d in report['diagnostics']
            if d['rule'] == 'DF-02' and (RULE_TEXT in d['detail'] or d['path'] in ASSET_DIRS)}


def test_both_data_page_directories_are_exempt_from_the_layout_check(tmp_path):
    root = _make_clean_project(tmp_path / 'proj')
    (root / 'data_tools').mkdir()
    (root / 'data_tools' / 'review.py').write_text(
        'from operators import ops\n__demiflow_data_tools__ = ["review"]\ndef review():\n    return ops\n')
    (root / 'notebooks' / 'helper.py').write_text('import data_tools.review\n')
    report = check_project(root)
    assert report['status'] == 'passed', report['diagnostics']
    assert not _asset_findings(report)


@pytest.mark.parametrize('module', ['operators/uses_assets.py', 'flows/uses_assets.py'])
@pytest.mark.parametrize('statement', [
    'import {d}.helper\n',
    'from {d}.helper import value\n',
    'from {d} import helper\n',
    'from {pkg}.{d}.helper import value\n',
    'from {pkg} import {d}\n',
    'from ..{d}.helper import value\n',
    'from .. import {d}\n',
    'import importlib\nhelper = importlib.import_module("{d}.helper")\n',
    'helper = __import__("{pkg}.{d}.helper")\n',
])
@pytest.mark.parametrize('directory', ASSET_DIRS)
def test_flow_and_operator_code_cannot_import_data_page_code(tmp_path, directory, statement, module):
    root = _make_clean_project(tmp_path / 'proj')
    (root / directory).mkdir(exist_ok=True)
    (root / directory / 'helper.py').write_text('value = 1\n')
    (root / module).write_text(statement.format(d=directory, pkg=root.name) + 'VALUE = 1\n')
    quick = [d for d in quick_check_file(root, module) if RULE_TEXT in d['detail']]
    assert [(d['rule'], d['path']) for d in quick] == [('DF-02', module)]
    finding = _asset_findings(check_project(root)).get(module)
    assert finding is not None and finding['line'] >= 1


def test_tests_data_tools_and_unrelated_packages_are_not_pipeline_dependencies(tmp_path):
    root = _make_clean_project(tmp_path / 'proj')
    (root / 'data_tools').mkdir()
    (root / 'data_tools' / 'helper.py').write_text('from operators import ops\nvalue = ops\n')
    (root / 'tests').mkdir(exist_ok=True)
    (root / 'tests' / 'test_helper.py').write_text('from data_tools import helper\n')
    (root / 'operators' / 'third_party.py').write_text(
        'try:\n    from vendorlib.data_tools import convert\nexcept ImportError:\n    convert = None\n')
    for rel in ('tests/test_helper.py', 'data_tools/helper.py', 'operators/third_party.py'):
        assert not [d for d in quick_check_file(root, rel) if RULE_TEXT in d['detail']], rel
    assert not _asset_findings(check_project(root))


def test_layout_tool_treats_data_tools_like_notebooks(tmp_path):
    root = _make_clean_project(tmp_path / 'proj')
    run_project_layout(root, {'action': 'ensure_dirs', 'dirs': ['data_tools']})
    assert (root / 'data_tools').is_dir()
    (root / 'scratch.py').write_text('value = 1\n')
    run_project_layout(root, {'action': 'move_path', 'src': 'scratch.py', 'dst': 'data_tools/scratch.py'})
    assert (root / 'data_tools' / 'scratch.py').read_text() == 'value = 1\n'
    with pytest.raises(ForgeError, match='Files already inside data_tools/ cannot be moved out'):
        run_project_layout(root, {'action': 'move_path', 'src': 'data_tools/scratch.py', 'dst': 'operators/scratch.py'})
    for path in ('data_tools/scratch.py', 'data_tools'):
        with pytest.raises(ForgeError, match='Protected project directory cannot be modified'):
            run_project_layout(root, {'action': 'remove_path', 'paths': [path]})
    assert (root / 'data_tools' / 'scratch.py').is_file()


def test_static_wiring_and_the_development_loop_leave_data_page_directories_alone(tmp_path):
    assert set(ASSET_DIRS) <= FlowChecker._STATIC_PROTECTED_ROOTS
    root = _make_clean_project(tmp_path / 'proj')
    (root / 'data_tools').mkdir()
    names = root_entry_names(root)
    assert not set(ASSET_DIRS) & names and {'flows', 'operators'} <= names
