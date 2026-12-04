"""DataFusion is an optional Workbench SQL dependency, outside core execution.

The retired engine SQL session's tests remain in Git history. Actual SQL,
mutation rejection and child resource guards live in test_workbench_data_catalog;
native Dataset relations run in test_native_without_optional_carriers.
"""
import ast
import importlib.util
from pathlib import Path

import pytest


@pytest.mark.parametrize('name', ['datafusion', 'datafusion_worker'])
def test_retired_engine_sql_modules_cannot_be_selected(name):
    assert importlib.util.find_spec('demiflow.execution.hosts.' + name) is None


def test_datafusion_imports_belong_only_to_the_optional_workbench_sql_owner():
    package = Path(__file__).resolve().parents[1] / 'demiflow'
    observed = set()
    for path in package.rglob('*.py'):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or '']
            else:
                continue
            if any(name == 'datafusion' or name.startswith('datafusion.') for name in names):
                observed.add(path.relative_to(package).as_posix())
    assert observed == {'workbench/analysis/query.py'}


def test_base_install_does_not_require_ray_or_datafusion():
    try:
        import tomllib
    except ImportError:
        import tomli as tomllib
    from packaging.requirements import Requirement
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / 'pyproject.toml').read_text())['project']
    assert not {'ray', 'datafusion'} & {Requirement(value).name for value in project['dependencies']}
    extras = project['optional-dependencies']
    assert {Requirement(value).name for value in extras['ray']} == {'ray'}
    assert {Requirement(value).name for value in extras['workbench-sql']} == {'datafusion'}
