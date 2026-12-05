"""The real ordinary engine never loads optional execution carriers."""
import os
from pathlib import Path
import subprocess
import sys


def test_native_execution_ignores_ray_namespace_and_never_imports_ray_or_datafusion(tmp_path):
    (tmp_path / 'ray').mkdir()  # Ray log directories are not an installed carrier.
    root = Path(__file__).resolve().parents[1]
    code = '''
import importlib.abc
import sys
class NoOptionalCarrier(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'ray', 'datafusion', 'PIL', 'httpx', 'requests'}:
            raise AssertionError('Ordinary execution touched optional carrier: ' + fullname)
sys.meta_path.insert(0, NoOptionalCarrier())
from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.hosts import endpoints, configuration
with RunContext.start('ordinary-run', execution=ExecutionConfig(workers=1, worker_mode='thread')):
    assert data.range(3).select_columns(['id']).take_all(max_rows=3, max_bytes=16 * 1024**2) == [{'id': 0}, {'id': 1}, {'id': 2}]
    rows = data.from_items([{'id': 1}, {'id': 2}]).map(lambda row: {'id': row['id'] + 1}).take_all(max_rows=4, max_bytes=65536)
assert sorted(row['id'] for row in rows) == [2, 3]
assert not any(n.split('.')[0] in {'ray', 'datafusion', 'PIL', 'httpx', 'requests'} for n in sys.modules)
assert 'demiflow.execution.hosts.ray_endpoints' not in sys.modules
'''
    env = {**os.environ, 'PYTHONPATH': os.pathsep.join((str(root), str(tmp_path))),
           'OPENBLAS_NUM_THREADS': '1', 'DEMIFLOW_FORGE_DOMAIN': str(tmp_path / 'domain')}
    result = subprocess.run([sys.executable, '-B', '-c', code], cwd=tmp_path,
                            env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
