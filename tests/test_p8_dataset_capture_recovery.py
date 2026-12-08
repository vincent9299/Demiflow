"""Current-program resumes, early cross-version rejection, and published-data cold reads."""
from collections import Counter
import json
import os
import subprocess
import sys
from types import SimpleNamespace

import pytest

from runtime_v3_history_scenarios import _extract_original
from test_training_cold_v3_history import DRIVER, REPO


PUBLISHED = "59f3b5027ff8b386040ca55525ce2cae8b0fc41b"
BUSINESS = """from demiflow.data.dataset import Dataset
from pathlib import Path
import os

from test_execution_recovery_entrypoints import FormalSink


def effect(name):
    with Path(os.environ['P8_TEST_EFFECTS']).open('a') as stream:
        print(name, file=stream)


class ObservedSink(FormalSink):
    def on_write_start(self, schema=None):
        effect('start')

    def on_write_failed(self, error):
        effect('failed')

    def on_write_complete(self, result):
        effect('complete')

    def prepare(self, blocks, context):
        effect('prepare')
        return super().prepare(blocks, context)

    def commit(self, prepared, context):
        effect('commit')
        return super().commit(prepared, context)


class CountingMap:
    def __init__(self, owner):
        self.owner = owner
        self.count = 0

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, state):
        self.count = state['count']

    def __call__(self, row):
        assert callable(self.owner.join if isinstance(self.owner, type) else self.owner)
        self.count += 1
        effect('row')
        return row
"""


@pytest.fixture(scope='module')
def published(tmp_path_factory):
    checkout, _ = _extract_original(tmp_path_factory.mktemp('p8-dataset-capture'), PUBLISHED)
    # The old writer must import its actual original sink fixture, not today's
    # fixture whose imports correctly name today's module owners.
    fixtures = checkout / 'tests'
    fixtures.mkdir()
    for name in ('test_execution_recovery_entrypoints.py', '_native_receipt_fixtures.py'):
        (fixtures / name).write_bytes(subprocess.check_output(
            ['git', 'show', PUBLISHED + ':tests/' + name], cwd=REPO))
    return checkout


def _invoke(checkout, root, script, args=(), log=None):
    return subprocess.run(
        [sys.executable, '-B', '-c', script, *args], cwd=root,
        env=dict(os.environ, PYTHONPATH=os.pathsep.join(map(str, (checkout, checkout/'tests', REPO/'tests', root))),
                 P8_TEST_EFFECTS=str(log or root/'effects'), DEMIFLOW_RESOURCE_ROOT=str(root/'resources'),
                 DEMIFLOW_RESOURCE_HOME=str(root/'home')),
        text=True, capture_output=True, timeout=180,
    )


@pytest.mark.parametrize('writer_version', ['published', 'current'])
@pytest.mark.parametrize(('capture', 'operation', 'rejection'), [
    ('Dataset', 'resume', None),
    ('Dataset.join', 'resume', None),
    ('Dataset.checkpoint', 'resume', None),
    ('Dataset.join', 'reject-at-seal', 'test rejection inside sealed program verification'),
], ids=['captured-class', 'captured-public-method', 'unchanged-rejection', 'seal-validation'])
def test_cut_and_sink_effects(published, tmp_path, capture, operation, rejection, writer_version):
    (tmp_path / 'historical_business.py').write_text(
        BUSINESS + f'\ndef observed():\n    return CountingMap({capture})\n'
    )

    def invoke(checkout, step):
        log = tmp_path / (step + '.effects')
        run = _invoke(checkout, tmp_path, DRIVER,
                      [str(checkout), str(tmp_path), 'nonfinal', step, 'capture'], log)
        return run, Counter(log.read_text().splitlines() if log.exists() else ())

    interrupted, before = invoke(published if writer_version == 'published' else REPO, 'generate')
    assert interrupted.returncode == 75, interrupted.stderr
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    directory = tmp_path / 'run'
    stopped = json.loads((tmp_path / 'interruption.json').read_text())
    journal = _ReadonlyJournal(directory)
    fact = next(f for f in journal.execution_commits(stopped['action'])
                if f['commit_id'] == stopped['commit'])
    bounds = load_sealed_plan(directory, stopped['action'], version='v3')['physical'].bounds
    cut = StateArtifacts(SimpleNamespace(directory=directory,
        limits={'max_state_bytes': bounds.max_state_bytes})).read(fact['prepared']['state']['dataflow-cut-v3'])
    cursors = [c for contribution in cut['contributions'] for c in contribution['sources']]
    cursor, = cursors
    committed = cursor['offset']['next']
    assert not cut['cut']['final'] and 0 < committed < 48
    # Workers can run ahead of the committed cut before the driver is killed.
    # Only checkpointed calls are protected from replay; the durable sink must
    # still publish every input exactly once.
    assert before['start'] == 1 and committed <= before['row'] <= 48
    resumed, after = invoke(REPO, operation)
    if writer_version == 'published':
        # A moved SDK identity is intentionally not remapped. The rejection
        # must happen before starting the sink or calling business code.
        assert resumed.returncode != 0, resumed.stdout
        assert ('Action semantic/source identity differs on resume' in resumed.stderr
                or 'Program payload failed to load' in resumed.stderr
                or rejection and rejection in resumed.stderr), resumed.stderr
        assert not after
    elif rejection:
        assert resumed.returncode != 0 and rejection in resumed.stderr, resumed.stderr
        assert not after
    else:
        assert resumed.returncode == 0, resumed.stderr
        assert committed + after['row'] == 48
        assert after == {'row': after['row'], 'start': 1, 'prepare': 1, 'commit': 1, 'complete': 1}
        from _native_receipt_fixtures import committed_rows
        final = journal.execution_commits(stopped['action'])[-1]
        assert final['receipts']['write_datasink']['data']['native_receipt']['data']['written_rows'] == 48
        assert committed_rows(SimpleNamespace(directory=directory), stopped['action'], final,
                              sink_id='write_datasink') == [{'id': n} for n in range(48)]


def test_whole_class_capture_published_results_still_readable(published, tmp_path):
    (tmp_path / 'historical_business.py').write_text(BUSINESS)
    write = """from historical_business import CountingMap, Dataset
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
with RunContext.start('run', limits={'checkpoint_rows': 8, 'checkpoint_interval_ms': 60000}):
    data.range(48).map(CountingMap(Dataset)).materialize()
"""
    read = """import json
from pathlib import Path
from types import SimpleNamespace
import demiflow
if (Path(demiflow.__file__).parent / 'execution/journal/run_reader.py').is_file():
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
else:
    from demiflow.execution.run_reader import _ReadonlyJournal
from _native_receipt_fixtures import committed_rows
root = Path('run').resolve()
facts = _ReadonlyJournal(root).execution_commits('action-1')
rows = committed_rows(SimpleNamespace(directory=root), 'action-1', facts[-1])
assert rows == [{'id': n} for n in range(48)]
print(json.dumps([rows, [fact['receipts'] for fact in facts]], sort_keys=True))
"""
    writer = _invoke(published, tmp_path, write)
    assert writer.returncode == 0, writer.stderr
    before = _invoke(published, tmp_path, read)
    after = _invoke(REPO, tmp_path, read)
    assert before.returncode == 0, before.stderr
    assert after.returncode == 0, after.stderr
    assert after.stdout == before.stdout
