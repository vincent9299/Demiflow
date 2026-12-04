"""A historical stage selector cannot bypass the original sealed carriers."""
import importlib.util
import json

import pytest

from _native_execution_fixtures import native_context
from test_forge_native_values import catalog, fixture
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.journal.dataflow_stage_facts import stage_binding
from demiflow.execution.journal.run_reader import _ReadonlyJournal
from demiflow.execution.storage.reading import read_plan_artifact


def test_actual_checked_bridge_requires_its_original_physical_carrier(tmp_path, catalog):
    path, report, arguments = fixture(tmp_path, catalog, body=
        '    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    assert report['status'] == 'checked', report['diagnostics']
    spec = importlib.util.spec_from_file_location('flows.values', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    checked = native_context(module.run, arguments, report=report, source_root=tmp_path,
                             report_digest=report['digest'])
    with RunContext.start(tmp_path / 'run') as run, local_execution(workers=3), checked.bind_context():
        module.run(**arguments)
        ref = run.journal.source_binding('action-1-identity-bridge')
        bridge = read_plan_artifact(run.directory, ref, max_bytes=1024**2)
        node = bridge['entries'][0]['occurrence_id']
        reader = _ReadonlyJournal(run.directory)
        before = run.journal.path.read_bytes()
        seal, binding = stage_binding(reader, run.directory, 'action-1', node, report['digest'])
        assert binding == bridge['entries'][0]
        assert run.journal.path.read_bytes() == before
        with run.journal.execution_guard(run.fence) as db:
            original, = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                                  ('action-1-dataflow-sealed',)).fetchone()
            invalid = json.loads(original)
            invalid['physical_ref'].update(key='f' * 64, digest='f' * 64)
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',
                       (json.dumps(invalid), 'action-1-dataflow-sealed'))
        try:
            # The bridge still has exactly the original report identities.
            # Its selected physical history has now lost its authenticated body.
            with pytest.raises(DataflowError) as failed:
                stage_binding(reader, run.directory, 'action-1', node, report['digest'])
            assert failed.value.code in ('UNKNOWN_EFFECT', 'CORRUPT_ARTIFACT')
        finally:
            with run.journal.execution_guard(run.fence) as db:
                db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',
                           (original, 'action-1-dataflow-sealed'))
