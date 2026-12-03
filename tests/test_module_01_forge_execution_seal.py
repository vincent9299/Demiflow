"""Managed execution depends on its original seal, not optional reports."""

import json
from pathlib import Path

import lance
import pytest

from demiflow.forge.runs import manager as runs
from demiflow.forge.schema import ForgeError
from test_forge_runs import base, root, prepared, execute, wait
from test_forge_resume import stopped
from test_managed_sequence_permissions import catalog, inspect_flow


@pytest.mark.parametrize('inherit_authority', [True, False])
def test_inspection_child_inherits_only_the_original_authorized_allocation(tmp_path, inherit_authority):
    import sys
    import time
    from demiflow.resources.process_unit import ManagedProcessUnit
    from test_module_08_host_resources import _envelope

    unit = ManagedProcessUnit(tmp_path / 'units')
    grant = _envelope(tmp_path)
    result = tmp_path / 'result.json'
    child = '''import json,os,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from demiflow.resources.capacity import inherited_envelope,ENVELOPE_ENV
from demiflow.resources.process_observation import held_unit,UNIT_ENV
fds=held_unit()
grant=inherited_envelope()
Path(sys.argv[2]).write_text(json.dumps(dict(grant=None if grant is None else dict(grant),
    envelope=os.environ.get(ENVELOPE_ENV),unit=os.environ.get(UNIT_ENV),
    preparation=os.environ.get('DEMIFLOW_FORGE_PREPARATION_FD'),
    identity=None if not fds else dict(device=os.fstat(fds[0]).st_dev,inode=os.fstat(fds[0]).st_ino))))
'''
    parent = '''import os,subprocess,sys
sys.path.insert(0,sys.argv[1])
from demiflow.forge.platform_worker import inspection_environment
read_fd,write_fd=os.pipe()
try:
    env,fds=inspection_environment((read_fd,),inherit_authority=sys.argv[4]=='True')
    subprocess.run([sys.executable,'-B','-c',sys.argv[3],*sys.argv[1:3]],
        env=env,pass_fds=fds,check=True,timeout=10)
finally:
    os.close(read_fd);os.close(write_fd)
'''
    spawned = unit.spawn('scope', 'allocation', '0' * 64,
        [sys.executable, '-B', '-c', parent, str(Path(__file__).resolve().parents[1]),
         str(result), child, str(inherit_authority)], envelope=grant,
        deadline=time.monotonic() + 5, log_path=tmp_path / 'process.log')
    process = spawned['process']
    assert process.wait(timeout=15) == 0, (tmp_path / 'process.log').read_text()
    observed = json.loads(result.read_text())
    if inherit_authority:
        assert observed['grant'] == grant
        assert observed['envelope'] == str(unit.directory('scope', 'allocation') / 'envelope.json')
        assert observed['identity'] == spawned['identity']['unit']
        assert observed['unit'] is not None and observed['preparation'] is not None
    else:
        assert all(value is None for value in observed.values())
    assert unit.inspect('scope', 'allocation', process=process)['phase'] == 'TERMINATED'


@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_receipt_selection_uses_the_original_target_scope(tmp_path, catalog, scope):
    report = inspect_flow(tmp_path, catalog,
        "    result = data.range(2).write(LanceWriteSpec(target, mode='create', "
        "commit_scope=" + repr(scope) + "), mode='create').run()\n"
        "    return next(iter(result.write_receipts.values()))\n")
    if scope == 'whole':
        assert report['status'] == 'checked', report['diagnostics']
        write, = (node for node in report['nodes'] if node['kind'] == 'write')
        assert 'commit_scope' not in write['normalized_parameters']
        assert write['normalized_parameters']['target']['value']['commit_scope'] == scope
    else:
        assert report['status'] != 'checked'
        assert any('one original whole WriteOp' in row['detail'] for row in report['diagnostics'])
    assert not (tmp_path / 'output.lance').exists()


@pytest.mark.parametrize('report_state', ['missing', 'corrupt'])
def test_execute_and_resume_use_original_facts_without_inspection(root, report_state):
    original = prepared(root)
    target = runs.directory(root, original['run_id'])
    facts = runs._execution_facts(target, runs._load(root, original['run_id'])[1]['manifest'])
    assert not {'nodes', 'operators', 'diagnostics', 'coverage', 'pipeline_detail'} & facts.keys()
    report = target / 'inspection.json'
    if report_state == 'missing':
        report.unlink()
    else:
        report.write_text('{broken')
    first = execute(root, original)
    assert first['status'] == 'succeeded', (first, runs.logs(root, original['run_id']))
    stopped(root, original['run_id'])
    output = first['outputs'][0]
    version = lance.dataset(output['uri']).version
    control = runs.journal(root, original['run_id'])
    control.transition({'succeeded'}, 'interrupted', execution_stopped=True, cleanup='complete')
    resumed = runs.resume(root, original['run_id'], expected=original['digest'], expected_attempt=1)
    assert resumed['attempt'] == 2
    completed = wait(root, original['run_id'])
    assert completed['status'] == 'succeeded', (completed, runs.logs(root, original['run_id']))
    stopped(root, original['run_id'])
    assert lance.dataset(output['uri']).version == version
    assert report.exists() is (report_state == 'corrupt')


def test_required_seal_corruption_is_not_replaced_by_an_intact_report(root):
    original = prepared(root)
    target, value = runs._load(root, original['run_id'])
    seal = target / 'execution-seal.json'
    facts = json.loads(seal.read_text())
    facts['binding']['sources'] = {}
    seal.write_text(json.dumps(facts))
    with pytest.raises(ForgeError, match='execution seal'):
        runs.verify_seal(target, value['manifest'], environment=False)
    assert runs.show(root, original['run_id'])['status'] == 'prepared'


def test_attached_native_limits_inherit_only_the_exact_sealed_host_slice(root):
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.forge.pipeline_policy import native_limits

    original = prepared(root)
    journal = runs.journal(root, original['run_id'])
    admitted = original['limits']
    native = native_limits(admitted)
    inherited = RunContext.attach(journal, limits=admitted,
                                  execution=ExecutionConfig(native_resources=native))
    assert inherited.native_resources_inherited is True
    with pytest.raises(AttributeError):
        inherited.native_resources_inherited = False
    tightened = RunContext.attach(journal, limits=admitted,
        execution=ExecutionConfig(native_resources={**native, 'batch_rows': 1}))
    assert tightened.native_resources_inherited is False
    changed_ceiling = RunContext.attach(journal, limits={**admitted, 'max_requests': 1},
                                       execution=ExecutionConfig(native_resources=native))
    assert changed_ceiling.native_resources_inherited is False
    ordinary = RunContext.start(root / 'ordinary', limits=admitted,
                                execution=ExecutionConfig(native_resources=native))
    assert ordinary.native_resources_inherited is False
