"""Managed execution depends on its original seal, not optional reports."""

import json

import lance
import pytest

from demiflow.forge.runs import manager as runs
from demiflow.forge.schema import ForgeError
from test_forge_runs import base, root, prepared, execute, wait
from test_forge_resume import stopped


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
