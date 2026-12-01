"""Evidence rules, not claims that the corresponding business scenarios passed."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from types import SimpleNamespace

import pytest
import runtime_v3_support as support
from runtime_v3_api_catalog import api_symbols


@pytest.mark.parametrize('scenario,module', [
    ('two_hosts', 'runtime_v3_two_hosts_scenarios'),
    ('all_regressions', 'runtime_v3_regression_scenarios'),
    ('fairness_deadlock', 'runtime_v3_resource_scenarios'),
    ('memory_peak', 'runtime_v3_resource_scenarios'),
    ('operator_full_business', 'runtime_v3_operator_business_scenarios'),
    ('history_identity', 'runtime_v3_product_scenarios'),
    ('workbench_real_plan', 'runtime_v3_product_scenarios'),
    ('product_regression', 'runtime_v3_product_scenarios'),
    ('multiworker_barrier', 'runtime_v3_residency_scenarios'),
    ('route_recovery', 'runtime_v3_residency_scenarios'),
    ('actor_state_lifecycle', 'runtime_v3_residency_scenarios'),
    ('driver_restart', 'runtime_v3_recovery_scenarios'),
    ('disk_gc', 'runtime_v3_gc_scenarios'),
    ('artifact_security', 'runtime_v3_artifact_security_scenarios'),
    ('cpu_gpu_isolation', 'runtime_v3_gpu_scenarios'),
    ('node_loss', 'runtime_v3_node_loss_scenarios'),
])
def test_implemented_gate_cannot_replace_missing_native_evidence_with_success(monkeypatch, scenario, module):
    import importlib
    error = support.NotRunError(scenario, {'missing': 'native evidence unavailable'})
    def missing(*args, **kwargs):
        raise error
    monkeypatch.setattr(importlib.import_module(module), scenario, missing)
    with pytest.raises(support.NotRunError) as observed:
        support._SCENARIO_FUNCS[scenario](SimpleNamespace(), None)
    assert observed.value is error


def test_performance_requires_an_actual_complete_report(monkeypatch):
    monkeypatch.delenv('DEMIFLOW_PERFORMANCE_REPORT', raising=False)
    with pytest.raises(support.NotRunError) as observed:
        support._s_performance(SimpleNamespace(), None)
    assert observed.value.missing['missing'] == 'fixed candidate nine-class comparative report'


def _api_report():
    apis={symbol:{'status':'tested'} for symbol in sorted(api_symbols())}
    return {'api_count':len(apis),'api':apis,'tested':dict(apis),'executed':list(apis),
            'failed':{},'not_run':{},'complete':True,'cases':[{'status':'passed'}]}


@pytest.mark.parametrize('defect',['failure','missing_execution','missing_test','missing_behavior','wrong_symbol'])
@pytest.mark.parametrize('provider', ['local', 'ray_core'])
def test_api_matrix_guard_rejects_claimed_success_without_complete_actual_evidence(monkeypatch,defect,provider):
    import runtime_v3_api_scenarios
    import runtime_v3_ray_matrix_process
    report=_api_report()
    symbol = next(iter(report['api']))
    if defect=='failure':report['failed']={symbol:{'failed':['real-positive']}}
    elif defect=='missing_execution':report['executed'].pop()
    elif defect=='missing_test':report['tested'].pop(symbol)
    elif defect=='wrong_symbol':
        report['api']['unreviewed.extra'] = report['api'].pop(symbol)
    else:report['cases']=[]
    monkeypatch.setattr(runtime_v3_api_scenarios,'api_matrix',lambda fx,fault:report)
    monkeypatch.setattr(runtime_v3_ray_matrix_process,'run_ray_api_matrix',lambda fx,fault:report)
    saved=[]
    fixture=SimpleNamespace(provider=provider,_save_evidence=lambda name,evidence:saved.append(name))
    with pytest.raises(AssertionError):support._s_api_matrix(fixture,None)
    # A failing matrix exports its case details before the assertion propagates.
    assert saved==(['api_matrix'] if defect=='failure' else [])


@pytest.mark.parametrize('provider', ['local', 'ray_core'])
def test_api_matrix_guard_preserves_explicit_unverified_entries(monkeypatch,provider):
    import runtime_v3_api_scenarios
    import runtime_v3_ray_matrix_process
    report=_api_report();report['not_run']={next(iter(report['api'])):{'not_run':['external source unavailable']}}
    report['complete']=False;recorded=[]
    monkeypatch.setattr(runtime_v3_api_scenarios,'api_matrix',lambda fx,fault:report)
    monkeypatch.setattr(runtime_v3_ray_matrix_process,'run_ray_api_matrix',lambda fx,fault:report)
    fixture=SimpleNamespace(provider=provider,_record_not_run=lambda name,detail:recorded.append((name,detail)))
    with pytest.raises(support.NotRunError):support._s_api_matrix(fixture,None)
    assert recorded[0][0]=='api_matrix'
    assert recorded[0][1]['unverified_api']==report['not_run']


def test_stream_facade_alias_is_observed_even_when_imported_before_recorder(tmp_path):
    from demiflow import data
    from demiflow.execution.action_driver import stream as dataflow_stream
    from demiflow.execution.pipeline.run_context import RunContext
    for attempt in range(2):
        with RunContext.start(tmp_path/str(attempt)),_local_execution():
            with support._ExecuteActionRecorder() as recorder:
                data.from_items([{'i':attempt}]).map_batches(lambda rows:rows,batch_size=1, batch_format='rows').run()
            assert len(recorder.calls)==1
            assert recorder.calls[0]['terminal_kind']=='run'


def test_all_regressions_requires_reviewed_candidate_plan(monkeypatch):
    monkeypatch.delenv('DEMIFLOW_REGRESSION_EXECUTION_PLAN', raising=False)
    recorded=[]
    fixture=SimpleNamespace(_record_not_run=lambda name,detail:recorded.append((name,detail)))
    with pytest.raises(support.NotRunError):
        support._s_all_regressions(fixture,None)
    assert recorded[0][0]=='all_regressions'
    assert 'exact regression execution plan' in recorded[0][1]['missing_semantic_harness']
