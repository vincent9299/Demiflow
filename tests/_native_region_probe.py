"""Test-only observation of actual completed relational algorithms."""
import os


def install():
    path = os.environ.get('DEMIFLOW_TEST_REGION_EVENTS')
    if path is None:
        return
    from demiflow.execution.kernels.relational_region import RelationalRegionRuntime
    from _worker_event_fixtures import emit
    original = RelationalRegionRuntime.records
    if getattr(original, '_test_region_probe', False):
        return
    def observed(runtime):
        yield from original(runtime)
        assignment, work = runtime.services.assignment, runtime.services.work
        assert work is not None
        emit(path, 'region_complete', run_id=assignment.run_id, action_id=assignment.action_id,
             plan_id=assignment.plan_id, stage_id=runtime.plan.region_id,
             work_id=work.work_id, counters=dict(runtime.counters))
    observed._test_region_probe = True
    RelationalRegionRuntime.records = observed
