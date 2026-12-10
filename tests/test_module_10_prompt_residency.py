"""Managed native Prompt keeps only the proved service across work bindings."""
from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.sealed_plans import load_execution_plan
from test_runtime_v3_managed_prompt_service import fixture
from runtime_v3_managed_http_scenarios import assert_reaped


def test_managed_prompt_keeps_actual_service_across_logical_works(tmp_path, monkeypatch, request):
    value = fixture(tmp_path / 'service', monkeypatch, request)
    config = ExecutionConfig(workers=1, partitions=3, worker_mode='process', memory_bytes=1024**3)
    # Three logical works require a 13 MiB proven control/reply floor.
    # Fund it inside the same 1 GiB run; never widen a live reservation.
    limits = dict(memory_bytes=config.memory_bytes, max_row_bytes=65536,
        max_control_bytes=16 * 1024**2, max_scratch_bytes=16 * 1024**3)
    with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
        result = data.range(12).map_prompt('enrich', config=value['pack'], inputs={'payload': 'id'},
            output='answer', service=value['service'], concurrency=1, max_requests=12,
            options={'trust_env': False, 'timeout_s': 5, 'max_response_bytes': 65536,
                'max_request_bytes': 65536, 'max_event_bytes': 65536}).materialize()
        assert sorted(result.take_all(max_rows=12, max_bytes=65536), key=lambda r: r['id']) == [
            {'id': i, 'answer': 'ok'} for i in range(12)]
        sealed = load_execution_plan(run.directory, 'action-1')
        prompt = next(node for node in sealed['graph'].nodes if node.kernel.kind == 'prompt')
        assert prompt.kernel.configuration['execution_contract']['instance_scope'] == 'instance'
        stage = next(s for s in sealed['physical'].stages if prompt.occurrence_id in s.occurrences)
        assert len(stage.partitions) == 3 and stage.replica_max == 1
    assert_reaped(value, starts=1, requests=12)
