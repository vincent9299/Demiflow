"""Original public scalar-model map, real manifest binding, tail and repeated action."""
from dataclasses import replace

from demiflow import data
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.pipeline.training_deployment import TrainingDeployment
from test_training_dataset_action import recipe
from test_training_domain import Provider, setup_request


def test_public_selected_model_cache_through_original_worker(tmp_path, monkeypatch):
    import lance
    import pyarrow as pa
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'resources'))
    source = tmp_path / 'training.lance'
    lance.write_dataset(pa.table({'x': [0, 1, 2]}), str(source))
    _, binding = setup_request(tmp_path)
    provider = Provider()
    deployment = TrainingDeployment('project', binding, provider)
    declared = recipe()
    declared = replace(declared, predictor=replace(declared.predictor,
        output_cardinality='one_to_one', batch_size=3))
    with RunContext.start(tmp_path / 'run', training=deployment,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        model = data.read_lance(str(source), version=1).fit(recipe=declared).select(steps=[1])
        predictions = data.from_items([{'x': i} for i in range(4)]).map(model,
            cache={'cache_dir': str(tmp_path / 'cache'), 'version': 'v1'})
        expected = [{'x': i, 'step': 1} for i in range(4)]
        assert predictions.take_all(max_rows=8, max_bytes=65536) == expected
        assert predictions.take_all(max_rows=8, max_bytes=65536) == expected
    assert len(provider.sends) == 1
