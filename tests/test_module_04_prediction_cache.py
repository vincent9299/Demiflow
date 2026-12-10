"""The original model value edge and class program survive cache lowering."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import validate_run_plan
from test_module_04_training_bindings import rows
from test_training_dataflow_plan import Predictor, capture, recipe


def allowed(batch):
    return True


def test_cached_scalar_model_keeps_fixed_batch_class_program_and_manifest(tmp_path):
    dataset = rows()
    original = recipe()
    declared = replace(original, predictor=replace(original.predictor,
        output_cardinality='one_to_one', batch_size=3))
    model = dataset.fit(recipe=declared).select(steps=[2])
    output = dataset.map(model, cache={'cache_dir': str(tmp_path / 'cache'), 'version': 'v1', 'when': allowed})
    validate_run_plan(output._plan, source=output._source)
    compiled = capture(output)
    node, = (node for node in compiled.graph.nodes if 'predict_step' in node.kernel.configuration)
    config = node.kernel.configuration
    assert config['batch_size'] == 3 and config['batch_semantics'] == 'batch_dependent'
    contract = config['execution_contract']
    assert node.kernel.state == 'adapter'
    assert contract['lifecycle']['resolution'] == 'static'
    assert contract['lifecycle']['hooks'] == {
        'start': False, 'astart': True, 'astop': True, 'close': False, 'aclose': True}
    assert contract['output_cardinality'] == 'one' and contract['batch_membership'] == 'fixed'
    assert not contract['row_local'] and contract['replay_equivalence'] == 'unproven'
    cache = config['prediction_cache']
    assert cache['schema'] == 'demiflow.fixed_batch_raw_cache.v1'
    assert cache['options']['version'] == 'v1' and tuple(cache['predicates']) == ('when',)
    assert 'when' not in cache['options']
    declaration, = (d for d in compiled.declarations if d.occurrence_id == node.occurrence_id)
    assert declaration.callable_spec.target is Predictor and declaration.callable_spec.is_class
    assert declaration.callable_spec.call_kwargs  # Owner-bound callback is in the original program.
    edge, = (e for e in compiled.graph.value_edges if e.consumer == node.occurrence_id)
    assert edge.kind == 'model_manifest' and edge.step == 2
    assert edge.producer == compiled.graph.jobs[0].occurrence_id


def test_passive_cache_cannot_promote_unknown_predictor_cardinality(tmp_path):
    from demiflow.data.dataset import Dataset
    from demiflow.data.plan import LogicalPlan
    dataset = rows()
    output = dataset.map_batches(dataset.fit(recipe=recipe()).select(steps=[2]))
    operation = replace(output._plan.operations[-1], cache={'cache_dir': str(tmp_path), 'version': 'v1'})
    changed = Dataset(output._source, LogicalPlan((operation,)), output._executor)
    with pytest.raises(DataflowError, match='one-to-one'):
        capture(changed)
