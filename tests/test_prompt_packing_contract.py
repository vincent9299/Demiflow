import copy
from pathlib import Path

import pytest
import yaml

from demiflow import data
from demiflow.data.runtime_contract import RuntimeContractError
from demiflow.execution.pipeline.managed_native import NativeExecution, capture_managed_pipeline
from demiflow.execution.journal.dataflow_history import native_submission_view
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.forge.pipeline_policy import DEFAULT_LIMITS
from demiflow.operator_llm.packing import PackPromptInputs
from demiflow.operator_llm.parser import parse_prompt_pack
from test_operator_foundation_models import load
from test_prompt_systemone_questions import DEFINITION


def definition():
    value = copy.deepcopy(DEFINITION)
    model = value['prompts']['match']['model']
    model.pop('base_url_env')
    model['base_url'] = 'http://127.0.0.1:1/v1'
    return yaml.safe_dump(value)


def arguments(**changes):
    return {**dict(prompt='match', config='flows/prompt.yaml', inputs={'candidates': 'items', 'image': 'picture'},
        item_argument='candidates', output='ranges', max_items=2, max_input_items=10000,
        max_input_chars=1000, max_request_bytes=65536, max_expansion_bytes=131072,
        max_measure_bytes=16 * 1024**2, concurrency=1, queue_depth=1, label='pack_prompt_inputs'), **changes}


def row():
    return {'picture': 'data:image/png;base64,aW1hZ2U=',
        'items': [{'id': str(i), 'concept': 'item-' + str(i)} for i in range(5)]}


def test_packing_preserves_order_coverage_and_single_oversized_item():
    pack = parse_prompt_pack(definition())
    actor = PackPromptInputs(pack, **arguments())
    value = row()
    before = copy.deepcopy(value)
    result = actor(value)['ranges']
    assert result == [{'start': 0, 'stop': 2, 'error': None}, {'start': 2, 'stop': 4, 'error': None}, {'start': 4, 'stop': 5, 'error': None}]
    assert value == before
    value['items'][2]['concept'] = 'x' * 2000
    result = actor(value)['ranges']
    assert result == [{'start': 0, 'stop': 2, 'error': None}, {'start': 2, 'stop': 3, 'error': 'input_budget_exceeded'}, {'start': 3, 'stop': 5, 'error': None}]
    assert actor({**value, 'items': []})['ranges'] == []
    assert actor({'picture': None, 'items': []})['ranges'] == []
    with pytest.raises(ValueError, match='image bytes or data URLs'):
        actor({**row(), 'picture': None})
    with pytest.raises(ValueError, match='work budget'):
        PackPromptInputs(pack, **arguments(max_measure_bytes=1))(row())
    with pytest.raises(ValueError, match='item count'):
        PackPromptInputs(pack, **arguments(max_input_items=2))(row())


@pytest.mark.parametrize('mutation', [False, True])
def test_packing_is_checked_against_actual_native_actor(tmp_path, monkeypatch, mutation):
    (tmp_path / 'flows').mkdir()
    (tmp_path / 'operators').mkdir()
    (tmp_path / 'flows/prompt.yaml').write_text(definition())
    a = arguments()
    a['config'] = str(tmp_path / 'flows/prompt.yaml')
    source = ("from demiflow import data\n"
        "from demiflow.operator_llm.parser import load_prompt_pack\n"
        "from demiflow.operator_llm.packing import PackPromptInputs\n"
        "def run():\n    actor = PackPromptInputs(load_prompt_pack(" + repr(a['config']) + "), "
        + ', '.join(k + '=' + repr(v) for k, v in a.items()) + ")\n"
        + "    return data.from_items(" + repr([row()])
        + ").map(actor, execution='thread').materialize()\n")
    (tmp_path / 'flows/pack.py').write_text(source)
    flow = load(monkeypatch, 'flows.pack', tmp_path / 'flows/pack.py')
    from demiflow.planning.dataflow_policy import execution_limits
    limits = execution_limits({'memory_bytes': 128 * 1024**2})
    captured = capture_managed_pipeline(flow.run, {}, limits=limits, explicit_limits=('memory_bytes',))
    report = native_submission_view(captured)
    if mutation:
        original = PackPromptInputs.__init__
        def changed(self, *args, **kwargs):
            original(self, *args, **kwargs)
            self.arguments['max_items'] = 1
        monkeypatch.setattr(PackPromptInputs, '__init__', changed)
    context = NativeExecution(contract=captured.submission,
        nodes=report['nodes'], edges=report['edges'], actions=report['actions'],
        operators=report['operators'], source_root=tmp_path, limits=limits,
        record=lambda *a: None, check_stop=lambda: None)
    from contextlib import nullcontext
    expected = pytest.raises(RuntimeContractError, match='differs') if mutation else nullcontext()
    with expected:
        with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 128 * 1024**2}):
            with local_execution(workers=1, worker_mode='thread', partitions=1, memory_bytes=128 * 1024**2,
                                 batch_rows=limits['batch_rows'], block_size=limits['batch_rows']):
                with context.bind_context():
                    result = flow.run()
                assert len(result.take_all(max_rows=1_000_000, max_bytes=1024**3)[0]['ranges']) == 3


def test_packing_is_a_common_callback_and_retains_fixed_workspace():
    from demiflow.planning.dataflow_registry import operator_registry
    from demiflow.planning.dataflow_budget import default_profile
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.execution.compiler_support.dataflow_native import collect_fixed_residency
    assert not hasattr(data.Dataset, 'pack_prompt_inputs')
    assert 'pack_prompt_inputs' not in operator_registry()
    actor = PackPromptInputs(parse_prompt_pack(definition()), **arguments())
    op = data.from_items([row()]).map(actor, concurrency=2, execution='thread')._plan.operations[-1]
    fixed = 2 * (16 * 65536 + 16 * 1024**2)
    assert collect_fixed_residency(op, concurrency=2) == fixed
    bounds = resolve_runtime_policy({}, {'memory_bytes': 1024**3}, provider='local')[1]
    for codec in (False, True):
        actual = default_profile(op, bounds=bounds, codec_workspace=codec)
        plain = default_profile(None, bounds=bounds, concurrency=2, codec_workspace=codec)
        assert actual.requests['memory_bytes'] - plain.requests['memory_bytes'] == fixed
    assert actor.snapshot_state() == {}
    with pytest.raises(ValueError, match='no mutable'):
        actor.restore_state({'ranges': []})


def expand_ranges(item):
    return [{**item, 'start': part['start'], 'stop': part['stop'], 'error': part['error']}
            for part in item['ranges']]


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_actual_ranges_expand_only_by_explicit_flat_map(tmp_path, mode):
    from demiflow.execution.pipeline.run_context import ExecutionConfig
    actor = PackPromptInputs(parse_prompt_pack(definition()), **arguments())
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, worker_mode=mode)):
        rows = (data.from_items([row()]).map(actor, execution='thread').flat_map(expand_ranges)
                .take_all(max_rows=3, max_bytes=65536))
    assert [(value['start'], value['stop'], value['error']) for value in rows] == [
        (0, 2, None), (2, 4, None), (4, 5, None)]
    assert all(value['items'] == row()['items'] for value in rows)
