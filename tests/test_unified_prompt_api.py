"""Unified prompt/agent entry points preserve actual native semantics."""
import importlib.util
import json
import os
import sys

import pytest
import yaml

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.errors import PromptBudgetExceededError, PromptResponseContractError
from demiflow.operator_llm.parser import parse_prompt_pack
from test_map_prompt_async import PACK, server


def prompt(rows, **options):
    return data.from_items(rows).map_prompt('enrich', config=parse_prompt_pack(PACK),
        inputs={'payload': 'item'}, output='answer', **options)


def test_old_prompt_and_agent_names_do_not_remain_public_aliases():
    assert not hasattr(data.Dataset, 'map_prompt_async')
    assert not hasattr(data.Dataset, 'agentmap_async')
    assert hasattr(data.Dataset, 'map_agent')


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_unified_prompt_keeps_rows_when_predicate_skips_and_retries_same_schema(server, tmp_path, worker_mode):
    def respond(body, index):
        return {'wrong': 'schema'} if index == 0 else {'result': 'repaired'}
    server['respond'] = respond
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, worker_mode=worker_mode)):
        result = data.from_items([{'item': 0}, {'item': 1}]).map_prompt('enrich',
            config=parse_prompt_pack(PACK.replace('schema_retries: 0', 'schema_retries: 1')),
            inputs={'payload': 'item'}, output='answer', max_requests=2,
            when=lambda row: row['item'] == 1).take_all(max_rows=2, max_bytes=65536)
    assert sorted(result, key=lambda row: row['item']) == [{'item': 0}, {'item': 1, 'answer': 'repaired'}]
    assert len(server['requests']) == 2
    assert 'previous response failed' in server['requests'][1]['body']['messages'][0]['content']


def test_unified_prompt_budget_is_shared_by_real_concurrent_callbacks(server, tmp_path):
    with pytest.raises(PromptBudgetExceededError), RunContext.start(tmp_path / 'run'):
        prompt([{'item': n} for n in range(6)], concurrency=3, max_requests=2).run()
    assert len(server['requests']) <= 2


def test_unified_prompt_declares_without_requests_and_validates_original_bindings(server, tmp_path):
    directory = tmp_path / 'not-created'
    ds = prompt([{'item': 1}], concurrency=2, max_requests=2,
        backend_options={'ray': {'worker_resources': {'cpu': .75}}})
    operation = ds._plan.operations[-1]
    assert operation.native_options.worker_resources == {'cpu': .75}
    actor = ds._stages[-1]
    assert actor._operation.native_options == operation.native_options
    assert actor._runtime.concurrency == 2 and actor._runtime._clients == {}
    assert operation.stream_options.node_concurrency is None
    assert operation.stream_options.row_result == 'mapping'
    from demiflow.execution.compiler_support.dataflow_native import native_operator_declaration
    from demiflow.planning.dataflow_models import lower_prompt_declaration
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    kernel = lower_prompt_declaration(operation, native_operator_declaration(operation),
        program_ref=None, bounds=PREFLIGHT_BOUNDS)
    assert kernel.profile.requests['cpu_millis'] == 750
    with pytest.raises(PromptResponseContractError):
        data.range(1).map_prompt('enrich', config=parse_prompt_pack(PACK), inputs=['wrong'], output='x')
    assert server['requests'] == [] and not directory.exists()


def test_unified_prompt_static_checked_contract_matches_actual_native_call(server, tmp_path, monkeypatch):
    from demiflow.execution.pipeline.checked import CheckedExecution
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import discover_catalog
    from demiflow.forge.project_bindings import resolve_flow_resources
    from demiflow.forge.runs.manager import DEFAULT_LIMITS
    definition = yaml.safe_load(PACK)
    model = definition['prompts']['enrich']['model']
    model.pop('base_url_env')
    model['base_url'] = os.environ['TEST_PROMPT_URL']
    (tmp_path / 'prompt.yaml').write_text(yaml.safe_dump(definition))
    options = {'trust_env': False, 'collect_journal_totals': False, 'timeout_s': 2,
        'max_request_bytes': 65536, 'max_response_bytes': 65536, 'max_event_bytes': 65536, 'model_revision': 'fixture-v1',
        'input_limits': {'max_images': 1, 'max_image_bytes': 1024, 'max_total_image_bytes': 1024}}
    name = 'unified_prompt_program'
    path = tmp_path / (name + '.py')
    path.write_text('from demiflow import data\ndef run():\n'
        "    return data.from_items([{'item': 'value'}]).map_prompt('enrich', config='prompt.yaml', "
        "inputs={'payload': 'item'}, output='answer', max_requests=1, backend_options={'ray': {'worker_resources': {'cpu': .75}}}, options=" + repr(options) +
        ').take_all(max_rows=1,max_bytes=65536)\n')
    report = FlowChecker(tmp_path, discover_catalog(['demiflow.data']), {}, [],
        resource_resolver=lambda tree, refs, bindings: resolve_flow_resources(tmp_path, tree, refs, bindings)).inspect(path.name + ':run', {})
    assert report['status'] == 'checked', report['diagnostics']
    node = next(n for n in report['nodes'] if n['kind'] == 'prompt')
    assert node['api'].endswith('.map_prompt')
    spec = importlib.util.spec_from_file_location(name, path)
    program = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, program)
    spec.loader.exec_module(program)
    checked = CheckedExecution(**{key: report[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args: None, check_stop=lambda: None)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(resource_root=tmp_path)), checked.bind_context():
        assert program.run() == [{'item': 'value', 'answer': 'ok'}]
    assert len(server['requests']) == 1
