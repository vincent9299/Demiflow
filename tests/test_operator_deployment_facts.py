"""The operator owner supplies passive facts without expanding host load authority."""
from pathlib import Path
from types import SimpleNamespace
import time

import pytest

from demiflow import data
from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow import WorkerLease
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.environment import allocation_environment, prompt_environment_names, select_pipeline_environment
from demiflow.execution.operator_bindings.deployment import bundle_environment_names, environment_preflight_allowed
from demiflow.execution.operator_bindings.dataflow_model_factory import EmbeddingFactory
from demiflow.operator_llm.errors import PromptProviderUnavailableError
from test_runtime_v3_real_seams import prepared
from test_map_prompt_async import PACK


@pytest.fixture(autouse=True)
def owned(tmp_path, monkeypatch):
    import demiflow
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path/'capacity'))


def assignment_for(execution, kind):
    node = next(n for n in execution._graph.nodes if n.kernel.kind == kind)
    stage = next(s for s in execution._physical.stages if node.occurrence_id in s.occurrences)
    lease = WorkerLease('environment-check', 'environment-boot', stage.stage_id, stage.partitions,
        'local', 'environment-check', execution._sealed.code_pin_ref, int(time.time()*1000) + 60000)
    return execution._assignment(lease, stage)


def forbidden(*args, **kwargs):
    raise AssertionError('passive environment query loaded or instantiated an ineligible program')


def identity(row):
    return row


def test_real_udf_assignment_is_never_deserialized_for_environment(tmp_path, monkeypatch):
    from demiflow.execution.seal import plan
    with prepared(tmp_path, data.range(2).map(identity)) as (execution, services):
        assignment = assignment_for(execution, 'MapOp')
        assert execution._sealed.programs  # The UDF really has a sealed payload.
        monkeypatch.setattr(plan, 'verify_dataflow_program', forbidden)
        monkeypatch.setattr(CallableSpec, 'instantiate', forbidden)
        assert allocation_environment(assignment, store=services.store, bounds=services.bounds) == {}
        class Foreign:
            def __getattribute__(self, name):
                return forbidden()
        assert environment_preflight_allowed(Foreign()) is False


@pytest.mark.parametrize('fault', ['none', 'unowned', 'revision', 'missing', 'oversized'])
def test_real_embedding_preflight_keeps_owned_pin_and_secret_bounds(tmp_path, monkeypatch, fault):
    from demiflow.embeddings.model import EmbeddingModel
    from demiflow.execution.seal import plan
    model = EmbeddingModel('fixture', 'r1', 2, 'http://127.0.0.1:1', api_key_env='DEPLOYMENT_EMBED_KEY')
    dataset = data.from_items([{'text': 'one'}]).map_embeddings(model=model, inputs={'text': 'text'})
    monkeypatch.setenv('DEPLOYMENT_EMBED_KEY', 'fixture-only')
    monkeypatch.setenv('OTHER_DEPLOYMENT_SECRET', 'not-forwarded')
    with prepared(tmp_path, dataset) as (execution, services):
        assignment = assignment_for(execution, 'embedding')
        monkeypatch.setattr(CallableSpec, 'instantiate', forbidden)
        monkeypatch.setattr(EmbeddingFactory, '__new__', forbidden)
        if fault in {'unowned', 'revision'}:
            # Component caller: keep the real sealed graph but change only the
            # host's scope/revision facts. No synthetic payload is loaded.
            assignment = SimpleNamespace(sealed=assignment.sealed, action_id=assignment.action_id,
                plan_id=assignment.plan_id, plan_revision=assignment.plan_revision + (fault == 'revision'),
                stages=() if fault == 'unowned' else assignment.stages)
            monkeypatch.setattr(plan, 'verify_dataflow_program', forbidden)
        if fault == 'missing':
            monkeypatch.delenv('DEPLOYMENT_EMBED_KEY')
        elif fault == 'oversized':
            monkeypatch.setenv('DEPLOYMENT_EMBED_KEY', 'x' * 65536)
        if fault == 'revision':
            with pytest.raises(DataflowError, match='FENCED'):
                allocation_environment(assignment, store=services.store, bounds=services.bounds)
        elif fault == 'missing':
            with pytest.raises(PromptProviderUnavailableError, match='DEPLOYMENT_EMBED_KEY'):
                allocation_environment(assignment, store=services.store, bounds=services.bounds)
        elif fault == 'oversized':
            with pytest.raises(DataflowError, match='control budget'):
                allocation_environment(assignment, store=services.store, bounds=services.bounds)
        else:
            result = allocation_environment(assignment, store=services.store, bounds=services.bounds)
            assert result == ({} if fault == 'unowned' else {'DEPLOYMENT_EMBED_KEY': 'fixture-only'})
        pin = b''.join(services.store.read(execution._sealed.code_pin_ref,
                                         max_bytes=services.bounds.max_control_bytes))
        assert b'fixture-only' not in pin and b'not-forwarded' not in pin


@pytest.mark.parametrize('method', ['map_prompt', 'map_agent'])
def test_bundle_query_and_host_facade_read_configs_without_business_import(tmp_path, monkeypatch, method):
    import demiflow.pipeline
    from demiflow.execution.seal import pipeline_sources
    pipeline = tmp_path/'pipeline'
    pipeline.mkdir()
    source = pipeline/'main.py'
    source.write_text(f'raise AssertionError("never import business")\ndata.{method}("enrich", config="p.yaml")')
    (pipeline/'p.yaml').write_text(PACK)
    if method == 'map_agent':
        from test_agent_config import entries
        agent_path, _, _ = entries(pipeline)
        (pipeline/'p.yaml').write_text(agent_path.read_text())
    monkeypatch.setattr(demiflow.pipeline, 'discover_pipeline_definition',
                        lambda root: SimpleNamespace(entrypoint='main.py'))
    monkeypatch.setattr(pipeline_sources, 'reachable_pipeline_sources', lambda root, entry: [source])
    monkeypatch.setattr(CallableSpec, 'instantiate', forbidden)
    names = bundle_environment_names(tmp_path)
    assert names == prompt_environment_names(tmp_path)
    assert names == (() if method == 'map_agent' else ('TEST_PROMPT_KEY', 'TEST_PROMPT_URL'))
    environment = {name: 'fixture-' + name for name in names}
    environment['UNRELATED_SECRET'] = 'not-forwarded'
    assert select_pipeline_environment(names, environment, required_names=names) == {
        name: environment[name] for name in names}
    if names:
        with pytest.raises(PromptProviderUnavailableError, match=names[0]):
            select_pipeline_environment(names, {}, required_names=names)
