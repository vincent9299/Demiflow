"""Original job evidence, rather than launch files, authorizes an initial replay."""
from dataclasses import replace
import time

import pytest

from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.training_index import FitConflict
from demiflow.execution.pipeline.run_context import RunContext
from test_training_domain import Provider, prepared_runtime, setup_request


class DeadlineProvider(Provider):
    def submit(self, *args, deadline=None):
        return super().submit(*args)

    def lookup(self, *args, deadline=None):
        return super().lookup(*args)

    def inspect(self, *args, deadline=None):
        return super().inspect(*args)

    def result(self, *args, deadline=None):
        return super().result(*args)

    def cancel(self, *args, deadline=None):
        return super().cancel(*args)


@pytest.mark.parametrize('change', ['none', 'pin', 'input', 'request', 'binding', 'route', 'missing_job', 'unknown_job'])
def test_initial_fit_proof_requires_original_request_route_and_found_job(tmp_path, monkeypatch, change):
    request, binding = setup_request(tmp_path)
    provider = DeadlineProvider()
    with pytest.raises(RuntimeError, match='end observation'), RunContext.start(tmp_path / 'run') as run:
        runtime = prepared_runtime(run, 'train', request, binding, provider)
        end = time.monotonic() + 5
        while True:
            runtime.advance()
            row = runtime.index.read(request.instance_id)
            if row and runtime._control(row)['state'] == 'confirmed':
                break
            assert time.monotonic() < end
            time.sleep(.01)
        original = runtime.index.read(request.instance_id)
        assert len(provider.sends) == 1
        if change == 'pin':
            runtime.request = replace(request, semantics={**request.to_dict()['semantics'], 'trainer_digest': identity('different code')})
        elif change == 'input':
            runtime.request = replace(request, inputs={'train': replace(request.inputs['train'], version=2)})
        elif change == 'request':
            runtime.request = replace(request, semantics={**request.to_dict()['semantics'], 'parameters': {'seed': 124}})
        elif change == 'binding':
            runtime.binding = replace(binding, provider_scope='another/account')
        elif change == 'route':
            source = run.journal.source_binding
            key = 'fit-route-' + identity(['train', runtime.occurrence])
            monkeypatch.setattr(run.journal, 'source_binding', lambda item: None if item == key else source(item))
        elif change == 'missing_job':
            provider.jobs.clear()
        elif change == 'unknown_job':
            provider.answer = 'unknown'
        if change == 'none':
            runtime.verify_original_launch()
        else:
            with pytest.raises(FitConflict, match='Initial fit recovery'):
                runtime.verify_original_launch()
        assert len(provider.sends) == 1
        assert runtime.index.read(request.instance_id) == original
        raise RuntimeError('end observation with original job still owned')


@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_initial_fit_proof_never_bypasses_existing_unconfirmed_write(tmp_path, scope):
    from types import SimpleNamespace as NS
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    def forbidden():
        pytest.fail('Fit evidence was consulted before the original write barrier')
    with pytest.raises(RuntimeError, match='end observation'), RunContext.start(tmp_path / 'run') as run:
        run.journal.bind_execution_action(run.fence, 'action-1', {'kind': 'run'})
        run.journal.bind_commit_scope(run.fence, 'write-scope', 'action-1',
            dict(schema='demiflow.write.v1', node_id='write-node', request=dict(scope=scope, ordinal=0)))
        driver = NS(_graph_write=NS(verify_recovery=lambda image: True),
                    _fit=NS(verify_initial_replay=forbidden), _action=NS(context=run, action_id='action-1'),
                    _bounds=NS(max_nodes=10, max_control_bytes=65536),
                    _graph=NS(nodes=[NS(occurrence_id='write-node', kernel=NS(configuration={
                        'completion_barrier': True, 'commit_scope': scope}))]))
        with pytest.raises(DataflowError, match='cannot bypass an original write scope'):
            DataflowExecution._verify_initial_replay(driver)
        raise RuntimeError('end observation')
