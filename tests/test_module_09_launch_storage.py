"""The Worker inherits the original provider binding, never a local replacement."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.worker.runtime import validate_worker_launch, _build_v3_executor


def test_launch_requires_explicit_reclamation_binding_even_when_unavailable():
    with pytest.raises(ProtocolError, match='original store reclamation binding'):
        validate_worker_launch({'dataflow_v3': {'store_id': 'local'}})
    validate_worker_launch({'dataflow_v3': {'store_id': 'local', 'reclamation_binding': None}})
    with pytest.raises(DataflowError, match='Invalid artifact reclamation binding'):
        validate_worker_launch({'dataflow_v3': {'store_id': 'local', 'reclamation_binding': {}}})


def test_authenticated_reclamation_binding_survives_worker_service_scope(tmp_path):
    from test_host_domain_proofs import declaration
    from test_runtime_v3_b import worker_env
    from demiflow.execution.hosts.capacity import local_capacity_domain
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        with worker_env(tmp_path / 'run', store_capabilities=declaration(tmp_path)) as env:
            item = env.make(load=False)
            original = env.driver.store.reclamation_binding
            assert original is not None
            assert item.services.store.reclamation_binding == original
            assert item.services.store is not env.driver.store
            assert item.services.store.root == env.driver.store.root


def test_launch_cannot_erase_authenticated_binding_before_executor_or_cache(tmp_path, monkeypatch):
    from test_host_domain_proofs import declaration
    from test_runtime_v3_b import worker_env
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from demiflow.execution.worker import runtime
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        with worker_env(tmp_path / 'run', store_capabilities=declaration(tmp_path)) as env:
            item = env.make(load=False)
            cache = tmp_path / 'rejected-cache'
            monkeypatch.setattr(runtime, 'make_runtime_services',
                lambda *args, **kwargs: pytest.fail('unverified binding reached service construction'))
            config = {'assignment': item.assignment, 'transport': item.transport,
                      'store_id': item.transport.store.store_id, 'cache': str(cache),
                      'reclamation_binding': None, 'host_id': item.assignment.lease.host_id,
                      'source_domains': list(item.services.host_source_domains),
                      'store_domains': list(item.services.host_store_domains)}
            with pytest.raises(DataflowError, match='FENCED'):
                _build_v3_executor(config, control=item.transport, peer_bind_host='127.0.0.1')
            assert not cache.exists()


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_real_host_launch_carries_provider_binding_through_worker_exit(tmp_path, monkeypatch, mode):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.run_context import ExecutionConfig
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from demiflow.execution.hosts.endpoints import _EndpointBase
    from test_host_domain_proofs import declaration
    launched = []
    original = _EndpointBase._build_launch
    def launch(endpoint, *args, **kwargs):
        result = original(endpoint, *args, **kwargs)
        config = result[0]['dataflow_v3']
        binding = endpoint._services.store.reclamation_binding
        assert binding is not None and config['reclamation_binding']['capability_digest'] == binding['capability_digest']
        launched.append(config['reclamation_binding'])
        return result
    monkeypatch.setattr(_EndpointBase, '_build_launch', launch)
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        # A 4 KiB collection limit cannot own the physical read workspace.
        # Preserve that refusal, including actual host cleanup; use the normal
        # bounded take action to verify the successful provider lifecycle.
        with pytest.raises(DataflowError, match='bounded terminal window'):
            with RunContext.start(tmp_path / 'small', execution=ExecutionConfig(workers=2, worker_mode=mode)):
                data.range(3).map(lambda row: {'value': row['id'] + 1}).take_all(max_rows=3, max_bytes=4096)
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode=mode)):
            result = data.range(3).map(lambda row: {'value': row['id'] + 1}).take(3)
    assert result == [{'value': 1}, {'value': 2}, {'value': 3}] and launched
