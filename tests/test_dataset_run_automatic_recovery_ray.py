"""Real Ray actor loss uses the same bounded Dataset continuation."""
from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_ray import private_ray, ray_store
from test_dataset_run_automatic_recovery import test_real_process_loss_keeps_confirmed_answers_and_limits_continuation as run_loss
import pytest


@pytest.mark.parametrize('repeated', [False, True])
def test_ray_actor_loss_keeps_original_paid_answers(tmp_path, monkeypatch, private_ray, ray_store, repeated):
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    forbid_cuts(monkeypatch)
    def lose_worker(endpoint):
        private_ray.kill(endpoint._connector._actor(endpoint._allocation_id), no_restart=True)
    run_loss(tmp_path, monkeypatch, None, repeated=repeated, managed=False, stopped=False,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1),
        lose_worker=lose_worker)


@pytest.mark.parametrize('proof', ['missing', 'unconfirmed', 'foreign_boot', 'pending_receive'])
def test_ray_unknown_receive_keeps_its_original_owner(monkeypatch, proof):
    pytest.importorskip('ray.exceptions')
    from types import SimpleNamespace
    from demiflow.execution.hosts import ray_endpoints
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    endpoint = object.__new__(ray_endpoints.RayHostEndpoint)
    pending = object()
    endpoint._receive_buffers_retired = False
    endpoint._pending_pull = pending
    endpoint._pending_work_send = endpoint._pending_k3_command = endpoint._stop_pending = None
    endpoint._scope_id, endpoint._allocation_id, endpoint._boot_id = 'scope', 'allocation', 'boot'
    observation = dict(cleanup='CONFIRMED', boot_id='boot')
    if proof == 'missing':
        observation = None
    elif proof == 'unconfirmed':
        observation['cleanup'] = 'UNCONFIRMED'
    elif proof == 'foreign_boot':
        observation['boot_id'] = 'different'
    endpoint._state = SimpleNamespace(read_allocation=lambda *args: observation)
    def wait(refs, *, timeout):
        assert proof == 'pending_receive', 'Unknown physical exit cannot retire a receive'
        assert refs == [pending]
        return [], refs
    monkeypatch.setattr(ray_endpoints.ray, 'wait', wait)
    monkeypatch.setattr(ray_endpoints._EndpointBase, 'retire_receive_buffers',
        lambda *args, **kwargs: pytest.fail('Unknown owner cannot release its buffers'))
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        endpoint.retire_receive_buffers(deadline_ms=1000)
    assert endpoint._pending_pull is pending
    assert not endpoint._receive_buffers_retired


def test_ray_exit_proof_still_requires_original_birth_and_reader_drain(monkeypatch):
    pytest.importorskip('ray.exceptions')
    import os
    from types import SimpleNamespace
    from demiflow.execution.hosts.ray_endpoints import RayHostEndpoint
    from demiflow.execution.hosts.transport_control import retire_readers
    from demiflow.execution.hosts.transport_identity import observed_transport_facts
    from demiflow.execution.contracts.transport import TransportEndpoint
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.resources.process_unit import process_identity
    from demiflow.resources.process_observation import transport_process_identity
    from test_transport_host_retention import Controller
    facts = observed_transport_facts(process_identity(os.getpid()))
    endpoint = object.__new__(RayHostEndpoint)
    endpoint._scope_id, endpoint._allocation_id, endpoint._boot_id = 'scope', 'allocation', 'boot'
    endpoint._transport_endpoint = TransportEndpoint('allocation', None, 'boot', 'ray-node', **facts)
    birth, visible = transport_process_identity(facts['process_key'])
    observed = dict(cleanup='CONFIRMED', boot_id='boot', evidence_ref='original-exit',
        placement=dict(process_unit=dict(process=birth, host_id='ray-node',
            host_boot_id=visible['boot_id'], pid_namespace=visible['pid_namespace'])))
    endpoint._state = SimpleNamespace(read_allocation=lambda *args: observed)
    controller = Controller()
    controller.closed = False
    reader = TransportEndpoint(None, 'controller', 'controller-boot', 'local', **facts)
    state = dict(reader=reader, reader_endpoint=None, reader_peer=controller,
                 physical=None, shared_allowed=False, closed=False)
    endpoint._transport_readers = {reader.identity: state}
    endpoint._transport_command = lambda *args, **kwargs: pytest.fail('Dead actor cannot supply a new ACK')
    assert not retire_readers(endpoint, deadline_ms=1000)
    assert not state['closed']
    observed['boot_id'] = 'different'
    with pytest.raises(DataflowError, match='FENCED'):
        retire_readers(endpoint, deadline_ms=1000)
    observed['boot_id'] = 'boot'
    controller.closed = True
    assert retire_readers(endpoint, deadline_ms=1000)
    assert state['closed']
