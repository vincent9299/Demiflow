"""Observe transport process births inside the original host adapter."""
import os

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import TransportEndpoint
from demiflow.resources.process_observation import (
    process_birth_alive, transport_process_key, transport_sharing_domain, visibility)
from demiflow.resources.process_unit import process_identity


def observed_transport_facts(physical):
    """Read one actual process birth and candidate capabilities; no grant or I/O probe."""
    pid, start = physical['pid'], physical['start']
    if not process_birth_alive(physical):
        raise DataflowError('FENCED', 'transport process no longer matches its original birth')
    visible = {**visibility(), 'pid_namespace': os.readlink(f'/proc/{pid}/ns/pid')}
    carriers = ['local_ref', 'local_channel', 'tcp']
    domain = None
    from demiflow.execution.exchange.dataflow_transport import shared_memory_supported
    if shared_memory_supported():
        domain = transport_sharing_domain(pid=pid)
        carriers.append('shm')
    if not process_birth_alive(physical):
        raise DataflowError('FENCED', 'transport process exited while observing its capabilities')
    return {'process_key': transport_process_key({'pid': pid, 'start': start}, visible=visible),
            'sharing_domain': domain, 'carriers': tuple(carriers),
            'formats': ('records', 'record_frames', 'buffer_views')}


def control_transport_endpoint(run, *, action_id, bounds, deadline_ms):
    """Describe this action's real control reader within its existing terminal budget."""
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.recovery_contract import identifier, identity
    identifier(action_id)
    if type(bounds) is not Bounds or type(deadline_ms) is not int or deadline_ms <= 0:
        raise DataflowError('INVALID_CONTRACT', 'control transport requires the original bounded action window')
    if run.attempt is None or run.fence is None:
        raise DataflowError('FENCED', 'control transport requires an active run attempt')
    facts = observed_transport_facts(process_identity(os.getpid()))
    # A controller is not a worker allocation. Its identity names only this
    # action, attempt and actual process, and conveys no execution permission.
    controller = identity(['transport-controller-v1', run.ref.run_id, action_id, run.attempt, run.fence])
    boot = identity(['transport-controller-birth-v1', controller, facts['process_key']])
    host = 'local'
    if getattr(run, 'worker_host_ref', None) is not None:
        from demiflow.resources.process_observation import machine_identity
        host = identity(['demiflow-native-host-v1', machine_identity()])
    return TransportEndpoint(None, controller, boot, host, **facts)


def validate_observed_transport_facts(value, *, physical=None):
    """Validate an authenticated host observation before creating an endpoint."""
    from demiflow.resources.process_observation import transport_process_identity
    if type(value) is not dict or set(value) != {'process_key', 'sharing_domain', 'carriers', 'formats'}:
        raise DataflowError('INVALID_CONTRACT', 'host transport birth has unexpected fields')
    try:
        birth, _ = transport_process_identity(value['process_key'])
    except (ValueError, TypeError, KeyError) as error:
        raise DataflowError('INVALID_CONTRACT', 'host transport process key is invalid') from error
    if physical is not None and any(physical.get(name) != entry for name, entry in birth.items()):
        raise DataflowError('FENCED', 'host transport birth differs from original physical observation')
    if any(type(value[name]) not in (list, tuple) for name in ('carriers', 'formats')):
        raise DataflowError('INVALID_CONTRACT', 'host transport capabilities must be arrays')
    return {**value, 'carriers': tuple(value['carriers']), 'formats': tuple(value['formats'])}
