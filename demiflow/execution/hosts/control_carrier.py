"""One passive specification shared by planning and actual host transports."""
from types import MappingProxyType


def requirements(provider, worker_mode):
    """Project carrier bytes without constructing a connector or host."""
    if provider == 'local' and worker_mode == 'thread':
        raw = 0
    elif provider == 'local' and worker_mode in (None, 'process'):
        from .worker_bootstrap import _CONTROL_READ_CHUNK
        raw = _CONTROL_READ_CHUNK + 4
    elif provider == 'native_remote' and worker_mode in (None, 'process'):
        from .remote_session import MAX_FRAME_BYTES, MAX_WORKER_CONTROL_BYTES
        raw = MAX_FRAME_BYTES + MAX_WORKER_CONTROL_BYTES
    elif provider == 'ray_core' and worker_mode in (None, 'process'):
        from ..contracts.recovery_contract import MAX_DOCUMENT_BYTES
        raw = 2 * MAX_DOCUMENT_BYTES
    else:
        return None
    # Host request/reply copies use original ingress/frame admission. They do
    # not consume the independent serial publication operation workspace.
    return MappingProxyType(dict(raw_window_bytes=raw, operation_bytes=0))


def control_carrier_requirements(execution, *, bounds, hosts=()):
    """Return immutable raw_window_bytes/operation_bytes, or None if unknown.

    execution is the original ExecutionConfig, RuntimePolicy or passive execution declaration
    with provider and worker_mode. Explicit thread mode proves the local
    carrier; process mode alone does not identify Native, Ray or local.
    Bounds never authorize a smaller window than the real transport needs.
    This query performs no connection, host probe or budget mutation.
    """
    from ..contracts.dataflow import RuntimePolicy, ActionExecutionInputs, Bounds, HostDescriptor
    from ..contracts.dataflow_errors import DataflowError
    from ..pipeline.execution_config import ExecutionConfig
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Carrier declaration requires original Bounds')
    if type(execution) is RuntimePolicy:
        return requirements(execution.provider, execution.worker_mode)
    if type(execution) is ExecutionConfig:
        # A name alone remains unknown. 08's explicit immutable host facts
        # identify the selected carrier without registry access or connection.
        if execution.worker_host_ref is not None:
            if (type(hosts) is not tuple or not hosts or len(hosts) > bounds.max_partitions
                    or any(type(host) is not HostDescriptor for host in hosts)
                    or len({host.host_id for host in hosts}) != len(hosts)):
                return None
            providers = {host.provider for host in hosts}
            if len(providers) != 1:
                return None
            return requirements(next(iter(providers)), execution.worker_mode)
        return requirements('local', execution.worker_mode)
    if type(execution) is dict:
        return requirements(execution.get('provider'), execution.get('worker_mode'))
    if type(execution) is ActionExecutionInputs and execution.worker_mode == 'thread':
        return requirements('local', 'thread')
    return None
