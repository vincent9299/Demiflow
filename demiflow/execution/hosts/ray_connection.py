"""Optional Ray Core connection ownership for an explicitly selected deployment."""
from dataclasses import dataclass

from demiflow.execution.contracts.dataflow_errors import DataflowError


@dataclass(frozen=True, eq=False)
class RayCoreConnection:
    """Original process-local connection facts; never a serialized authority."""
    node: object
    cluster_id: str
    job_id: str
    namespace: str
    deployment: object


def observe_ray_connection(*, deployment=None):
    """Borrow an actual existing connection without discovering or starting one."""
    try:
        import ray
    except ImportError as error:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Ray Core dependency is unavailable') from error
    if not ray.is_initialized():
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Ray Core has no original connected driver')
    node = ray._private.worker.global_worker.node
    context = ray.get_runtime_context()
    if node is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Ray Core connection has no original node')
    return RayCoreConnection(node, node.cluster_id.hex(), context.get_job_id(),
                             context.namespace, deployment)


def validate_ray_connection(connection):
    """Fence a replaced connection, even if it reused the original namespace."""
    if type(connection) is not RayCoreConnection:
        raise DataflowError('FENCED', 'Ray Core host lacks its original connection')
    current = observe_ray_connection(deployment=connection.deployment)
    if (current.node is not connection.node
            or (current.cluster_id, current.job_id, current.namespace)
            != (connection.cluster_id, connection.job_id, connection.namespace)):
        raise DataflowError('FENCED', 'Ray Core connection differs from the admitted host')
    return connection


class _RayCoreScope:
    """An explicit owner with no destructor or generator finalization effects."""
    def __init__(self, namespace, deployment):
        if not isinstance(namespace, str) or namespace != namespace.strip():
            raise ValueError('Ray Core namespace must be a trimmed string')
        self.namespace, self.deployment = namespace, deployment
        self.connection = None
        self._entered = self._owned = self._closed = False

    def __enter__(self):
        if self._entered:
            raise DataflowError('FENCED', 'Original Ray connection context cannot be entered twice')
        self._entered = True
        try:
            import ray
        except ImportError as error:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Ray Core dependency is unavailable') from error
        if ray.is_initialized():
            if self.namespace and ray.get_runtime_context().namespace != self.namespace:
                raise ValueError('Existing Ray Core connection belongs to another namespace')
        else:
            # Explicit installed deployments only connect to an existing Core
            # cluster. They never implicitly start a local cluster.
            ray.init(address='auto', namespace=self.namespace, logging_level='ERROR')
            self._owned = True
        self.connection = observe_ray_connection(deployment=self.deployment)
        return self.connection

    def __exit__(self, exc_type, exc, traceback):
        # Failure/GC is not physical owner or store-GC completion. The run
        # retains this exact context and explicitly retires it after those
        # gates. In particular GeneratorExit cannot disconnect an active job.
        if exc_type is not None or self._closed:
            return False
        if self._owned and self.connection is not None:
            import ray
            if ray.is_initialized():
                current = observe_ray_connection()
                if (current.node is self.connection.node
                        and current.cluster_id == self.connection.cluster_id
                        and current.job_id == self.connection.job_id):
                    ray.shutdown()
        self._closed = True
        return False


def connect_ray_core(*, namespace: str = '', deployment=None):
    """Borrow/connect the original job; normal exit requires settled owners.

    The run owner must keep this context outside unconditional cleanup stacks
    until its original physical owners and material GC are confirmed. Failed
    exit and garbage collection retain the connection. Only explicit normal
    exit closes a job created here, after checking its exact current identity.
    """
    return _RayCoreScope(namespace, deployment)
