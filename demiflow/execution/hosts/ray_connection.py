"""Optional Ray Core connection ownership for an explicitly selected deployment."""
from contextlib import contextmanager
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


@contextmanager
def connect_ray_core(*, namespace: str = "", deployment=None):
    """Connect to the deployment's existing Ray Core cluster for this driver.

    The Pipeline launcher has already selected the deployment. ``auto`` only
    connects to that existing cluster; it never starts a new one. A pre-existing
    process connection is borrowed after checking an explicit namespace and is
    never closed here. A connection created here is closed only while its job
    identity is still current. No Ray value escapes this physical host boundary.
    """
    if not isinstance(namespace, str) or namespace != namespace.strip():
        raise ValueError("Ray Core namespace must be a trimmed string")
    try:
        import ray
    except ImportError as exc:
        raise RuntimeError("Ray Core deployment requires the optional Ray dependency") from exc

    owned = False
    if ray.is_initialized():
        if namespace and ray.get_runtime_context().namespace != namespace:
            raise ValueError("Existing Ray Core connection belongs to another namespace")
    else:
        ray.init(address="auto", namespace=namespace, logging_level="ERROR")
        owned = True
    connection = observe_ray_connection(deployment=deployment)
    try:
        yield connection
    finally:
        if owned and ray.is_initialized():
            current = observe_ray_connection()
            if (current.node is connection.node and current.cluster_id == connection.cluster_id
                    and current.job_id == connection.job_id):
                ray.shutdown()
