"""Optional Ray Core connection ownership for an explicitly selected deployment."""
from contextlib import contextmanager


@contextmanager
def connect_ray_core(*, namespace: str = ""):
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

    owned_job = None
    if ray.is_initialized():
        if namespace and ray.get_runtime_context().namespace != namespace:
            raise ValueError("Existing Ray Core connection belongs to another namespace")
    else:
        ray.init(address="auto", namespace=namespace, logging_level="ERROR")
        owned_job = ray.get_runtime_context().get_job_id()
    try:
        yield
    finally:
        if (owned_job is not None and ray.is_initialized()
                and ray.get_runtime_context().get_job_id() == owned_job):
            ray.shutdown()
