"""Worker hosting and provider connections."""


def backend_for(bundle, execution_environment, target):
    """Select a deployment backend for internal CLI and host orchestration."""
    from demiflow.execution.contracts.target import PipelineExecutionTarget
    del bundle
    if not isinstance(target, PipelineExecutionTarget):
        target = PipelineExecutionTarget.from_mapping(target)
    if target.backend == "local":
        from demiflow.execution.hosts.local import LocalPipelineBackend
        return LocalPipelineBackend(execution_environment)
    if target.backend == "ray":
        if not execution_environment.ray_job_enabled:
            raise ValueError("Ray Job connection capability is disabled")
        from demiflow.execution.hosts.ray import RayPipelineBackend
        return RayPipelineBackend(
            job_api_address=target.job_api_address,
            namespace=target.namespace,
            execution_environment=execution_environment,
        )
    raise ValueError(f"unsupported Pipeline backend: {target.backend!r}")
