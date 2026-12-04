"""M15 error boundary around M08's borrowed-transaction resource ports."""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.resources.contracts import ResourceError


def resource_fact(method, db, **kwargs):
    from demiflow.execution.hosts.run_state import RunResourceState
    try:
        return getattr(RunResourceState, method)(db, **kwargs)
    except ResourceError as error:
        code = {'INVALID_SPEC': 'INVALID_CONTRACT', 'ARTIFACT_MISMATCH': 'FENCED',
                'FENCED': 'FENCED', 'QUOTA_EXCEEDED': 'BUDGET_EXCEEDED'}.get(error.code)
        if code is None:
            raise
        raise DataflowError(code, str(error)) from error
