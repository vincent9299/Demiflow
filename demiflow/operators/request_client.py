"""An explicitly declared HTTP resource for a standard Dataset callable.

The declaration opens no connection. The original operator resource binding
installs its current-work implementation before the callable starts.
"""
from demiflow.execution.contracts.dataflow_errors import DataflowError


class RequestClient:
    __slots__ = ('_policy_ref', '_runtime')

    def __init__(self, policy_ref: str):
        from demiflow.execution.contracts.request_shares import request_policy_ref_set
        if type(policy_ref) is not str:
            raise DataflowError('INVALID_CONTRACT', 'RequestClient requires one named policy reference')
        request_policy_ref_set(policy_ref)
        self._policy_ref, self._runtime = policy_ref, None

    @property
    def policy_ref(self):
        return self._policy_ref

    def recovery_identity(self):
        return {'policy_ref': self._policy_ref}

    def __reduce__(self):
        if self._runtime is not None:
            raise DataflowError('INVALID_CONTRACT', 'A bound request client cannot become a program declaration')
        return type(self), (self._policy_ref,)

    def __deepcopy__(self, memo):
        if self._runtime is not None:
            raise DataflowError('INVALID_CONTRACT', 'A live request client cannot be copied between instances')
        result = type(self)(self._policy_ref)
        memo[id(self)] = result
        return result

    def _bound(self):
        if self._runtime is None:
            raise DataflowError('INVALID_CONTRACT',
                'RequestClient requires an explicit callable resource bound to the current work')
        return self._runtime

    async def request(self, method: str, url: str, *, headers=None, content=None, timeout_s=None):
        async with self.stream(method, url, headers=headers, content=content, timeout_s=timeout_s) as response:
            await response.aread()
            return response

    def stream(self, method: str, url: str, *, headers=None, content=None, timeout_s=None):
        return self._bound().stream(method, url, headers=headers, content=content, timeout_s=timeout_s)
