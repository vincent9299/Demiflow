"""Passive declarations for a destination-free ordinary download."""

from dataclasses import dataclass

from demiflow.collect.raw_contract import FetchPolicy, fetch_policy, integer, wire_quantum
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identifier, identity


@dataclass(frozen=True)
class FetchDeclaration:
    request_field: str
    output: str
    policy: FetchPolicy
    concurrency: int
    request_policy_ref: str | None = None

    def __post_init__(self):
        identifier(self.request_field)
        identifier(self.output)
        if self.request_field == self.output:
            raise ValueError('Download input and output fields must differ')
        integer(self.concurrency, 'concurrency', 1, 64)
        object.__setattr__(self, 'policy', fetch_policy(self.policy))
        if self.request_policy_ref is not None:
            identifier(self.request_policy_ref)

    def budget_projection(self, bounds):
        policy = self.policy
        maximum = min(policy.max_object_bytes, bounds.max_spill_bytes)
        facts = ['ordinary-fetch-v1', self.request_field, self.output, policy.declaration(), self.concurrency]
        if self.request_policy_ref is not None:
            facts.append(self.request_policy_ref)
        return {'declaration_digest': identity(facts),
                'max_object_bytes': maximum, 'max_attempts': policy.max_attempts,
                'redirects': policy.redirects, 'total_timeout_s': policy.total_timeout_s,
                'max_transfer_bytes': maximum + 65537 + wire_quantum(maximum, policy.redirects)}


class FetchFactory:
    def __new__(cls, declaration):
        from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall

        return FetchCall(declaration)


def declare_fetch(*, request, output, policy, layout, max_bytes, concurrency, queue_depth,
                  label, node_concurrency, concurrency_group, request_policy):
    if layout != 'reference':
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'map_fetch currently supports the reference layout')
    if node_concurrency is not None or concurrency_group is not None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'map_fetch currently uses its whole worker concurrency limit')
    integer(max_bytes, 'max_bytes', 1, 2**63-1)
    identifier(label)
    declaration = FetchDeclaration(request, output, policy, concurrency, request_policy)
    depth = concurrency if queue_depth is None else integer(queue_depth, 'queue_depth', 1, 256)
    return declaration, depth
