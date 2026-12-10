"""Passive declarations for a destination-free ordinary download."""

from dataclasses import dataclass, field

from demiflow.collect.raw_contract import FetchPolicy, fetch_policy, integer, wire_quantum
from demiflow.execution.contracts.recovery_contract import identifier, identity


@dataclass(frozen=True)
class FetchDeclaration:
    request_field: str
    output: str
    policy: FetchPolicy
    concurrency: int
    request_policy_ref: str | None = None
    layout: str = 'reference'
    max_bytes: int = 8 * 1024**2
    result_protocol: str = field(default='content-v2', init=False)

    def __post_init__(self):
        identifier(self.request_field)
        identifier(self.output)
        if self.request_field == self.output:
            raise ValueError('Download input and output fields must differ')
        integer(self.concurrency, 'concurrency', 1, 64)
        integer(self.max_bytes, 'max_bytes', 1, 2**63-1)
        if type(self.layout) is not str or self.layout not in ('reference', 'bytes'):
            raise ValueError('Download layout must be reference or bytes')
        object.__setattr__(self, 'policy', fetch_policy(self.policy))
        if self.request_policy_ref is not None:
            identifier(self.request_policy_ref)

    def budget_projection(self, bounds):
        policy = self.policy
        maximum = min(self.max_bytes, policy.max_object_bytes, bounds.max_spill_bytes)
        facts = ['ordinary-fetch-v2', self.request_field, self.output, policy.declaration(),
                 self.concurrency, self.layout, self.max_bytes, self.result_protocol]
        if self.request_policy_ref is not None:
            facts.append(self.request_policy_ref)
        return {'declaration_digest': identity(facts),
                'max_object_bytes': maximum, 'max_attempts': policy.max_attempts,
                'redirects': policy.redirects, 'total_timeout_s': policy.total_timeout_s,
                'max_transfer_bytes': maximum + 65537 + wire_quantum(maximum, policy.redirects)}

    def appended_bytes_bound(self):
        # Existing receipt JSON has a bounded typed-codec expansion. The bytes
        # leaf uses record_codec's base64 string inside its existing typed tag.
        maximum = min(self.max_bytes, self.policy.max_object_bytes)
        body = 4 * ((maximum + 2) // 3) if self.layout == 'bytes' else 0
        return 10 * self.policy.max_receipt_bytes + 4096 + body

    def reserved_bytes(self, concurrency):
        # Planning has no narrowed work bounds here. Its declared upper bound
        # is conservative when the later spill grant narrows object size.
        maximum = min(self.max_bytes, self.policy.max_object_bytes)
        body = 2 * maximum + 4096 if self.layout == 'bytes' else 0
        return concurrency * (9 * 65536 + 2 * self.policy.chunk_bytes + body)


class FetchFactory:
    def __new__(cls, declaration):
        from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall

        return FetchCall(declaration)


def declare_fetch(*, request, output, policy, layout, max_bytes, concurrency, queue_depth,
                  label, node_concurrency, concurrency_group, request_policy):
    from demiflow.execution.contracts.execution_shares import ExecutionLimits
    ExecutionLimits(concurrency, node_concurrency, concurrency_group)
    integer(max_bytes, 'max_bytes', 1, 2**63-1)
    # This is the ordinary map's display label, not an execution identity.
    # Dataset.map validates it alongside all other map labels (including
    # Chinese labels); request-policy and field identities remain separate.
    declaration = FetchDeclaration(request, output, policy, concurrency, request_policy, layout, max_bytes)
    depth = concurrency if queue_depth is None else integer(queue_depth, 'queue_depth', 1, 256)
    return declaration, depth
