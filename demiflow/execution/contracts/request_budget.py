"""Closed request-budget declarations and identities, without request bodies."""
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from .dataflow_errors import DataflowError
from .recovery_contract import identifier, identity


OPERATIONS = frozenset({'reserve', 'reserve_http_retry'})


def budget_operation_id(action_id, node_id, request_key, operation, reservation_id):
    """Identify a retransmission of one real admission, not another attempt."""
    return identity(['native-journal-rpc', action_id, node_id, request_key, operation, reservation_id])


def validate_budget_command(command):
    """Validate an existing native DTO through the same pure field rules."""
    validate_budget_command_fields(operation=command.operation, reservation=command.reservation,
        request_ref=command.request_ref, value_ref=command.value_ref, options=command.options,
        operation_id=command.operation_id, action_id=command.action_id,
        node_id=command.node_id, request_key=command.request_key)


def validate_budget_command_fields(*, operation, reservation, request_ref, value_ref,
                                  options, operation_id, action_id, node_id, request_key):
    """Check the existing no-body native budget shape and original RPC identity."""
    def invalid(message):
        raise DataflowError('INVALID_CONTRACT', message)
    if operation not in OPERATIONS or reservation is None:
        invalid('Request budget needs its original reservation')
    if request_ref is not None or value_ref is not None:
        invalid('Request budget cannot carry a request or response artifact')
    reservation, charges = reservation
    if not 1 <= len(charges) <= 4 or any(amount != 1 for amount, _ in charges.values()):
        invalid('Request budget requires one unit of each bounded component')
    if operation == 'reserve':
        if options:
            invalid('Initial request budget has no options')
    else:
        if set(options) != {'expected_attempt', 'expected_status', 'max_attempts'}:
            invalid('Request retry options are not closed')
        if (any(type(value) is not int for value in options.values())
                or not 2 <= options['max_attempts'] <= 6
                or not 1 <= options['expected_attempt'] < options['max_attempts']
                or not 400 <= options['expected_status'] <= 599):
            invalid('Request retry exceeds its finite bounds')
    if operation_id != budget_operation_id(action_id, node_id,
            request_key, operation, reservation):
        invalid('Request budget operation identity changed')


@dataclass(frozen=True)
class RequestBudgetDeclaration:
    """Sealed component ceilings for one operator's request admission.

    ``declaration_digest`` binds the original passive declaration. Components
    are immutable names and nonnegative cumulative ceilings, including the run
    request ceiling. Retry statuses/count bound trusted adapter requests; this
    value neither judges responses nor grants an HTTP send. A forbidden replay
    retains its original request identity in the same quota reservation; a new
    invocation cannot infer a known result from that spent reservation.
    """
    declaration_digest: str
    components: Mapping[str, int]
    retry_statuses: tuple[int, ...] = ()
    max_attempts: int = 1
    replay_forbidden: bool = False

    def __post_init__(self):
        if type(self.replay_forbidden) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Request replay policy must be a sealed boolean')
        if (type(self.declaration_digest) is not str or len(self.declaration_digest) != 64
                or any(c not in '0123456789abcdef' for c in self.declaration_digest)):
            raise DataflowError('INVALID_CONTRACT', 'Request declaration needs a SHA-256 identity')
        if (not isinstance(self.components, Mapping) or not 1 <= len(self.components) <= 4
                or 'requests' not in self.components):
            raise DataflowError('INVALID_CONTRACT', 'Request declaration requires bounded run components')
        for name, ceiling in self.components.items():
            identifier(name)
            if type(ceiling) is not int or not 0 <= ceiling < 2**63:
                raise DataflowError('INVALID_CONTRACT', 'Request ceiling must be a finite nonnegative integer')
        if (type(self.retry_statuses) is not tuple or len(self.retry_statuses) > 200
                or any(type(status) is not int or not 400 <= status <= 599 for status in self.retry_statuses)
                or len(set(self.retry_statuses)) != len(self.retry_statuses)
                or type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 6
                or bool(self.retry_statuses) != (self.max_attempts > 1)):
            raise DataflowError('INVALID_CONTRACT', 'Request retry declaration must be finite and explicit')
        object.__setattr__(self, 'components', MappingProxyType(dict(self.components)))

    def fingerprint(self):
        """Return the canonical identity of all admitted fields and ceilings."""
        return identity({'declaration': self.declaration_digest, 'components': dict(self.components),
                         'retry_statuses': list(self.retry_statuses), 'max_attempts': self.max_attempts,
                         **({'replay_forbidden': True} if self.replay_forbidden else {})})
