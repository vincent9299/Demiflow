"""Passive declarations and strict payloads for the run request-share protocol."""

from collections.abc import Mapping
from dataclasses import dataclass, field, fields
import ipaddress
import math
import re
from types import MappingProxyType
from typing import Protocol
from urllib.parse import urlsplit

from demiflow.secrets import Secret
from .dataflow_errors import DataflowError
from .recovery_contract import RecoveryContractError, document, identifier, identity

_RESOURCE_KINDS = frozenset(('account', 'egress', 'target', 'replica', 'pool'))
_POOL_MEMBER_KINDS = frozenset(('account', 'egress', 'replica'))
_RESERVED_HEADERS = frozenset(('host', 'connection', 'content-length', 'transfer-encoding',
                              'proxy-authorization', 'proxy-connection', 'upgrade', 'trailer', 'te'))
_MAX_NUMBER = 2**63 - 1


def _invalid(message):
    return DataflowError('INVALID_CONTRACT', message)


def _identifier(value):
    try:
        return identifier(value)
    except RecoveryContractError:
        raise _invalid('Invalid request control identifier') from None


def _integer(value, *, minimum=1):
    if type(value) is not int or not minimum <= value <= _MAX_NUMBER:
        raise _invalid('Invalid request control integer')


def _period(value):
    if type(value) not in (int, float) or value <= 0 or value > _MAX_NUMBER or not math.isfinite(value):
        raise _invalid('Request rate period must be finite and positive')


def _tuple(value, validator):
    if type(value) not in (tuple, list):
        raise _invalid('Request control list is invalid')
    frozen = tuple(validator(item) for item in value)
    if len(frozen) != len(set(frozen)):
        raise _invalid('Request control list contains duplicate values')
    return frozen


def _mapping(value, name, key_validator, value_validator):
    if not isinstance(value, Mapping):
        raise _invalid(f'{name} must be a mapping')
    return MappingProxyType({key_validator(key): value_validator(item) for key, item in value.items()})


def _typed(value, kind):
    if type(value) is not kind:
        raise _invalid('Request control value has an unexpected shape')
    return value


def _pair(value):
    if type(value) not in (tuple, list) or len(value) != 2:
        raise _invalid('Request control pair requires exactly two identifiers')
    return tuple(_identifier(item) for item in value)


def request_operation_sequence(operation_id):
    """Accept the sender's canonical decimal control sequence, without epoch reuse."""
    if type(operation_id) is not str or re.fullmatch(r'[1-9][0-9]{0,18}', operation_id) is None:
        raise _invalid('Invalid request control operation sequence')
    sequence = int(operation_id)
    _integer(sequence)
    return sequence


def request_origin(value, *, endpoint=False):
    """Normalize a bounded HTTP origin, with an optional configured endpoint path."""
    if (type(value) is not str or not value.isascii() or len(value) > 2048
            or any(ord(char) <= 32 or ord(char) == 127 for char in value)):
        raise _invalid('Request origin is not a bounded HTTP address')
    try:
        parsed = urlsplit(value)
        if (parsed.scheme not in ('http', 'https') or not parsed.hostname
                or parsed.username is not None or parsed.password is not None or parsed.fragment
                or '\\' in value or '#' in value or '?' in value or (not endpoint and parsed.path)):
            raise ValueError()
        host = parsed.hostname
        if ':' in host:
            if '%' in host:
                raise ValueError()
            host = f'[{ipaddress.IPv6Address(host)}]'
        elif re.fullmatch(r'[a-z0-9.-]+', host) is None:
            raise ValueError()
        port = parsed.port
        if port == 0:
            raise ValueError()
        if port is None:
            port = 443 if parsed.scheme == 'https' else 80
        return f'{parsed.scheme}://{host}:{port}'
    except ValueError:
        raise _invalid('Request origin is not a valid HTTP address') from None


def _validate_proxy(value):
    if type(value) is not str:
        raise _invalid('Request proxy requires a URL or explicit secret reference')
    scheme, separator, address = value.partition('://')
    if not separator or scheme.lower() not in ('http', 'https', 'socks4', 'socks5', 'socks5h'):
        raise _invalid('Request proxy uses an unsupported transport scheme')
    request_origin('http://' + address)


@dataclass(frozen=True)
class RateLimit:
    """Bound request starts in a finite period_s window; starts is the allowed count."""
    starts: int
    period_s: float

    def __post_init__(self):
        _integer(self.starts)
        _period(self.period_s)


@dataclass(frozen=True)
class QuotaLimit:
    """Declare finite concurrency, start rate, or both; at least one limit is required."""
    concurrency: int | None = None
    rate: RateLimit | None = None

    def __post_init__(self):
        if self.concurrency is None and self.rate is None:
            raise _invalid('Quota limit needs at least one finite dimension')
        if self.concurrency is not None:
            _integer(self.concurrency)
        if self.rate is not None:
            _typed(self.rate, RateLimit)


@dataclass(frozen=True)
class QuotaRule:
    """Apply a QuotaLimit to a named combination of account, egress, target, replica or pool identities."""
    selector: Mapping[str, str]
    limit: QuotaLimit

    def __post_init__(self):
        selector = _mapping(self.selector, 'Quota selector', _identifier, _identifier)
        if not selector or not selector.keys() <= _RESOURCE_KINDS:
            raise _invalid('Quota selector has no roles or an unknown role')
        object.__setattr__(self, 'selector', selector)
        _typed(self.limit, QuotaLimit)


@dataclass(frozen=True)
class RequestResourceDeclaration:
    """Declare one passive request account, egress, target, replica or pool.

    quota_identity identifies shared accounting; aliases do not create credit.
    limit optionally bounds concurrency/rate. origins constrain target or account
    destinations. Accounts may reference a Secret credential; egress declares a
    stable IP/entry identity and optional proxy. Replicas specify endpoint; pools
    list same-kind member names. Constructing this value performs no network I/O.
    """
    kind: str
    quota_identity: str
    limit: QuotaLimit | None = None
    credential_ref: Secret | None = None
    credential_header: str = 'Authorization'
    credential_prefix: str = 'Bearer '
    proxy: str | Secret | None = None
    endpoint: str | None = None
    origins: tuple[str, ...] = ()
    egress_identity_kind: str | None = None
    members: tuple[str, ...] = ()
    member_kind: str | None = None
    allowed_pairs: tuple[tuple[str, str], ...] | None = None

    def __post_init__(self):
        if type(self.kind) is not str or self.kind not in _RESOURCE_KINDS:
            raise _invalid('Unknown request resource kind')
        if self.limit is not None:
            _typed(self.limit, QuotaLimit)
        self._validate_egress()
        self._validate_account()
        origins = _tuple(self.origins, request_origin)
        if origins and self.kind not in ('account', 'target'):
            raise _invalid('Only account and target declarations accept origins')
        if (self.kind == 'target' or self.credential_ref is not None) and not origins:
            raise _invalid('Request target or credential requires explicit origins')
        object.__setattr__(self, 'origins', origins)
        if self.kind == 'replica':
            request_origin(self.endpoint, endpoint=True)
        elif self.endpoint is not None:
            raise _invalid('Only a service replica can declare an endpoint')
        self._validate_pool()

    def _validate_account(self):
        header, prefix = self.credential_header, self.credential_prefix
        if self.kind != 'account':
            if self.credential_ref is not None or header != 'Authorization' or prefix != 'Bearer ':
                raise _invalid('Only an account can declare credential fields')
            return
        if self.credential_ref is not None:
            _typed(self.credential_ref, Secret)
        if (type(header) is not str or re.fullmatch(r"[!#$%&'+*.^_0-9a-zA-Z|~\-]{1,128}", header) is None
                or header.lower() in _RESERVED_HEADERS or type(prefix) is not str or len(prefix) > 128
                or any(not 32 <= ord(c) <= 126 for c in prefix)):
            raise _invalid('Invalid or reserved request credential header')

    def _validate_egress(self):
        if self.kind != 'egress':
            _identifier(self.quota_identity)
            if self.proxy is not None or self.egress_identity_kind is not None:
                raise _invalid('Only an egress can declare a proxy or an egress identity kind')
            return
        if self.egress_identity_kind == 'ip':
            if type(self.quota_identity) is not str:
                raise _invalid('Egress IP identity is not a valid address')
            try:
                if '%' in self.quota_identity:
                    raise ValueError()
                address = ipaddress.ip_address(self.quota_identity)
                canonical = getattr(address, 'ipv4_mapped', None) or address
            except ValueError:
                raise _invalid('Egress IP identity is not a valid address') from None
            object.__setattr__(self, 'quota_identity', str(canonical))
        elif self.egress_identity_kind == 'entry':
            _identifier(self.quota_identity)
        else:
            raise _invalid('Egress must declare either a stable IP or an entry identity')
        if self.proxy is not None and type(self.proxy) is not Secret:
            _validate_proxy(self.proxy)

    def _validate_pool(self):
        members = _tuple(self.members, _identifier)
        object.__setattr__(self, 'members', members)
        if self.kind != 'pool':
            if members or self.member_kind is not None or self.allowed_pairs is not None:
                raise _invalid('Only a request pool can declare members or member pairs')
            return
        if not members or type(self.member_kind) is not str or self.member_kind not in _POOL_MEMBER_KINDS:
            raise _invalid('Request pool must specify nonempty same-kind members')
        if self.allowed_pairs is not None:
            if self.member_kind == 'replica':
                raise _invalid('A replica pool cannot configure account and egress pairs')
            object.__setattr__(self, 'allowed_pairs', _tuple(self.allowed_pairs, _pair))


def _finite_number(value):
    if type(value) not in (int, float, bool) or abs(value) > _MAX_NUMBER or not math.isfinite(value):
        raise _invalid('Request adaptive setting must be a bounded number or boolean')
    return value


@dataclass(frozen=True)
class RequestPolicyDeclaration:
    """Name allowed accounts, egresses, services, quota rules and adaptive settings.

    Bind this passive value in ExecutionConfig.request_policies and reference
    its key through request_policy. services name replica or replica-pool
    declarations. Only scope="run" is supported: workers share original run
    accounting, not an unlimited or cross-run quota service. namespace separates
    explicitly declared quota keys; adaptive limits cannot widen hard grants.
    """
    quotas: Mapping[str, QuotaRule] = field(default_factory=dict)
    accounts: tuple[str, ...] = ()
    egresses: tuple[str, ...] = ()
    services: tuple[str, ...] = ()
    allowed_pairs: tuple[tuple[str, str], ...] | None = None
    adaptive: Mapping[str, int | float | bool] | None = None
    scope: str = 'run'
    namespace: str = 'pipeline'

    def __post_init__(self):
        _identifier(self.namespace)
        if self.scope == 'shared':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Request quotas support only run authority')
        if self.scope != 'run':
            raise _invalid('Unknown request quota scope')
        for name in ('accounts', 'egresses', 'services'):
            object.__setattr__(self, name, _tuple(getattr(self, name), _identifier))
        if self.allowed_pairs is not None:
            object.__setattr__(self, 'allowed_pairs', _tuple(self.allowed_pairs, _pair))
        if self.adaptive is not None:
            object.__setattr__(self, 'adaptive', _mapping(self.adaptive, 'Request adaptive settings',
                                                         _identifier, _finite_number))
        object.__setattr__(self, 'quotas', _mapping(self.quotas, 'Request quota rules', _identifier,
                                                  lambda value: _typed(value, QuotaRule)))


def request_pool_membership(resources):
    """Build the exact pool index, including member aliases of the same resource."""
    canonical_pools = {}
    for pool_id, pool in resources.items():
        if pool.kind != 'pool':
            continue
        for member_id in pool.members:
            member = resources.get(member_id)
            if member is None or member.kind != pool.member_kind:
                raise _invalid('Request pool references an unknown or wrong-kind member')
            canonical_pools.setdefault((member.kind, member.quota_identity), set()).add(pool_id)
    return {name: tuple(sorted(related)) for name, item in resources.items()
            if (related := canonical_pools.get((item.kind, item.quota_identity)))}


@dataclass(frozen=True)
class RequestBindings:
    policies: Mapping[str, RequestPolicyDeclaration]
    resources: Mapping[str, RequestResourceDeclaration]
    member_pools: Mapping[str, tuple[str, ...]]

    def __post_init__(self):
        policies = _mapping(self.policies, 'Request policies', _identifier,
                            lambda value: _typed(value, RequestPolicyDeclaration))
        resources = _mapping(self.resources, 'Request resources', _identifier,
                             lambda value: _typed(value, RequestResourceDeclaration))
        index = _mapping(self.member_pools, 'Request pool index', _identifier,
                         lambda value: tuple(sorted(_tuple(value, _identifier))))
        if index != request_pool_membership(resources):
            raise _invalid('Request bindings omit or alter the exact member pool index')
        object.__setattr__(self, 'policies', policies)
        object.__setattr__(self, 'resources', resources)
        object.__setattr__(self, 'member_pools', index)


def project_request_bindings(bindings, policy_refs):
    """Project selectable resources and quota facts needed by this Worker."""
    from dataclasses import replace
    from .recovery_contract import identity

    declarations = bindings.resources
    targets = {name for name, item in declarations.items() if item.kind == 'target'}
    all_rules = {}
    for policy in bindings.policies.values():
        for rule in policy.quotas.values():
            canonical = tuple(sorted((role, declarations[name].quota_identity) for role, name in rule.selector.items()))
            all_rules[canonical] = rule.limit
    policies = {}
    selected = set()
    required = set(targets)
    assigned_rules = set()
    for ref in policy_refs:
        policy = bindings.policies[ref]
        declared = (*policy.accounts, *policy.egresses, *policy.services)
        senders = set()
        for name in declared:
            resource = declarations[name]
            senders.update(resource.members if resource.kind == 'pool' else (name,))
        selected.update(senders)
        actual = senders | targets
        actual.update(pool for name in tuple(actual) for pool in bindings.member_pools.get(name, ()))
        names = {(declarations[name].kind, declarations[name].quota_identity): name for name in sorted(actual)}
        rules = {}
        for canonical, limit in all_rules.items():
            if canonical not in assigned_rules and all(item in names for item in canonical):
                selector = {role: names[role, value] for role, value in canonical}
                rules[identity(['worker-request-rule', selector])] = QuotaRule(selector, limit)
                assigned_rules.add(canonical)
        policies[ref] = replace(policy, quotas=rules)
        required.update((*declared, *actual))
        required.update(name for pair in policy.allowed_pairs or () for name in pair)
    pending = list(required)
    while pending:
        name = pending.pop()
        resource = bindings.resources[name]
        linked = set((*resource.members, *bindings.member_pools.get(name, ())))
        linked.update(ref for pair in resource.allowed_pairs or () for ref in pair)
        pending.extend(linked - required)
        required.update(linked)
    resources = {}
    for name in sorted(required):
        resource = bindings.resources[name]
        if name not in selected and resource.kind in ('account', 'egress'):
            resource = replace(resource, credential_ref=None, proxy=None)
        resources[name] = resource
    return RequestBindings(policies, resources, request_pool_membership(resources))


@dataclass(frozen=True)
class RequestIdentity:
    policy_ref: str
    account: str | None
    egress: str | None
    target: str
    replica: str | None
    pools: tuple[str, ...] = ()

    def __post_init__(self):
        _identifier(self.policy_ref)
        for name in ('account', 'egress', 'replica'):
            value = getattr(self, name)
            if value is not None:
                _identifier(value)
        if type(self.target) is str and '://' in self.target:
            object.__setattr__(self, 'target', request_origin(self.target))
        else:
            _identifier(self.target)
        object.__setattr__(self, 'pools', tuple(sorted(_tuple(self.pools, _identifier))))


@dataclass(frozen=True)
class RequestSenderBinding:
    """An authenticated in-process projection, never a Worker-supplied payload."""

    run_id: str
    quota_epoch: int
    fence: str
    action_id: str
    sender_id: str
    holder: tuple[str, str]
    policy_refs: tuple[str, ...]
    work_id: str | None = None
    assignment_epoch: int | None = None
    scope_id: str | None = None

    def __post_init__(self):
        for name in ('run_id', 'fence', 'action_id', 'sender_id'):
            _identifier(getattr(self, name))
        _integer(self.quota_epoch)
        object.__setattr__(self, 'holder', _pair(self.holder))
        object.__setattr__(self, 'policy_refs', _tuple(self.policy_refs, _identifier))
        if (self.work_id is None) != (self.assignment_epoch is None):
            raise _invalid('Request sender work requires an identity and an assignment epoch')
        if self.work_id is not None:
            _identifier(self.work_id)
            _integer(self.assignment_epoch)
        if self.scope_id is not None:
            _identifier(self.scope_id)
            if self.work_id is None or len(self.work_id) != 64 or any(c not in '0123456789abcdef' for c in self.work_id):
                raise _invalid('Worker request sender scope requires an authenticated work identity')


@dataclass(frozen=True)
class QuotaGrant:
    grant_id: str
    quota_epoch: int
    holder: tuple[str, str]
    sender_id: str
    quota_key: str
    concurrency: int | None
    rate_shares: int | None
    period_s: float | None

    def __post_init__(self):
        request_operation_sequence(self.grant_id)
        _integer(self.quota_epoch)
        object.__setattr__(self, 'holder', _pair(self.holder))
        _identifier(self.sender_id)
        _identifier(self.quota_key)
        if self.concurrency is None and self.rate_shares is None:
            raise _invalid('Request grant has no quota')
        if self.concurrency is not None:
            _integer(self.concurrency)
        if (self.rate_shares is None) != (self.period_s is None):
            raise _invalid('Request rate grant requires both shares and period')
        if self.rate_shares is not None:
            _integer(self.rate_shares)
            _period(self.period_s)


@dataclass(frozen=True)
class ShareWait:
    reason: str
    retry_after_ms: int | None = None

    def __post_init__(self):
        if self.reason not in ('capacity', 'cooldown', 'progress_reservation'):
            raise _invalid('Unknown share waiting reason')
        if self.retry_after_ms is not None:
            _integer(self.retry_after_ms)


@dataclass(frozen=True)
class RequestShareWakeup:
    quota_epoch: int
    operation_id: str
    wait_id: str | None = None
    schema: str | None = None

    def __post_init__(self):
        _integer(self.quota_epoch)
        request_operation_sequence(self.operation_id)
        _wait_version(self.schema, self.wait_id, self.operation_id, 'wakeup')


def _wait_version(schema, wait_id, operation_id, kind):
    if schema is None and wait_id is None:
        return  # Original single-wait protocol, never inferred as a v2 wait.
    if schema != 'demiflow.request_share_' + kind + '.v2' or wait_id is None:
        raise _invalid('Unknown or incomplete request wait version')
    if request_operation_sequence(wait_id) > request_operation_sequence(operation_id):
        raise _invalid('A wait identity cannot follow its current operation')


def _positive(item):
    _integer(item)
    return item


@dataclass(frozen=True)
class RequestShareRequest:
    sender_id: str
    quota_epoch: int
    operation_id: str
    identity: RequestIdentity
    desired_concurrency: int | None
    desired_rate_shares: Mapping[str, int]
    wait_id: str | None = None
    schema: str | None = None

    def __post_init__(self):
        _identifier(self.sender_id)
        _integer(self.quota_epoch)
        request_operation_sequence(self.operation_id)
        _wait_version(self.schema, self.wait_id, self.operation_id, 'request')
        _typed(self.identity, RequestIdentity)
        if self.desired_concurrency is not None:
            _integer(self.desired_concurrency)
        object.__setattr__(self, 'desired_rate_shares', _mapping(self.desired_rate_shares,
                           'Request rate demand', _identifier, _positive))


@dataclass(frozen=True)
class RequestShareCancel:
    """Retire one original wait; this never returns active HTTP quota."""
    sender_id: str
    quota_epoch: int
    operation_id: str
    wait_id: str
    schema: str = 'demiflow.request_share_cancel.v2'

    def __post_init__(self):
        _identifier(self.sender_id)
        _integer(self.quota_epoch)
        _wait_version(self.schema, self.wait_id, self.operation_id, 'cancel')


@dataclass(frozen=True)
class RequestShareReturn:
    sender_id: str
    quota_epoch: int
    operation_id: str
    grant_id: str
    idle_concurrency: int
    return_rate: bool

    def __post_init__(self):
        _identifier(self.sender_id)
        _integer(self.quota_epoch)
        request_operation_sequence(self.operation_id)
        request_operation_sequence(self.grant_id)
        _integer(self.idle_concurrency, minimum=0)
        if type(self.return_rate) is not bool or not (self.idle_concurrency or self.return_rate):
            raise _invalid('Request return must release at least one actual quota dimension')


@dataclass(frozen=True)
class RequestShareReclaim:
    quota_epoch: int
    grant_id: str
    dimensions: tuple[str, ...]
    control_kind: str = 'request'

    def __post_init__(self):
        _integer(self.quota_epoch)
        request_operation_sequence(self.grant_id)
        dimensions = _tuple(self.dimensions, _identifier)
        if not dimensions or set(dimensions) - {'concurrency', 'rate'} or self.control_kind != 'request':
            raise _invalid('Invalid request share reclaim dimensions')
        object.__setattr__(self, 'dimensions', tuple(sorted(dimensions)))


class RequestAccess(Protocol):
    """Original current-work callbacks borrowed by the one physical sender.

    This port carries authentication scope, not a transferable credential.
    It has no wire or checkpoint representation.
    """

    def check_active(self) -> None: ...
    def acquire(self, command: RequestShareRequest) -> tuple[QuotaGrant, ...] | ShareWait: ...
    def release(self, command: RequestShareReturn) -> None: ...
    def cancel_wait(self, command: RequestShareCancel) -> None:
        """Cancel only this sender/work/epoch wait, retaining active grants."""
        ...


class RequestControl(Protocol):
    """Local admission backed by the existing run authority and physical sender.

    The route is the original identity plus its exact applicable quota map.
    Deadlines are process-local monotonic values; permits remain opaque tokens
    owned by that sender until the actual HTTP operation has closed.
    """

    async def wait_ready(self, access: RequestAccess,
                         route: tuple[RequestIdentity, Mapping[str, QuotaLimit]],
                         deadline: float) -> None: ...
    def try_start(self, access: RequestAccess,
                  route: tuple[RequestIdentity, Mapping[str, QuotaLimit]],
                  deadline: float) -> object | None: ...
    def local_closed(self, permit: object) -> None: ...
    def reclaim(self, notice: RequestShareReclaim) -> None: ...
    def attach(self, *, desired_concurrency: int = 1) -> None: ...
    async def detach(self) -> None: ...


def request_control_value(value):
    """Produce canonical plain values without resolving any credential reference."""
    if type(value) is Secret:
        return {'secret_env': value.env}
    if isinstance(value, Mapping):
        return {key: request_control_value(item) for key, item in value.items()}
    if type(value) is tuple:
        return [request_control_value(item) for item in value]
    if type(value) in (RequestIdentity, RequestShareRequest, RequestShareReturn, RequestShareCancel,
                       RequestShareWakeup, RequestShareReclaim, QuotaGrant,
                       ShareWait, RateLimit, QuotaLimit, QuotaRule, RequestResourceDeclaration,
                       RequestPolicyDeclaration, RequestBindings):
        return {part.name: request_control_value(getattr(value, part.name)) for part in fields(value)
                if not (type(value) in (RequestShareRequest, RequestShareWakeup)
                        and value.schema is None and part.name in ('schema', 'wait_id'))}
    if type(value) in (int, float, str, bool) or value is None:
        return value
    raise _invalid('Request control payload contains an unsupported value')


def _bounded_document(value, bounds):
    try:
        return document(value, maximum=bounds.max_control_bytes)
    except RecoveryContractError:
        raise DataflowError('BUDGET_EXCEEDED', 'Request control payload exceeds its envelope or value bounds') from None


def _fields(value, kind):
    expected = {part.name for part in fields(kind)}
    if kind in (RequestShareRequest, RequestShareWakeup) and isinstance(value, Mapping) and 'schema' not in value:
        expected -= {'schema', 'wait_id'}
    if not isinstance(value, Mapping) or value.keys() != expected:
        raise _invalid('Unknown or missing request share payload field')
    return dict(value)


def encode_request_share_payload(value, *, bounds):
    if type(value) not in (RequestShareRequest, RequestShareReturn, RequestShareCancel, RequestShareReclaim):
        raise _invalid('Unknown request share command')
    payload = request_control_value(value)
    _bounded_document(payload, bounds)
    return payload


def decode_request_share_payload(kind, payload, *, bounds):
    variants = {'request_share_request': RequestShareRequest, 'request_share_return': RequestShareReturn,
                'request_share_cancel': RequestShareCancel, 'share_reclaim': RequestShareReclaim}
    command = variants.get(kind) if type(kind) is str else None
    if command is None:
        raise _invalid('Unknown request share command')
    data = _fields(payload, command)
    if command is RequestShareRequest:
        if not isinstance(data['desired_rate_shares'], Mapping):
            raise _invalid('Request rate demand must be a mapping')
        if len(data['desired_rate_shares']) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Request rate share list exceeds the control bound')
        identity = _fields(data['identity'], RequestIdentity)
        if type(identity['pools']) not in (tuple, list):
            raise _invalid('Request pool list is not a list')
        if len(identity['pools']) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Request pool list exceeds the control bound')
        data['identity'] = RequestIdentity(**identity)
    value = command(**data)
    _bounded_document(request_control_value(value), bounds)
    return value


def check_request_bindings_bounds(bindings, bounds):
    _typed(bindings, RequestBindings)
    from .dataflow_codec import validate_dataflow_record
    validate_dataflow_record(bindings, type_name='RequestBindings', bounds=bounds)


def encode_request_share_reply(reply, *, bounds):
    """A wait or a sorted, complete tuple of grants for one authenticated sender."""
    if type(reply) is ShareWait:
        payload = request_control_value(reply)
    elif type(reply) is tuple and all(type(grant) is QuotaGrant for grant in reply):
        keys = tuple(grant.quota_key for grant in reply)
        if (keys != tuple(sorted(set(keys))) or len({grant.grant_id for grant in reply}) != len(reply)
                or len({(grant.quota_epoch, grant.holder, grant.sender_id) for grant in reply}) > 1):
            raise _invalid('Request share reply requires a canonical grant set for one sender')
        if len(reply) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Request quota reply has too many grants')
        payload = request_control_value(reply)
    else:
        raise _invalid('Unknown request share reply')
    _bounded_document(payload, bounds)
    return payload


def decode_request_share_reply(payload, *, bounds):
    if isinstance(payload, Mapping):
        reply = ShareWait(**_fields(payload, ShareWait))
    elif type(payload) in (list, tuple):
        if len(payload) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Request quota reply has too many grants')
        reply = tuple(QuotaGrant(**_fields(item, QuotaGrant)) for item in payload)
    else:
        raise _invalid('Unknown request share reply')
    encode_request_share_reply(reply, bounds=bounds)
    return reply


def decode_request_bindings(payload, *, bounds):
    """Validate the nested declarations stored under a versioned run identity."""
    raw = _fields(payload, RequestBindings)
    if any(not isinstance(raw[name], Mapping) for name in ('policies', 'resources', 'member_pools')):
        raise _invalid('Stored request bindings are not mappings')
    _bounded_document({name: dict(items) for name, items in raw.items()}, bounds)
    if len(raw['policies']) + len(raw['resources']) > bounds.max_nodes:
        raise DataflowError('BUDGET_EXCEEDED', 'Run request declarations exceed the control bound')

    def quota(value):
        data = _fields(value, QuotaLimit)
        if data['rate'] is not None:
            data['rate'] = RateLimit(**_fields(data['rate'], RateLimit))
        return QuotaLimit(**data)

    def secret(value):
        if not isinstance(value, Mapping) or value.keys() != {'secret_env'}:
            raise _invalid('Stored request credential is not a secret reference')
        try:
            return Secret(value['secret_env'])
        except ValueError:
            raise _invalid('Stored request credential has an invalid reference') from None

    def resource(value):
        data = _fields(value, RequestResourceDeclaration)
        if data['limit'] is not None:
            data['limit'] = quota(data['limit'])
        if data['credential_ref'] is not None:
            data['credential_ref'] = secret(data['credential_ref'])
        if isinstance(data['proxy'], Mapping):
            data['proxy'] = secret(data['proxy'])
        return RequestResourceDeclaration(**data)

    def rule(value):
        data = _fields(value, QuotaRule)
        data['limit'] = quota(data['limit'])
        return QuotaRule(**data)

    def policy(value):
        data = _fields(value, RequestPolicyDeclaration)
        if not isinstance(data['quotas'], Mapping):
            raise _invalid('Stored request quota rules are not a mapping')
        data['quotas'] = {name: rule(item) for name, item in data['quotas'].items()}
        return RequestPolicyDeclaration(**data)

    bindings = RequestBindings({name: policy(item) for name, item in raw['policies'].items()},
                               {name: resource(item) for name, item in raw['resources'].items()},
                               raw['member_pools'])
    check_request_bindings_bounds(bindings, bounds)
    return bindings


def request_policy_ref_set(value):
    """Freeze up to 32 explicit policy names for one authenticated occurrence.

    A single reference retains its original spelling. Multiple references must
    be unique and sorted; no run-global policy is inferred or automatically added.
    """
    refs = _tuple((value,) if type(value) is str else value, _identifier)
    if not refs or len(refs) > 32 or refs != tuple(sorted(refs)):
        raise _invalid('Request policy references must be a canonical nonempty set of at most 32')
    return refs


def sealed_request_policy_set(node):
    """Read the same bounded allowance from one verified kernel declaration."""
    configuration = node.kernel.configuration
    single, many = ('request_policy_ref' in configuration, 'request_policy_refs' in configuration)
    if single and many:
        raise _invalid('An occurrence cannot declare both single and multiple request policy references')
    if not single and not many:
        return ()
    return request_policy_ref_set(configuration['request_policy_ref' if single else 'request_policy_refs'])


def sealed_request_policy_refs(graph, occurrences):
    """Read only explicit references from the caller's authenticated graph."""
    owned = frozenset(occurrences)
    return {node.occurrence_id: refs for node in graph.nodes if node.occurrence_id in owned
            if (refs := sealed_request_policy_set(node))}


def worker_request_sender_id(*, run_id, quota_epoch, scope_id, allocation_id, boot_id):
    """A sender identifies the original birth in the original whole run scope."""
    return identity(['native-request-sender-v1', run_id, quota_epoch, scope_id, allocation_id, boot_id])


def encode_worker_request_share(command, *, occurrence_id, bounds, child_intent_id=None):
    if type(command) is RequestShareRequest:
        _identifier(occurrence_id)
    elif type(command) not in (RequestShareReturn, RequestShareCancel) or occurrence_id is not None:
        raise _invalid('Invalid occurrence for a Worker request share command')
    if child_intent_id is not None:
        _identifier(child_intent_id)
    payload = {'schema': 'demiflow.worker_request_share.v2', 'child_intent_id': child_intent_id,
               'occurrence_id': occurrence_id, 'command': encode_request_share_payload(command, bounds=bounds)}
    _bounded_document(payload, bounds)
    return payload


def decode_worker_request_share(kind, payload, *, bounds):
    if not isinstance(payload, Mapping):
        raise _invalid('Unknown or missing Worker request share field')
    legacy = payload.keys() == {'occurrence_id', 'command'}
    if not legacy and (payload.keys() != {'schema', 'child_intent_id', 'occurrence_id', 'command'}
                       or payload['schema'] != 'demiflow.worker_request_share.v2'):
        raise _invalid('Unknown or missing Worker request share field')
    command = decode_request_share_payload(kind, payload['command'], bounds=bounds)
    if type(command) not in (RequestShareRequest, RequestShareReturn, RequestShareCancel):
        raise _invalid('Unsupported Worker request share command')
    occurrence_id = payload['occurrence_id']
    child_intent_id = None if legacy else payload['child_intent_id']
    encode_worker_request_share(command, occurrence_id=occurrence_id, bounds=bounds, child_intent_id=child_intent_id)
    return child_intent_id, occurrence_id, command


def _worker_request_notice(binding, quota_epoch, kind):
    if type(binding) is not RequestSenderBinding or binding.scope_id is None or binding.work_id is None:
        raise _invalid('Worker request share notice needs its original work and scope')
    if quota_epoch != binding.quota_epoch:
        raise _invalid('Worker request share notice differs from original authority epoch')
    return {'kind': kind, 'sender_id': binding.sender_id, 'run_id': binding.run_id, 'fence': binding.fence,
            'scope_id': binding.scope_id, 'allocation_id': binding.holder[0], 'boot_id': binding.holder[1],
            'work_id': binding.work_id, 'assignment_epoch': binding.assignment_epoch}


def encode_worker_request_share_reclaim(binding, reclaim, *, bounds):
    if type(reclaim) is not RequestShareReclaim:
        raise _invalid('Expected a Worker request share reclaim')
    payload = _worker_request_notice(binding, reclaim.quota_epoch, 'share_reclaim')
    payload['reclaim'] = encode_request_share_payload(reclaim, bounds=bounds)
    _bounded_document(payload, bounds)
    return payload


_WORKER_REQUEST_NOTICE_IDENTITY = frozenset(('sender_id', 'run_id', 'fence', 'scope_id', 'allocation_id', 'boot_id', 'work_id'))


def _check_worker_request_notice(payload, *, kind, fields, bounds):
    if (not isinstance(payload, Mapping)
            or payload.keys() != _WORKER_REQUEST_NOTICE_IDENTITY | fields | {'kind', 'assignment_epoch'}
            or payload['kind'] != kind):
        raise _invalid('Unknown or missing Worker request share notice field')
    for name in _WORKER_REQUEST_NOTICE_IDENTITY:
        _identifier(payload[name])
    work_id = payload['work_id']
    if len(work_id) != 64 or any(c not in '0123456789abcdef' for c in work_id):
        raise _invalid('Worker request share notice requires an authenticated work identity')
    _integer(payload['assignment_epoch'])
    _bounded_document(dict(payload), bounds)


def decode_worker_request_share_reclaim(payload, *, bounds):
    _check_worker_request_notice(payload, kind='share_reclaim', fields={'reclaim'}, bounds=bounds)
    return decode_request_share_payload('share_reclaim', payload['reclaim'], bounds=bounds)


def encode_worker_request_share_wakeup(binding, wakeup, *, bounds):
    if type(wakeup) is not RequestShareWakeup:
        raise _invalid('Expected a Worker request share wakeup')
    payload = _worker_request_notice(binding, wakeup.quota_epoch, 'request_share_wakeup')
    payload.update(quota_epoch=wakeup.quota_epoch, operation_id=wakeup.operation_id)
    if wakeup.schema is not None:
        payload.update(schema=wakeup.schema, wait_id=wakeup.wait_id)
    _bounded_document(payload, bounds)
    return payload


def decode_worker_request_share_wakeup(payload, *, bounds):
    extra = {'schema', 'wait_id'} if isinstance(payload, Mapping) and 'schema' in payload else set()
    _check_worker_request_notice(payload, kind='request_share_wakeup', fields={'quota_epoch', 'operation_id'} | extra, bounds=bounds)
    return RequestShareWakeup(payload['quota_epoch'], payload['operation_id'], payload.get('wait_id'), payload.get('schema'))


def child_request_sender_id(*, run_id, quota_epoch, scope_id, allocation_id, boot_id, intent_id, birth):
    """Identify the actual physical child; work/epoch rebind never changes it."""
    from .worker_process import ChildProcessBirth, child_process_birth_digest
    for value in (run_id, scope_id, allocation_id, boot_id, intent_id):
        _identifier(value)
    _integer(quota_epoch)
    if (type(birth) is not ChildProcessBirth or
            (birth.run_id, birth.attempt, birth.scope_id, birth.allocation_id, birth.boot_id, birth.intent_id)
            != (run_id, quota_epoch, scope_id, allocation_id, boot_id, intent_id)):
        raise _invalid('Child sender differs from its original physical birth')
    return identity(['native-child-request-sender-v1', run_id, quota_epoch, scope_id,
                     allocation_id, boot_id, intent_id, child_process_birth_digest(birth)])
