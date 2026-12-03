"""The shared quota identity of the download's actual HTTP route."""

from urllib.parse import urlsplit

from demiflow.collect.raw_contract import origin as http_origin
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import RequestIdentity, request_origin
from demiflow.secrets import Secret, resolve


def _unsupported(message):
    return DataflowError('UNSUPPORTED_CAPABILITY', message)


class RequestRoute:
    """Derive the share identity and actual HTTP credential from the same route."""

    def __init__(self, control, access, policy_ref, fetch, *, keys):
        self.control, self.access, self.policy_ref = control, access, policy_ref
        self.keys = keys
        resources = keys.bindings.resources
        policy = keys.bindings.policies.get(policy_ref)
        if policy is None:
            raise DataflowError('FENCED', 'Fetch has no authorized request policy declaration')
        if fetch.http.proxy is not None or fetch.cos:
            raise _unsupported('Shared fetch requires HTTP and its declared request egress')
        if policy.adaptive:
            raise _unsupported('Shared fetch does not implement adaptive sender controls')
        self.account = self._singleton(resources, policy.accounts, 'account')
        self.egress = self._singleton(resources, policy.egresses, 'egress')
        self.replicas = self._expand(resources, policy.services)
        account = resources[self.account] if self.account else None
        egress = resources[self.egress] if self.egress else None
        if egress is not None and egress.egress_identity_kind != 'entry':
            raise _unsupported('Fetch does not have a physical IP egress proof')
        self.proxy = resolve(egress.proxy) if egress else None
        self.credential_origin = account.origins if account else ()
        self.auth = None
        if account is not None:
            if account.credential_ref is None:
                raise _unsupported('Fetch account must bind a verifiable HTTP credential')
            header = account.credential_header.lower()
            if any(name in {header, 'authorization', 'cookie', 'proxy-authorization'}
                   or type(value) is Secret for name, value in fetch.http.headers.items()):
                raise _unsupported('Shared fetch binds credentials through its declared account')
            value = account.credential_prefix + account.credential_ref.resolve()
            if len(value) > 4096 or any(not 32 <= ord(c) <= 126 for c in value):
                raise DataflowError('INVALID_CONTRACT', 'Invalid resolved request account credential')
            self.auth = header, value
        elif any(name in {'authorization', 'cookie', 'proxy-authorization'} or type(value) is Secret
                 for name, value in fetch.http.headers.items()):
            raise _unsupported('Shared fetch cannot use undeclared HTTP credentials')

    @staticmethod
    def _expand(resources, names):
        return tuple(sorted({member for name in names for member in (
            resources[name].members if resources[name].kind == 'pool' else (name,))}))

    @classmethod
    def _singleton(cls, resources, names, kind):
        selected = cls._expand(resources, names)
        if len(selected) > 1:
            raise _unsupported(f'Shared fetch requires one unambiguous {kind}')
        return selected[0] if selected else None

    def for_request(self, request):
        url = str(request.url)
        origin = request_origin(http_origin(url))
        path = urlsplit(url).path
        resources = self.keys.bindings.resources
        if self.auth is not None:
            if origin not in self.credential_origin:
                raise _unsupported('Actual request origin is outside its declared account')
            name, value = self.auth
            request.headers[name] = value
        replicas = [name for name in self.replicas
                    if self._matches_endpoint(resources[name].endpoint, origin, path)]
        if self.replicas and len(replicas) != 1:
            raise _unsupported('Actual request origin has no unambiguous declared service replica')
        replica = replicas[0] if replicas else None
        targets = sorted(name for name, item in resources.items() if item.kind == 'target' and origin in item.origins)
        selected = (self.account, self.egress, replica, *targets[:1])
        pools = {pool for name in selected if name is not None
                 for pool in self.keys.bindings.member_pools.get(name, ())}
        identity = RequestIdentity(self.policy_ref, self.account, self.egress,
                                   targets[0] if targets else origin, replica, tuple(sorted(pools)))
        limits = self.keys.matching(identity)
        if limits and self.control is None:
            raise DataflowError('FENCED', 'Quota-limited fetch requires its original request controller')
        return identity, limits

    @staticmethod
    def _matches_endpoint(endpoint, origin, path):
        prefix = urlsplit(endpoint).path.rstrip('/')
        return (request_origin(endpoint, endpoint=True) == origin
                and (not prefix or path == prefix or path.startswith(prefix + '/')))
