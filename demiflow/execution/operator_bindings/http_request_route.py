"""Match the actual domain HTTP route to its original declared request shares."""
from urllib.parse import urlsplit

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import RequestIdentity, request_origin
from demiflow.secrets import resolve


def _unsupported(message):
    return DataflowError('UNSUPPORTED_CAPABILITY', message)


class HttpRequestRoute:
    def __init__(self, control, access, policy_ref, *, keys, adaptive=False, select_resources=True):
        self.control, self.access, self.policy_ref = control, access, policy_ref
        self.keys = keys
        self.select_resources = select_resources
        self.resources = keys.bindings.resources
        self.policy = keys.bindings.policies.get(policy_ref)
        if self.policy is None:
            raise DataflowError('FENCED', 'HTTP has no original request policy')
        if self.policy.adaptive and not adaptive:
            raise _unsupported('HTTP has no declared adaptive request controller')
        self.accounts = self._expand(self.policy.accounts)
        self.egresses = self._expand(self.policy.egresses)
        self.replicas = self._expand(self.policy.services)
        self.credentials = {}
        for name in self.accounts:
            account = self.resources[name]
            if account.credential_ref is None:
                raise _unsupported('HTTP account requires a verifiable HTTP credential')
            secret = account.credential_ref.resolve()
            if type(secret) is not str or len(secret) > 4096 - len(account.credential_prefix):
                raise DataflowError('INVALID_CONTRACT', 'Resolved HTTP credential exceeds its bound')
            value = account.credential_prefix + secret
            if len(value) > 4096 or any(not 32 <= ord(c) <= 126 for c in value):
                raise DataflowError('INVALID_CONTRACT', 'Invalid resolved HTTP account credential')
            self.credentials[name] = (account.credential_header.lower(), value)
        self.proxies = {}
        for name in self.egresses:
            egress = self.resources[name]
            if egress.egress_identity_kind != 'entry':
                raise _unsupported('HTTP has no independent physical egress IP proof')
            proxy = resolve(egress.proxy) if egress.proxy is not None else None
            if proxy is not None and (type(proxy) is not str or len(proxy) > 8192 or not proxy.isascii()):
                raise DataflowError('INVALID_CONTRACT', 'Resolved HTTP proxy exceeds its bound')
            self.proxies[name] = proxy
        self.credential_headers = tuple(sorted({header for header, _ in self.credentials.values()}))

    def _expand(self, names):
        return tuple(sorted({member for name in names for member in (
            self.resources[name].members if self.resources[name].kind == 'pool' else (name,))}))

    def for_request(self, request, *, resource_id=None):
        origin = request_origin(request['origin'])
        path = request['path']
        if type(path) is not str or not path.startswith('/') or len(path) > 8192:
            raise DataflowError('INVALID_CONTRACT', 'HTTP path is not bounded')
        credentials = request['credentials']
        if (type(credentials) is not dict or len(credentials) > 16
                or any(type(k) is not str or type(v) is not str or len(k) > 128 or len(v) > 4096
                       for k, v in credentials.items())):
            raise DataflowError('INVALID_CONTRACT', 'HTTP credential projection is not bounded')
        if request['other_auth'] or request['interface'] is not None:
            raise _unsupported('HTTP request has an undeclared credential or physical egress')
        eligible = [name for name in self.accounts if origin in self.resources[name].origins]
        matches = [name for name in eligible if credentials == dict([self.credentials[name]])]
        account = None
        if credentials:
            if len(matches) != 1:
                raise _unsupported('Actual HTTP credentials have no unambiguous declared account')
            account = matches[0]
        elif self.accounts and (self.select_resources or eligible):
            if not self.select_resources:
                raise _unsupported('Actual HTTP request lacks the declared account credential')
            if len(eligible) != 1:
                raise _unsupported('HTTP origin has no unambiguous declared account')
            account = eligible[0]
        actual_proxy = request['proxy']
        egress = None
        if self.egresses:
            matching = [name for name in self.egresses if self.proxies[name] == actual_proxy]
            if len(matching) == 1:
                egress = matching[0]
            elif self.select_resources and actual_proxy is None and len(self.egresses) == 1:
                egress = self.egresses[0]
            else:
                raise _unsupported('Actual HTTP egress has no unambiguous declared entry')
        elif actual_proxy is not None:
            raise _unsupported('HTTP cannot use an undeclared proxy egress')
        replicas = [name for name in self.replicas if self._endpoint(self.resources[name].endpoint, origin, path)]
        if resource_id is not None:
            if resource_id not in replicas:
                raise _unsupported('Selected service identity differs from its declared endpoint')
            replicas = [resource_id]
        if self.replicas and len(replicas) != 1:
            relevant = any(request_origin(self.resources[name].endpoint, endpoint=True) == origin for name in self.replicas)
            if self.select_resources or relevant or replicas:
                raise _unsupported('HTTP origin has no unambiguous declared service replica')
        replica = replicas[0] if replicas else None
        targets = sorted(name for name, item in self.resources.items()
                         if item.kind == 'target' and origin in item.origins)
        selected = (account, egress, replica, *targets[:1])
        pools = {pool for name in selected if name is not None
                 for pool in self.keys.bindings.member_pools.get(name, ())}
        identity = RequestIdentity(self.policy_ref, account, egress, targets[0] if targets else origin,
                                   replica, tuple(sorted(pools)))
        grant = {'credentials': dict([self.credentials[account]]) if account is not None else {},
                 'proxy': self.proxies[egress] if egress is not None else None}
        limits = self.keys.matching(identity)
        if limits and self.control is None:
            raise DataflowError('FENCED', 'Quota-limited HTTP requires its original request controller')
        return (identity, limits), grant

    @staticmethod
    def _endpoint(endpoint, origin, path):
        prefix = urlsplit(endpoint).path.rstrip('/')
        return request_origin(endpoint, endpoint=True) == origin and (
            not prefix or path == prefix or path.startswith(prefix + '/'))
