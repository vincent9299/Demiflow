"""Canonical quota keys shared by the request sender and run authority."""

from types import MappingProxyType

from .dataflow_errors import DataflowError
from .recovery_contract import identity
from .request_shares import RequestBindings, RequestIdentity, request_origin


def _invalid(message):
    return DataflowError('INVALID_CONTRACT', message)


def _resource_identity(item):
    return item.kind, item.quota_identity


class RequestQuotaKeys:
    """Resolve applicable declarations from a frozen run configuration without I/O."""

    def __init__(self, run_id, bindings):
        if type(bindings) is not RequestBindings:
            raise _invalid('Request quota resolution requires frozen bindings')
        self.bindings = bindings
        self._run_id = run_id
        self._target_origins = {}
        limits = {}
        self._hard_keys = {}
        aliases = {}
        self._pool_pairs = {}
        for name, item in bindings.resources.items():
            canonical = _resource_identity(item)
            pool_members = ()
            pairs = None
            if item.kind == 'pool':
                pool_members = frozenset(self._resource(member, item.member_kind).quota_identity
                                         for member in item.members)
                pairs = self._pairs(item.allowed_pairs)
                if pairs is not None and any(
                        (account if item.member_kind == 'account' else egress) not in pool_members
                        for account, egress in pairs):
                    raise _invalid('Request pool pair does not refer to an actual pool member')
                self._pool_pairs[name] = pairs
            group = (item.limit, item.member_kind, pool_members, pairs, item.egress_identity_kind)
            if aliases.setdefault(canonical, group) != group:
                raise _invalid('Request resource aliases have conflicting limits or pool memberships')
            if item.limit is not None:
                key = identity([run_id, 'resource', *canonical])
                limits[key] = item.limit
                self._hard_keys[name] = key
            if item.kind == 'target':
                for origin in item.origins:
                    existing = self._target_origins.setdefault(origin, item.quota_identity)
                    if existing != item.quota_identity:
                        raise _invalid('One origin maps to conflicting request target identities')

        self._policy_members = {}
        self._policy_pairs = {}
        rules = {}
        for policy_id, policy in bindings.policies.items():
            members = {kind: self._members(entries, kind) for kind, entries in (
                ('account', policy.accounts), ('egress', policy.egresses), ('replica', policy.services))}
            self._policy_members[policy_id] = members
            pairs = self._pairs(policy.allowed_pairs)
            if pairs is not None:
                allowed_accounts = {self._resource(member, 'account').quota_identity for member in members['account']}
                allowed_egresses = {self._resource(member, 'egress').quota_identity for member in members['egress']}
                if any(account not in allowed_accounts or egress not in allowed_egresses for account, egress in pairs):
                    raise _invalid('Request policy pair is outside its selected accounts or egresses')
            self._policy_pairs[policy_id] = pairs
            allowed_pools = {pool for entries in members.values() for member in entries
                             for pool in bindings.member_pools.get(member, ())}
            for rule in policy.quotas.values():
                selectors = []
                for role, resource_id in rule.selector.items():
                    item = self._resource(resource_id, role)
                    if role in members and not any(
                            self._resource(selected, role).quota_identity == item.quota_identity
                            for selected in members[role]):
                        raise _invalid('Request quota selector is outside the policy resources')
                    if role == 'pool' and resource_id not in allowed_pools:
                        raise _invalid('Request pool quota is outside the policy resources')
                    selectors.append((role, item.quota_identity))
                normalized = tuple(sorted(selectors))
                if normalized in rules and rules[normalized] != rule.limit:
                    raise _invalid('Request quota aliases have conflicting limits')
                rules[normalized] = rule.limit
        self._rules = {}
        for selector, limit in rules.items():
            key = identity([run_id, 'rule', [list(item) for item in selector]])
            limits[key] = limit
            self._rules[selector] = key
        self.limits = MappingProxyType(limits)

    def _resource(self, resource_id, kind):
        item = self.bindings.resources.get(resource_id)
        if item is None or item.kind != kind:
            raise _invalid('Request identity uses an unknown or wrong-kind resource')
        return item

    def _pairs(self, pairs):
        if pairs is None:
            return None
        return frozenset((self._resource(account, 'account').quota_identity,
                          self._resource(egress, 'egress').quota_identity)
                         for account, egress in pairs)

    def _members(self, names, kind):
        items = set()
        for name in names:
            item = self.bindings.resources.get(name)
            if item is not None and item.kind == 'pool' and item.member_kind == kind:
                items.update(item.members)
            else:
                self._resource(name, kind)
                items.add(name)
        return frozenset(items)

    def _role_absent_at_target(self, role, members, target_origins):
        # A public cross-origin download has no model account/service only if
        # every original candidate proves it is inapplicable. Empty account
        # origins are unknown, never evidence authorizing an absent identity.
        if role not in {'account', 'replica'}:
            return False
        for name in members:
            item = self._resource(name, role)
            origins = item.origins if role == 'account' else (request_origin(item.endpoint, endpoint=True),)
            if not origins or set(origins).intersection(target_origins):
                return False
        return True

    def matching(self, request):
        if type(request) is not RequestIdentity or request.policy_ref not in self._policy_members:
            raise _invalid('Request identity has no declared request policy')
        target_origins = ()
        target_name = None
        if '://' in request.target:
            if request.target in self._target_origins:
                raise _invalid('Request identity must name its declared target')
            target_origins = (request.target,)
        else:
            target = self._resource(request.target, 'target')
            target_name = request.target
            target_origins = target.origins
        selected = {'account': request.account, 'egress': request.egress, 'replica': request.replica}
        members = self._policy_members[request.policy_ref]
        for role, resource_id in selected.items():
            if (resource_id is not None and resource_id not in members[role]
                    or resource_id is None and members[role]
                    and not self._role_absent_at_target(role, members[role], target_origins)):
                raise _invalid('Request identity is outside the policy member selection')
        selected = {role: resource_id for role, resource_id in selected.items() if resource_id is not None}
        if target_name is not None:
            selected['target'] = target_name
        if request.replica is not None:
            replica_origin = request_origin(self._resource(request.replica, 'replica').endpoint, endpoint=True)
            if replica_origin not in target_origins:
                raise _invalid('Request target does not cover the actual service replica endpoint')

        pools = {pool for resource_id in selected.values()
                 for pool in self.bindings.member_pools.get(resource_id, ())}
        if pools != set(request.pools):
            raise _invalid('Request identity omits or adds an applicable pool')
        pair = tuple(self._resource(selected[role], role).quota_identity
                     if role in selected else None for role in ('account', 'egress'))
        constraints = (self._policy_pairs[request.policy_ref], *(self._pool_pairs[pool] for pool in pools))
        if any(allowed is not None and pair not in allowed for allowed in constraints):
            raise _invalid('Request account and egress pairing is not permitted')

        resources = set(selected.values()) | pools
        canonical = {_resource_identity(self.bindings.resources[resource_id]) for resource_id in resources}
        keys = {self._hard_keys[name] for name in resources if name in self._hard_keys}
        keys.update(key for selector, key in self._rules.items() if all(role in canonical for role in selector))
        return {key: self.limits[key] for key in sorted(keys)}
