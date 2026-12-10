"""Original shared semantic owner plus bounded per-occurrence cache state.

This adapter belongs to the original SharedActor lifecycle. It neither invokes
business rows nor persists anything; the final state owner contributes one image
through the same Worker checkpoint path.
"""
from __future__ import annotations

import inspect
from collections.abc import Mapping

from demiflow.data.result_cache import CacheCall
from demiflow.execution.compiler_support.operator_policy import callback_state_owner, callback_state_policy
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts import state_codec

_SCHEMA = 'demiflow.shared_operator_state.v1'


def _error(message):
    return DataflowError('INCOMPATIBLE_HISTORY', message)


class SharedCacheState:
    """One original shared owner image, with sealed member roles and cache frontiers.

    Every member binds its actual worker instance before capture or restoration.
    The last original state owner publishes this image under max_state_bytes;
    no callback, cache frontier or predicate creates an independent authority.
    """
    def __init__(self, binding, programs):
        from .dataflow_model_factory import operator_owner_facts
        self.binding = binding
        self.programs = {occ: programs[occ] for occ in binding['members']}
        self.owner = operator_owner_facts(self.programs[binding['owner']].value)[0]
        self.instances = {}
        self.ports = {}
        self.maximum = None

    def bind(self, occurrence, instance, *, services, state_binding):
        """Retain the actual platform wrapper, without copying its semantic fn."""
        if occurrence not in self.programs or occurrence in self.instances:
            raise DataflowError('INVALID_CONTRACT', 'Shared state member is absent or duplicated')
        owner = callback_state_owner(instance.fn) if isinstance(instance, CacheCall) else instance
        if owner is not self.owner:
            raise DataflowError('CORRUPT_ARTIFACT', 'Shared adapter lost the original semantic owner')
        self.instances[occurrence] = instance
        self.ports[occurrence] = state_binding
        maximum = services.bounds.max_state_bytes
        self.maximum = maximum if self.maximum is None else min(self.maximum, maximum)
        return owner

    def _layout(self):
        if self.instances.keys() != self.programs.keys():
            raise DataflowError('CAPACITY_PENDING', 'Shared state awaits every original member binding')
        members = tuple(self.binding['members'])
        first = self.ports[members[0]]
        owners = {'semantic': (self.owner, first)}
        identities = {id(self.owner): 'semantic'}
        bindings = {}
        restriction = None
        for occurrence in members:
            instance, port = self.instances[occurrence], self.ports[occurrence]
            entry = {'program_digest': self.programs[occurrence].digest, 'cache': None}
            if isinstance(instance, CacheCall):
                restriction = instance.validate_runtime_state(port.parallelism) or restriction
                roles = {'fn': 'semantic'}
                for name in ('when', 'cache_when'):
                    value = getattr(instance, name)
                    if value is None:
                        roles[name] = None
                        continue
                    owner, mode, reason = callback_state_policy(value)
                    if mode in ('unsupported', 'nonrecoverable'):
                        restriction = reason or 'Shared predicate has no recovery adapter'
                    # A partial function owns its explicit binding slots; actor
                    # methods instead refer to the same actual semantic object.
                    actual = value if inspect.isfunction(owner) else owner
                    key = identities.get(id(actual))
                    if key is None:
                        key = occurrence + ':' + name
                        identities[id(actual)] = key
                        owners[key] = (value, port)
                    roles[name] = key
                entry['cache'] = {'roles': roles, 'owner': getattr(instance, '_cache_owner', None)}
            bindings[occurrence] = entry
        # Different function wrappers cannot independently restore a shared
        # mutable cell/list. Exact repeated callbacks above have one owner.
        from demiflow.execution.compiler_support.operator_policy import _resident_slots
        cells, mutable = {}, {}
        for key, (value, _port) in owners.items():
            _owner, mode, reason = callback_state_policy(value)
            if mode in ('unsupported', 'nonrecoverable'):
                restriction = reason or 'Shared owner has no recovery adapter'
            if mode != 'function_slots_v1':
                continue
            slots, refs, _reason = _resident_slots(value)
            for kind, owner, _field in refs.values():
                if kind == 'cell':
                    previous = cells.setdefault(id(owner), key)
                    if previous != key:
                        restriction = 'Shared predicates alias an owned function cell; use one state adapter'
            pending = list(slots.values())
            while pending:
                value = pending.pop()
                if type(value) in (list, dict):
                    previous = mutable.setdefault(id(value), key)
                    if previous != key:
                        restriction = 'Shared predicates alias mutable state; use one state adapter'
                    pending.extend(value.values() if type(value) is dict else value)
        return bindings, owners, restriction

    async def snapshot(self):
        bindings, owners, restriction = self._layout()
        if restriction is not None:
            return {'mode': 'nonrecoverable', 'reason': restriction}
        images = {}
        for key, (value, port) in owners.items():
            owner, mode, _reason = callback_state_policy(value)
            if mode == 'none':
                image = None
            elif mode == 'function_slots_v1':
                image = port.snapshot_function(value, max_bytes=self.maximum)
            elif mode == 'auto_json':
                image = {'mode': mode, 'value': port.snapshot_instance(owner, max_bytes=self.maximum)}
            elif mode == 'hooks':
                raw = owner.snapshot_state()
                image = {'mode': mode, 'value': await raw if inspect.isawaitable(raw) else raw}
            else:
                raise _error('Unknown shared callback state mode')
            images[key] = image
            # Admit each addition against the original whole-image limit. Each
            # owner's helper also retains its original individual hard bound.
            state_codec.dumps(images, max_bytes=self.maximum)
        frontiers = {}
        for occurrence, instance in self.instances.items():
            if isinstance(instance, CacheCall):
                instance._check_generation()
                frontiers[occurrence] = {'owner': instance._cache_owner,
                                        'generation': instance._cache_generation}
        value = {'schema': _SCHEMA, 'owner': self.binding['owner'],
                 'members': list(self.binding['members']), 'state_owner': self.binding['state_owner'],
                 'bindings': bindings, 'owners': images, 'frontiers': frontiers}
        result = {'mode': 'hooks', 'value': value}
        state_codec.dumps(result, max_bytes=self.maximum)
        for occurrence in frontiers:
            self.instances[occurrence]._cache_generation += 1
        return result

    async def restore(self, state):
        bindings, owners, restriction = self._layout()
        if restriction is not None or state.get('mode') == 'nonrecoverable':
            raise _error('Shared callback is attempt_only: ' + str(restriction or state.get('reason')))
        if set(state) != {'mode', 'value'} or state['mode'] != 'hooks':
            raise _error('Shared adapter image mode differs')
        value = state['value']
        if (not isinstance(value, Mapping) or set(value) != {
                'schema', 'owner', 'members', 'state_owner', 'bindings', 'owners', 'frontiers'}
                or value['schema'] != _SCHEMA or value['owner'] != self.binding['owner']
                or tuple(value['members']) != tuple(self.binding['members'])
                or value['state_owner'] != self.binding['state_owner']
                or value['bindings'] != bindings or not isinstance(value['owners'], Mapping)
                or value['owners'].keys() != owners.keys()):
            raise _error('Shared state membership, identity or predicate aliases differ')
        expected = {occ for occ, instance in self.instances.items() if isinstance(instance, CacheCall)}
        frontiers = value['frontiers']
        if not isinstance(frontiers, Mapping) or frontiers.keys() != expected:
            raise _error('Shared cache frontier membership differs')
        for occurrence, frontier in frontiers.items():
            if (not isinstance(frontier, Mapping) or set(frontier) != {'owner', 'generation'}
                    or frontier['owner'] != self.instances[occurrence]._cache_owner
                    or type(frontier['generation']) is not int
                    or not 1 <= frontier['generation'] < 2**63 - 1):
                raise _error('Shared cache frontier identity or generation differs')
        for key, (callback, _port) in owners.items():
            _owner, mode, _reason = callback_state_policy(callback)
            image = value['owners'][key]
            if ((mode == 'none') != (image is None)
                    or image is not None and (not isinstance(image, Mapping) or image.get('mode') != mode)):
                raise _error('Shared callback adapter mode differs')
        state_codec.dumps(state, max_bytes=self.maximum)
        # All membership, identity and frontier checks precede any user restore.
        # owners is keyed by stable sealed role references, never dictionary order.
        for key, (callback, port) in owners.items():
            image = value['owners'][key]
            if image is None:
                continue
            owner = callback_state_owner(callback)
            if image['mode'] == 'function_slots_v1':
                port.restore_function(callback, image, max_bytes=self.maximum)
            elif image['mode'] == 'auto_json':
                port.restore_instance(owner, image['value'], max_bytes=self.maximum)
            elif image['mode'] == 'hooks':
                restored = owner.restore_state(image['value'])
                if inspect.isawaitable(restored):
                    await restored
        for occurrence, frontier in frontiers.items():
            instance = self.instances[occurrence]
            instance._cache_restored_generation = frontier['generation']
            instance._cache_generation = frontier['generation'] + 1
