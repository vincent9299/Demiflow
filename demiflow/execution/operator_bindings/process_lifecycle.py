"""Passive inventory of the children owned by the original operator adapters.

This describes managed ProcessPort members only, not arbitrary user subprocesses
or process RSS. It is sealed by04 and consumed by08 before allocating an owner.
"""
from collections.abc import Mapping
from types import MappingProxyType

from demiflow.execution.contracts.dataflow_errors import DataflowError


def freeze_requirements(value, *, bounds):
    """Validate and freeze bounded count/IPC/inherited-FD declarations."""
    if value is None:
        return None
    if not isinstance(value, (tuple, list)) or len(value) > bounds.max_pending_events:
        raise DataflowError('INVALID_CONTRACT', 'Invalid operator process lifecycle declaration')
    result = []
    for member in value:
        if (not isinstance(member, Mapping) or set(member) != {'count', 'ipc_limit', 'inherited_files'}
                or any(type(v) is not int or not 0 <= v < 2**63 for v in member.values())
                or not member['count'] or not member['ipc_limit']
                or member['inherited_files'] > bounds.max_open_files):
            raise DataflowError('INVALID_CONTRACT', 'Invalid operator child inventory')
        result.append(MappingProxyType(dict(member)))
    if sum(item['count'] for item in result) > bounds.max_pending_events:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator child inventory exceeds original event bound')
    return tuple(result)


def search_requirements(config, *, protocol_limit):
    """Same finite child count and pipe size used by NativeSearchSession."""
    browser = any(source.get('backend') == 'browser' for source in config.source_configs())
    return (dict(count=config.workers * (2 if browser else 1),
                 ipc_limit=search_ipc_limit(config, protocol_limit=protocol_limit), inherited_files=0),)


def search_ipc_limit(config, *, protocol_limit):
    """Bound both original sender and isolated renderer pipes identically."""
    return min(config.max_bytes * 16 + 1024 * 1024, protocol_limit)


def managed_http_requirements():
    """One08 legacy log pipe plus at most two original port-lock descriptors.

    WorkerHTTPOwner projects GPU custody onto08's grant, so the service itself
    only locks the port in its declared and shared coordination directories.
    """
    return (dict(count=1, ipc_limit=65536, inherited_files=2),)


def declaration_requirements(declaration, *, bounds):
    """Describe a cold platform factory without constructing business objects.

    Unrecognized factories get no new managed-child capability. bind_work only
    hands ProcessPort to NativeSearchCall and the managed model service owners.
    This zero does not prove that arbitrary business code has no OS processes.
    """
    if declaration is None:
        return ()
    from sys import modules
    search = modules.get('demiflow.execution.operator_bindings.dataflow_search')
    from .dataflow_model_factory import PromptFactory, RoutedPromptFactory, EmbeddingFactory
    target, args = declaration.target, declaration.constructor_args
    if search is not None and target is search.NativeSearchCall:
        return freeze_requirements(search_requirements(args[0].session.search_config,
            protocol_limit=bounds.max_batch_bytes), bounds=bounds)
    if target is PromptFactory:
        operation, settings = args
        model = operation.config.prompt_definitions[operation.prompt_name].model
        if model.transport in {'codex_exec', 'codex_agent', 'cli'}:
            return None
        return freeze_requirements(managed_http_requirements() if settings.get('service') is not None else (), bounds=bounds)
    if target is EmbeddingFactory:
        return freeze_requirements(managed_http_requirements() if args[0].get('service') is not None else (), bounds=bounds)
    if target is RoutedPromptFactory:
        members = []
        for child in args[0].values():
            value = declaration_requirements(child, bounds=bounds)
            if value is None:
                return None
            members.extend(value)
        return freeze_requirements(members, bounds=bounds)
    return ()
