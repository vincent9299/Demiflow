"""Frozen job-level configuration for one RunContext and its normal actions."""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
import os
from types import MappingProxyType
from typing import Any, Literal

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identifier
from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
from demiflow.execution.contracts.request_shares import (
    RequestBindings, RequestPolicyDeclaration, RequestResourceDeclaration,
    check_request_bindings_bounds, decode_request_bindings, request_control_value, request_pool_membership,
)
from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS, parse_native_resources
from demiflow.planning.policy import parse_platform_planning_policy

_SCHEMA = 'demiflow.execution-config.v1'
_DEPLOYMENT_SCHEMA = 'demiflow.execution-config.deployment.v1'
_DEPLOYMENT_ONLY = frozenset(('diagnostics', 'diagnostics_root', 'diagnostic_buffer_bytes', 'exchange_shared_min_bytes'))
_DURABLE_FIELDS = frozenset(('schema', 'worker_host_ref', 'workers', 'partitions', 'worker_mode', 'batch_rows',
                             'memory_bytes', 'native_resources', 'resource_root', 'block_size', 'planning',
                             'node_groups', 'requests'))
from demiflow.execution.contracts.diagnostics import diagnostic_selection as _diagnostic_selection


def host_native_limits(limits):
    """Native query's unchanged slice of the already admitted host ceilings."""
    return dict(memory_bytes=limits['memory_bytes'], max_rss_bytes=limits['max_rss_bytes'] // 2,
                max_scratch_bytes=limits['max_scratch_bytes'], max_row_bytes=limits['max_row_bytes'],
                batch_rows=limits['batch_rows'], threads=2, partitions=1,
                timeout_s=min(3600, limits['timeout_s']), admission_timeout_s=limits['admission_timeout_s'])


def _positive(name, value):
    if type(value) is not int:
        raise TypeError(f'{name} must be an integer')
    if not 1 <= value < 2**63:
        raise ValueError(f'{name} must be positive and within signed 64-bit range')


def _name(value, *, field_name):
    try:
        return identifier(value)
    except RecoveryContractError:
        raise ValueError(f'{field_name} must be a bounded identifier') from None


def _path(name, value):
    if value is None:
        return None
    if not isinstance(value, (str, Path)):
        raise TypeError(f'{name} must be a path')
    if not str(value) or '\x00' in str(value):
        raise ValueError(f'{name} must be a nonempty path')
    # Normalize the declaration without inspecting symlinks or the host.
    # Actual path access remains with the original resource/host owner.
    path = Path(os.path.abspath(value))
    if len(str(path).encode('utf-8')) > 4096:
        raise ValueError(f'{name} exceeds the path byte bound')
    return path


def _freeze_mapping(value):
    return MappingProxyType({key: _freeze_mapping(item) if isinstance(item, Mapping) else item
                             for key, item in value.items()})


def _plain_mapping(value):
    return {key: _plain_mapping(item) if isinstance(item, Mapping) else item for key, item in value.items()}


@dataclass(frozen=True)
class ExecutionConfig:
    """Frozen deployment and resource settings for ``Dataset.run(execution=...)``.

    ``workers`` and ``partitions`` bound physical workers and logical partitions;
    ``worker_mode`` selects the local carrier, while ``worker_host_ref`` selects
    an admitted deployment. ``batch_rows`` and ``block_size`` control distinct
    call/source batches. ``memory_bytes`` and ``native_resources`` may tighten
    the run's existing ceiling, never enlarge its grant.

    ``resource_root`` resolves declared local resources; ``diagnostics_root``
    places optional diagnostics. ``planning`` uses the same platform policy as
    managed execution. ``node_groups`` and named request policies/resources are
    passive declarations consumed by the original work/request authorities.
    Diagnostics and their buffer are off by default. The shared-exchange byte
    threshold affects transport selection without changing recovery identity.

    Construction freezes bounded values without opening sources, creating
    directories or starting workers. Resume checks the stored compute settings;
    only diagnostic selection/placement and the shared threshold may change.
    """

    worker_host_ref: str | None = None
    workers: int | None = None
    partitions: int | None = None
    worker_mode: Literal['process', 'thread'] | None = None
    batch_rows: int | None = None
    memory_bytes: int | None = None
    native_resources: Mapping[str, int | float] | tuple[tuple[str, int | float], ...] | None = None
    resource_root: str | Path | None = None
    diagnostics_root: str | Path | None = None
    block_size: int = 256
    exchange_shared_min_bytes: int = 1 << 20
    diagnostics: tuple[tuple[str, float], ...] = ()
    diagnostic_buffer_bytes: int = 0
    planning: Mapping[str, Any] | None = None
    node_groups: Mapping[str, int] = field(default_factory=dict)
    request_policies: Mapping[str, RequestPolicyDeclaration] = field(default_factory=dict)
    request_resources: Mapping[str, RequestResourceDeclaration] = field(default_factory=dict)
    _request_bindings: RequestBindings = field(init=False, repr=False, compare=False)
    _has_request_quotas: bool = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        for name in ('workers', 'partitions', 'batch_rows', 'memory_bytes'):
            if (value := getattr(self, name)) is not None:
                _positive(name, value)
        _positive('block_size', self.block_size)
        _positive('exchange_shared_min_bytes', self.exchange_shared_min_bytes)
        if self.worker_host_ref is not None:
            _name(self.worker_host_ref, field_name='worker_host_ref')
        if self.worker_mode is not None and self.worker_mode not in ('process', 'thread'):
            raise ValueError('worker_mode must be process or thread')
        # A versioned reference can select an installed local deployment too.
        # Its carrier is checked after 08 resolves the original host on entry.

        planning = parse_platform_planning_policy(self.planning)
        if self.workers is not None and self.workers > planning.max_parallelism:
            raise ValueError('workers exceeds the platform max_parallelism')
        if self.partitions is not None and self.partitions > PREFLIGHT_BOUNDS.max_partitions:
            raise ValueError('partitions exceeds the original partition bound')
        if self.planning is not None:
            normalized = planning.to_dict()
            if normalized == parse_platform_planning_policy(None).to_dict():
                normalized = None
            object.__setattr__(self, 'planning', None if normalized is None else _freeze_mapping(normalized))
        native = self.native_resources
        if isinstance(native, Mapping):
            native = dict(native)
        elif type(native) is tuple:
            if any(type(item) is not tuple or len(item) != 2 or type(item[0]) is not str for item in native):
                raise ValueError('native_resources requires canonical key and value pairs')
            if len(native) != len({item[0] for item in native}):
                raise ValueError('native_resources repeats a resource')
        object.__setattr__(self, 'native_resources', parse_native_resources(native) or None)
        for name in ('resource_root', 'diagnostics_root'):
            object.__setattr__(self, name, _path(name, getattr(self, name)))
        object.__setattr__(self, 'diagnostics', _diagnostic_selection(self.diagnostics, self.diagnostic_buffer_bytes))
        self._freeze_controls()

    def _freeze_controls(self):
        for name in ('node_groups', 'request_policies', 'request_resources'):
            if not isinstance(getattr(self, name), Mapping):
                raise TypeError(f'{name} must be a mapping')
        groups = {}
        for key, limit in self.node_groups.items():
            _positive('node group limit', limit)
            groups[_name(key, field_name='node group')] = limit
        if len(groups) > PREFLIGHT_BOUNDS.max_nodes:
            raise ValueError('node_groups exceeds the original graph bound')
        policies = dict(self.request_policies)
        for name, policy in policies.items():
            if type(policy) is not RequestPolicyDeclaration:
                raise TypeError('request_policies requires declared request policies')
            if policy.adaptive is not None:
                from demiflow.services.adaptive_requests import request_admission_policy
                policies[name] = replace(policy, adaptive=request_admission_policy(dict(policy.adaptive)))
        resources = dict(self.request_resources)
        if any(type(resource) is not RequestResourceDeclaration for resource in resources.values()):
            raise TypeError('request_resources requires declared request resources')
        bindings = RequestBindings(policies, resources, request_pool_membership(resources))
        check_request_bindings_bounds(bindings, PREFLIGHT_BOUNDS)
        keys = RequestQuotaKeys('validation', bindings)
        object.__setattr__(self, 'node_groups', MappingProxyType(groups))
        object.__setattr__(self, 'request_policies', bindings.policies)
        object.__setattr__(self, 'request_resources', bindings.resources)
        object.__setattr__(self, '_request_bindings', bindings)
        object.__setattr__(self, '_has_request_quotas', bool(keys.limits))

    @property
    def request_bindings(self):
        """Return the frozen named policies and resources; no live grant is created."""
        return self._request_bindings

    @property
    def has_request_quotas(self):
        """Whether the declarations contain finite shared request quotas."""
        return self._has_request_quotas

    @property
    def has_request_configuration(self):
        """Whether any named request policy or resource was explicitly supplied."""
        return bool(self.request_policies or self.request_resources)

    def durable_value(self):
        """The only execution configuration stored under the run recovery identity."""
        return {
            'schema': _SCHEMA,
            'worker_host_ref': self.worker_host_ref,
            'workers': self.workers,
            'partitions': self.partitions,
            'worker_mode': self.worker_mode,
            'batch_rows': self.batch_rows,
            'memory_bytes': self.memory_bytes,
            'native_resources': dict(self.native_resources) if self.native_resources is not None else None,
            'resource_root': str(self.resource_root) if self.resource_root is not None else None,
            'block_size': self.block_size,
            'planning': _plain_mapping(self.planning) if self.planning is not None else None,
            'node_groups': dict(self.node_groups),
            'requests': request_control_value(self.request_bindings),
        }

    @classmethod
    def from_durable_value(cls, value, *, bounds):
        """Validate and restore canonical stored settings under the original bounds."""
        if type(value) is not dict or value.keys() != _DURABLE_FIELDS or value['schema'] != _SCHEMA:
            raise RecoveryContractError('Unsupported stored execution configuration')
        data = dict(value)
        del data['schema']
        try:
            bindings = decode_request_bindings(data.pop('requests'), bounds=bounds)
            result = cls(**data, request_policies=bindings.policies, request_resources=bindings.resources)
        except (DataflowError, ValueError, TypeError) as exc:
            raise RecoveryContractError('Stored execution configuration is invalid') from exc
        if result.durable_value() != value:
            raise RecoveryContractError('Stored execution configuration is not canonical')
        return result

    def deployment_value(self):
        """Encode complete job settings for the bounded 01 deployment boundary.

        This includes attempt-local diagnostics and the transport threshold,
        unlike ``durable_value``. No grant, secret, or live executor is encoded.
        """
        value = {**self.durable_value(), 'schema': _DEPLOYMENT_SCHEMA,
                'diagnostics': [list(item) for item in self.diagnostics],
                'diagnostics_root': str(self.diagnostics_root) if self.diagnostics_root is not None else None,
                'diagnostic_buffer_bytes': self.diagnostic_buffer_bytes,
                'exchange_shared_min_bytes': self.exchange_shared_min_bytes}
        from demiflow.execution.contracts.recovery_contract import document
        document(value, 65536)
        return value

    @classmethod
    def from_deployment_value(cls, value):
        """Decode the closed complete configuration without host access or grants.

        The enclosing Pipeline request supplies the 64 KiB transport limit.
        Compute fields retain their original validation and recovery identity.
        """
        from demiflow.execution.contracts.recovery_contract import document
        document(value, 65536)
        if (type(value) is not dict or set(value) != _DURABLE_FIELDS | _DEPLOYMENT_ONLY
                or value['schema'] != _DEPLOYMENT_SCHEMA):
            raise ValueError('Unsupported deployment execution configuration')
        for name in ('resource_root', 'diagnostics_root'):
            path = value[name]
            if path is not None and (type(path) is not str or not os.path.isabs(path)
                                     or os.path.abspath(path) != path):
                raise ValueError('Deployment execution paths must be canonical absolute paths')
        diagnostics = value['diagnostics']
        if (type(diagnostics) is not list or len(diagnostics) > 2
                or any(type(item) is not list or len(item) != 2 for item in diagnostics)):
            raise ValueError('Invalid deployment diagnostic selection')
        compute = {key: item for key, item in value.items() if key not in _DEPLOYMENT_ONLY}
        compute['schema'] = _SCHEMA
        original = cls.from_durable_value(compute, bounds=PREFLIGHT_BOUNDS)
        result = replace(original, diagnostics=tuple(tuple(item) for item in diagnostics),
                         diagnostics_root=value['diagnostics_root'],
                         diagnostic_buffer_bytes=value['diagnostic_buffer_bytes'],
                         exchange_shared_min_bytes=value['exchange_shared_min_bytes'])
        if result.deployment_value() != value:
            raise ValueError('Deployment execution configuration is not canonical')
        return result

    def validate_run_ceiling(self, limits, bounds):
        """Reject settings above the admitted run ceiling before execution starts."""
        from demiflow.execution.scheduler.native_limits import effective_native_limits

        if self.memory_bytes is not None and self.memory_bytes > limits['memory_bytes']:
            raise ValueError('execution memory_bytes exceeds the admitted run ceiling')
        if self.batch_rows is not None and self.batch_rows > limits['batch_rows']:
            raise ValueError('execution batch_rows exceeds the admitted run ceiling')
        if self.workers is not None and self.workers > bounds.max_partitions:
            raise ValueError('execution workers exceeds the admitted run ceiling')
        if self.partitions is not None and self.partitions > bounds.max_partitions:
            raise ValueError('execution partitions exceeds the admitted run ceiling')
        if self.native_resources is not None and dict(self.native_resources) != effective_native_limits(self.native_resources, limits):
            raise ValueError('native_resources exceeds the admitted run ceiling')
        if self.has_request_configuration:
            check_request_bindings_bounds(self.request_bindings, bounds)
