"""Closed in-process operator capabilities; never part of the worker wire."""
from dataclasses import dataclass, fields
import math
from typing import Callable

from demiflow.resources.contracts import (
    ResourceError, _plain_mapping, _measure_document, _resource_value,
)
from .recovery_contract import identifier


def _frozen_metadata(value):
    """Detach bounded passive metadata without invoking unknown mapping hooks."""
    if _plain_mapping(value) is None:
        raise ValueError('History metadata requires a plain mapping')
    try:
        _measure_document(value)
        return _resource_value(value, freeze=True)
    except ResourceError as exc:
        raise ValueError('History metadata must be bounded finite JSON') from exc


@dataclass(frozen=True, slots=True)
class DriverHistoryDeclaration:
    """A sealed original file and finite component ceilings, without model types."""
    declaration_id: str
    occurrence_id: str
    path: str
    max_requests: int | None
    timeout_s: float
    read_only: bool
    throughput: object
    components: object

    def __post_init__(self):
        identifier(self.declaration_id)
        identifier(self.occurrence_id)
        if (type(self.path) is not str or not self.path or len(self.path) > 4096
                or self.max_requests is not None and (type(self.max_requests) is not int or not 0 <= self.max_requests < 2**63)
                or type(self.read_only) is not bool
                or type(self.timeout_s) not in (int, float) or not 0 < self.timeout_s < 2**63
                or not math.isfinite(self.timeout_s)):
            raise ValueError('History declarations require an original path and finite limits')
        components = _frozen_metadata(self.components)
        if (not components
                or any(type(key) is not str or not key or len(key) > 256
                       or type(value) is not int or not 0 <= value < 2**63
                       for key, value in components.items())):
            raise ValueError('History budget components must be finite sealed values')
        object.__setattr__(self, 'components', components)
        if self.throughput is not None:
            object.__setattr__(self, 'throughput', _frozen_metadata(self.throughput))


@dataclass(frozen=True, slots=True)
class DriverRecordDeclaration:
    """Opaque optional-document scope and finite original-store ceilings."""
    declaration_id: str
    occurrence_id: str
    max_record_bytes: int
    max_records: int
    storage_bytes: int

    def __post_init__(self):
        identifier(self.declaration_id)
        identifier(self.occurrence_id)
        if any(type(value) is not int or not 0 < value < 2**63 for value in
               (self.max_record_bytes, self.max_records, self.storage_bytes)):
            raise ValueError('Optional documents require finite positive ceilings')
        if self.max_record_bytes > self.storage_bytes or self.max_records > 4096:
            raise ValueError('Optional document declarations exceed their finite bounds')


@dataclass(frozen=True, slots=True)
class DriverOperatorPorts:
    """Explicit original-owner operations, with no service/db/store escape hatch."""
    bind_histories: Callable
    open_history: Callable
    reserve_private: Callable
    bind_fact: Callable
    read_fact: Callable
    read_json: Callable
    stage_json: Callable
    control_memory: Callable
    restrict_recovery: Callable
    read_record: Callable
    store_record: Callable

    def __post_init__(self):
        if any(not callable(getattr(self, item.name)) for item in fields(self)):
            raise ValueError('Operator capabilities must match the closed callable fields')


@dataclass(frozen=True, slots=True)
class DriverOperatorBindings:
    """The one trusted adapter endpoint retained by the original driver owner.

    ``retained_bytes`` bounds the adapter's live values and finite lazy indexes
    after cold construction, excluding its original owner's neutral indexes.
    The original cold hold survives ``close`` until ``physically_stopped``.
    """
    handle: Callable
    close: Callable
    physically_stopped: Callable
    retained_bytes: int

    def __post_init__(self):
        if any(not callable(getattr(self, name)) for name in ('handle', 'close', 'physically_stopped')):
            raise ValueError('Operator binding methods must be callable')
        if type(self.retained_bytes) is not int or not 0 < self.retained_bytes < 2**63:
            raise ValueError('Operator binding requires a finite retained shape bound')
