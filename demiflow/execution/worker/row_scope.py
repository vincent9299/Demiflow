"""Invocation identity and material dependencies, never business-row fields."""
from contextvars import ContextVar
from contextlib import contextmanager
from dataclasses import dataclass
from demiflow.execution.contracts.recovery_contract import identity

_CURRENT = ContextVar('demiflow_native_row_scope', default=None)


@dataclass(frozen=True)
class RowScope:
    occurrence: str
    material_refs: tuple = ()
    record_ids: tuple[str, ...] = ()
    ordinal: int | None = None

    def child(self, index):
        return RowScope(identity([self.occurrence,index]), material_refs=self.material_refs,
                        record_ids=self.record_ids, ordinal=self.ordinal)


@dataclass(frozen=True)
class ScopedRow:
    row: object
    scope: RowScope


def current_row_scope():
    return _CURRENT.get()


@contextmanager
def set_row_scope(scope):
    """Bind one invocation and restore the exact parent even on cancellation."""
    token = _CURRENT.set(scope)
    try:
        yield scope
    finally:
        _CURRENT.reset(token)


def clear_service_row_scope():
    """Clear only the copied Context used to start an instance service task."""
    _CURRENT.set(None)
