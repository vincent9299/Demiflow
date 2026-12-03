"""The actual lazy kernel consumer binds only next/close, preserving caller scope."""
import pytest
from demiflow.execution.worker.row_scope import RowScope, current_row_scope, set_row_scope
from demiflow.execution.kernels.dataflow import _ScopedIterator


def test_lazy_next_failure_and_close_restore_original_caller_scope():
    caller = RowScope('outer', record_ids=('outer-record',), ordinal=4)
    inner = RowScope('inner', record_ids=('a', 'b'), ordinal=9)
    observed = []
    def values():
        try:
            observed.append(current_row_scope())
            yield 1
            observed.append(current_row_scope())
            raise ValueError('business failure')
        finally:
            observed.append(current_row_scope())
    with set_row_scope(caller):
        wrapped = _ScopedIterator(values(), inner)
        assert current_row_scope() is caller
        assert next(wrapped) == 1 and current_row_scope() is caller
        with pytest.raises(ValueError, match='business failure'):
            next(wrapped)
        assert current_row_scope() is caller
        assert observed == [inner, inner, inner]
        observed.clear()
        early = _ScopedIterator(values(), inner)
        next(early)
        early.close()
        assert observed == [inner, inner] and current_row_scope() is caller
    assert current_row_scope() is None
