"""Narrow views of original artifact registration, without publication rights."""
from contextlib import contextmanager


@contextmanager
def artifact_registration(journal, name, *, fence=None):
    """Yield the registered byte count, or ``None`` when the name is absent.

    ``name`` is the original journal artifact name. A supplied execution fence
    keeps the original execution guard held for the caller's adjacent filesystem
    check. The view neither registers nor protects an artifact; content integrity
    and publication still require their existing storage and commit contracts.
    """
    guard = journal._connection() if fence is None else journal.execution_guard(fence)
    with guard as db:
        row = db.execute('SELECT bytes FROM runtime_artifacts WHERE path=?', (name,)).fetchone()
        yield None if row is None else row[0]
