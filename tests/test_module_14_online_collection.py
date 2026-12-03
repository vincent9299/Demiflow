"""Original chunk scopes keep actual collector facts through physical refunds."""
import time
from contextlib import contextmanager

from demiflow.execution.journal.run_reader import gc_object_page
from demiflow.execution.storage import gc
from test_chunk_scope_custody import closed_scope, command


@contextmanager
def original_closed_scope(tmp_path, monkeypatch):
    import test_chunk_scope_accounting as fixtures
    prepare = fixtures.prepared
    def two_workers(*args, options, **kwargs):
        # With one admitted worker the actual planner now keeps whole on a
        # tie. Request two through normal preparation so it can prove a real
        # durable chunk pipeline; no candidate, grant or domain is substituted.
        return prepare(*args, options={**options, 'max_active_workers': 2}, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(fixtures, 'prepared', two_workers)
        with closed_scope(tmp_path, monkeypatch) as value:
            yield value


def release_receivers(execution, scope, receivers):
    for ref, owner in receivers:
        command(execution, None, scope, 'release_closure', ref, owner)
    run = execution._action.context
    return gc_object_page(run.journal, after=('', ''), mode='chunk_object',
                          action_id=execution._action.action_id)


def test_original_collector_fact_survives_through_actual_chunk_refund(tmp_path, monkeypatch):
    with original_closed_scope(tmp_path, monkeypatch) as (execution, scope, receivers):
        rows = release_receivers(execution, scope, receivers)
        assert rows
        run = execution._action.context
        before = run.journal.storage_usage()
        result = gc.collect_retired_chunks(execution._action, bounds=execution._bounds)
        assert result['blocked'] is None
        assert result['removed'] == len(rows)
        assert result['bytes'] == sum(item['bytes'] for item in rows)
        assert run.journal.storage_usage() == before - result['bytes']
        assert not run.journal.pending_dataflow_gc(mode='chunk_object')


def test_unknown_unlink_waits_for_original_bounded_collector_before_refund(tmp_path, monkeypatch):
    with original_closed_scope(tmp_path, monkeypatch) as (execution, scope, receivers):
        assert release_receivers(execution, scope, receivers)
        run = execution._action.context
        before = run.journal.storage_usage()
        def crash(point):
            if point == 'after_unlink':
                raise OSError('original unlink reply lost')
        with monkeypatch.context() as patch:
            patch.setattr(gc, '_fault', crash)
            result = gc.collect_retired_chunks(execution._action, bounds=execution._bounds, max_objects=1)
        assert result['removed'] == result['bytes'] == 0
        assert 'reply lost' in result['blocked']
        assert run.journal.storage_usage() == before
        pending, = run.journal.dataflow_gc_intents(mode='chunk_object', action_id=execution._action.action_id)
        blocked = gc.recover_published_gc(run.journal, run.fence)
        assert blocked['bytes'] == 0 and 'original maintenance deadline' in blocked['blocked']
        assert run.journal.storage_usage() == before
        # Recovery has no live execution bounds. It must locate the original
        # scope's action and authenticate that action's sealed physical limits.
        result = gc.recover_published_gc(run.journal, run.fence, deadline=time.monotonic() + 5)
        assert result == {'removed': 1, 'bytes': pending['bytes'], 'blocked': None}
        assert run.journal.storage_usage() == before - pending['bytes']
