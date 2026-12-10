"""Ordinary capture keeps its original purpose while spending only actual run U."""
from dataclasses import replace
from contextlib import contextmanager

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.staging import DriverArtifactPort
from test_checkpoint_work_window import prepared as prepare_window
from test_checkpoint_plan_storage import root_for


@contextmanager
def prepared(tmp_path, dataset, *, limits=None, options=None):
    # Keep the original 64 MiB spill ceiling for no-P cases. Current mandatory
    # whole-work control envelopes need their complete control/state budget.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    with pytest.MonkeyPatch.context() as patch:
        select_legacy_checkpoint(patch)
        with prepare_window(tmp_path, dataset, limits={
                'max_control_bytes': 64 << 20, 'max_state_bytes': 8 << 20, **(limits or {})}, options=options) as value:
            yield value


def ordinary_root(ex, suffix='ordinary'):
    assert ex._physical.checkpoint_storage_bytes is None
    return dict(root_for(ex, suffix), schema='demiflow.checkpoint_storage.v2', reserved_bytes=None)


def test_original_no_p_capture_charges_driver_and_native_bytes_without_phantom_refunds(tmp_path):
    with prepared(tmp_path, data.range(3).repartition(1), options={'max_active_workers': 4}) as ex:
        action, bounds = ex._action, ex._bounds
        journal, fence = action.context.journal, action.context.fence
        root = ordinary_root(ex)
        before = journal.storage_usage()
        cut = journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
        assert journal.register_checkpoint_storage(fence, binding=root, bounds=bounds) == cut
        assert journal.storage_usage() == before
        with journal._connection() as db:
            assert not db.execute('SELECT 1 FROM runtime_reservations WHERE reservation_id=?', (cut,)).fetchone()
            assert db.execute('SELECT checkpoint_plan_key FROM runtime_sources WHERE action_id=?',
                              (cut,)).fetchone() == (None,)
        port = DriverArtifactPort(action, bounds=bounds).for_checkpoint(cut)
        view = ex._store.with_journal(port)
        body = b'ordinary capture saved bytes'
        ref = view.put(iter((body,)), max_bytes=1024, media_type='application/octet-stream')
        assert journal.storage_usage() == before + len(body)
        assert view.put(iter((body,)), max_bytes=1024, media_type='application/octet-stream') == ref
        assert journal.storage_usage() == before + len(body)
        name = 'scratch/ordinary-native'
        journal.allocate_artifact(fence, name, size=17, checkpoint=port.checkpoint_context())
        for relative in (name, name + '.staging'):
            path = journal.directory / relative
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(b'x' * 17)
        assert journal.storage_usage() == before + len(body) + 34
        journal.close_checkpoint_storage(fence, cut_key=cut, bounds=bounds)
        assert not journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=bounds, contributions={})
        assert journal.storage_usage() == before + len(body) + 34
        for relative in (name, name + '.staging'):
            (journal.directory / relative).unlink()
        journal.release_temporaries(fence, (name, name + '.staging'))
        assert journal.storage_usage() == before + len(body)
        with pytest.raises(DataflowError, match='closed'):
            view.put(iter((b'late ordinary bytes',)), max_bytes=64, media_type='application/octet-stream')
        view.close()
        assert journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=bounds, contributions={})
        assert journal.source_binding(cut) is None
        assert journal.storage_usage() == before + len(body)


def test_no_p_purpose_rejects_changed_plan_and_actual_budget_is_not_pregranted(tmp_path):
    with prepared(tmp_path, data.range(3).repartition(1), options={'max_active_workers': 4}) as ex:
        action, bounds = ex._action, ex._bounds
        journal, fence = action.context.journal, action.context.fence
        root = ordinary_root(ex)
        for changed in (dict(root, physical_digest=identity('different-plan')),
                        dict(root, plan_revision=root['plan_revision'] + 1)):
            with pytest.raises(DataflowError, match='original sealed|original plan coordinates'):
                journal.register_checkpoint_storage(fence, binding=changed, bounds=bounds)
        with pytest.raises(DataflowError, match='physical bounds'):
            journal.register_checkpoint_storage(fence, binding=root,
                bounds=replace(bounds, max_spill_bytes=bounds.max_spill_bytes + 1))
        cut = journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
        with journal._connection() as db:
            u, l, p, ceiling = journal._storage_quantities(db)
        journal.reserve_budget(fence, 'artifact_staging_bytes', 'other-actual-storage',
                               ceiling - u - l - p - 1, bounds.max_spill_bytes)
        before = journal.storage_usage()
        view = ex._store.with_journal(DriverArtifactPort(action, bounds=bounds).for_checkpoint(cut))
        try:
            with pytest.raises(ExecutionBudgetExceeded):
                view.put(iter((b'not admitted',)), max_bytes=64, media_type='application/octet-stream')
            assert journal.storage_usage() == before
        finally:
            view.close()
        journal.close_checkpoint_storage(fence, cut_key=cut, bounds=bounds)
        result = journal.cleanup_checkpoint_storage(fence, action.action_id,
            physical_digest=ex._physical.plan_id, closed_cut_ids=(root['cut_id'],))
        assert result == {'retired': (root['cut_id'],), 'blocked': ()}
        assert journal.storage_usage() == before


def test_planned_p_cannot_be_dropped_by_unreserved_capture(tmp_path):
    with prepared(tmp_path, data.range(3), options={'max_active_workers': 1, 'fusion': True},
                  limits={'max_control_bytes': 8 << 20, 'max_state_bytes': 1 << 20,
                          'max_scratch_bytes': 128 << 20}) as ex:
        assert ex._physical.checkpoint_storage_bytes is not None
        journal, fence = ex._action.context.journal, ex._action.context.fence
        root = dict(root_for(ex, 'forged-no-P'), schema='demiflow.checkpoint_storage.v2', reserved_bytes=None)
        before = journal.storage_usage()
        with pytest.raises(DataflowError, match='original sealed'):
            journal.register_checkpoint_storage(fence, binding=root, bounds=ex._bounds)
        assert journal.storage_usage() == before


def test_no_p_retirement_cannot_skip_original_pending_child_commit(tmp_path):
    with prepared(tmp_path, data.range(3).repartition(1), options={'max_active_workers': 4}) as ex:
        action, bounds = ex._action, ex._bounds
        journal, fence = action.context.journal, action.context.fence
        root = ordinary_root(ex)
        cut = journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
        journal.bind_commit_scope(fence, 'original-child', action.action_id, {'kind': 'native-write'})
        pending = journal.begin_commit(fence, 'original-child', 1,
            {'position': {'source_id': 'original-child-source', 'next_ordinal': 0}})
        journal.close_checkpoint_storage(fence, cut_key=cut, bounds=bounds)
        assert not journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=bounds, contributions={})
        result = journal.cleanup_checkpoint_storage(fence, action.action_id,
            physical_digest=ex._physical.plan_id, closed_cut_ids=(root['cut_id'],))
        assert result['retired'] == () and len(result['blocked']) == 1
        assert 'unconfirmed commit' in result['blocked'][0][1]
        assert journal.source_binding(cut) is not None
        assert journal.execution_commit(pending['commit_id']) == pending
        assert journal.native_recovery_commit_scopes(fence, action.action_id, bounds=bounds) == (
            action.action_id, 'original-child')


def test_planned_p_returns_actual_u_to_original_plan_only_after_real_staging_release(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import ArtifactCommand
    from demiflow.execution.storage.staging import StagingLease, staging_paths
    from _checkpoint_protocol_fixtures import prepared_cut_storage as planned
    with planned(tmp_path, data.range(3)) as (ex, _):
        action, bounds, physical = ex._action, ex._bounds, ex._physical
        journal, fence = action.context.journal, action.context.fence
        def quantities():
            with journal._connection() as db:
                return journal._storage_quantities(db)
        original = quantities()
        assert original[2] == physical.checkpoint_storage_bytes
        cut = journal.register_checkpoint_storage(fence, binding=root_for(ex, 'planned-refund'), bounds=bounds)
        port = DriverArtifactPort(action, bounds=bounds).for_checkpoint(cut)
        operation = identity('original planned writer')
        owner, pending = staging_paths(ex._store.root, ex._store.store_id, operation)
        lease = StagingLease.create(owner)
        command = ArtifactCommand(operation, 'begin_staging', None, ex._store.store_id, 256)
        try:
            port.artifact(command)
            actual = quantities()
            assert actual == (original[0] + 256, original[1], original[2] - 256, original[3])
            journal.close_checkpoint_storage(fence, cut_key=cut, bounds=bounds)
            assert quantities() == actual
            assert not journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=bounds, contributions={})
            port.artifact(replace(command, operation_id=identity('original writer release'),
                                 kind='release_staging', owner=operation, size_bytes=0))
            assert quantities() == original
            assert journal.storage_usage() == original[0]
            assert journal.checkpoint_plan_capacity(action.action_id,
                physical_digest=physical.plan_id) == physical.checkpoint_storage_bytes
            assert journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=bounds, contributions={})
        finally:
            pending.unlink(missing_ok=True)
            lease.remove()
            lease.close()
