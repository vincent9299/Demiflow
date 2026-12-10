"""A reopened native sink settles original immutable checkpoint staging facts."""
import pytest

from demiflow.execution.checkpoint import commit as native
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from test_runtime_v3_d import SINK_ID, make_adapter, prepare_partition
from test_runtime_v3_h import driver_env
from test_work_completion_contract import (
    _actual_completion, _sealed_coordinator, _terminal_graph, _whole_cut, _work_for, make_physical,
)


@pytest.mark.parametrize('fault', ['after_prepared', 'receipt_settlement'])
def test_original_checkpoint_receipt_reopens_with_base_sink_and_settles_original_staging(monkeypatch, fault):
    with driver_env('receipt-purpose-recovery') as env:
        graph = _terminal_graph(env.action.action_id)
        physical = make_physical(env.action.action_id, graph, env.store, partitions=('p0',))
        work = _work_for(env.action, physical, physical.stages[0])
        sink = make_adapter(env.action, physical, env.store)
        sinks = {SINK_ID: sink}
        coord = _sealed_coordinator(env, physical, graph)
        output = prepare_partition(env.action, physical, env.store, 'p0', [{'x': 2}])
        completion = _actual_completion(env, physical, work, sinks={SINK_ID: output})
        cut = _whole_cut(coord, work, finished=completion, final=True)
        original_release = env.ctx.release_temporaries

        def stop_after_prepare(name, commit_id):
            if name == 'after_prepared':
                raise RuntimeError('original preparation fault')

        def stop_receipt_settlement(paths):
            if any(path.parent.name == '.receipts' for path in paths):
                raise RuntimeError('original receipt settlement fault')
            return original_release(paths)

        if fault == 'after_prepared':
            monkeypatch.setattr(native, 'fault_point', stop_after_prepare)
        else:
            monkeypatch.setattr(env.ctx, 'release_temporaries', stop_receipt_settlement)
        try:
            with pytest.raises(RuntimeError, match='original .* fault'):
                coord.commit(cut.cut_id, sinks=sinks)
        finally:
            assert not coord.close()
        fact, = env.ctx.journal.execution_commits(env.action.action_id)
        assert fact['status'] == 'prepared' and getattr(sink, '_checkpoint', None) is None
        marker = sink._marker(native.commit_write_context(env.action, fact['commit_id']))
        relative = str(marker.relative_to(env.ctx.directory))
        with env.ctx.journal._connection() as db:
            original = db.execute('SELECT bytes,checkpoint_cut_key FROM runtime_artifacts WHERE path=?',
                                  (relative,)).fetchone()
            staging = db.execute('SELECT bytes,checkpoint_cut_key FROM runtime_artifacts WHERE path=?',
                                 (relative + '.staging',)).fetchone()
        assert staging == original and original[0] > 0 and original[1] is not None
        assert marker.exists() is (fault == 'receipt_settlement')

        def no_prepare(*args, **kwargs):
            pytest.fail('Recovery must reuse the original prepared publication')

        monkeypatch.setattr(native, 'fault_point', lambda *args: None)
        monkeypatch.setattr(env.ctx, 'release_temporaries', original_release)
        monkeypatch.setattr(type(sink), 'prepare', no_prepare)
        # Exercise the real native recovery used by the outer coordinator.
        # Full same-attempt checkpoint-purpose retirement has its own 13/15
        # physical-close gate; this test does not invent that missing proof.
        recovered, = native.CommitCoordinator(env.action).recover(sinks=sinks)
        assert recovered['commit_id'] == fact['commit_id'] and recovered['status'] == 'acked'
        assert recovered['prepared'] == fact['prepared']
        with env.ctx.journal._connection() as db:
            assert db.execute('SELECT bytes,checkpoint_cut_key FROM runtime_artifacts WHERE path=?',
                              (relative,)).fetchone() == original
            assert db.execute('SELECT 1 FROM runtime_artifacts WHERE path=?',
                              (relative + '.staging',)).fetchone() is None
        assert marker.stat().st_size == original[0]
        assert not marker.with_name(marker.name + '.staging').exists()
        with pytest.raises(RecoveryContractError, match='immutable artifact'):
            env.ctx.reserve_artifact_bytes(marker, original[0] + 1)
