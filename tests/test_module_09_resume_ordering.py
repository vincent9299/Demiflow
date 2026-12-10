"""Real control delivery cannot change source permission inside a business step."""
import threading

from test_runtime_v3_b import worker_env, _start, _send
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant


def test_resume_is_nonblocking_control_then_runs_at_original_business_boundary(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        initial = runner._source_window.snapshot()
        grant = SourceWindowGrant('1', 3, runner.bounds.max_batch_bytes)
        credit = encode_source_window_grant(grant, bounds=runner.bounds)
        errors = []
        def receive():
            try:
                _send(item.worker, {'kind': 'resume', 'source_credit': credit})
            except BaseException as error:
                errors.append(error)
        with runner._step_lock:
            control = threading.Thread(target=receive)
            control.start()
            control.join(1)
            assert not control.is_alive() and not errors
            assert runner._source_window.snapshot() == initial and runner._paused
            assert runner._cut_controls[-1]['kind'] == 'resume'
        item.worker.step(max_records=1, deadline_ms=50)
        assert runner._source_window.snapshot()[0].grant == grant
        assert runner._source_window.snapshot()[0].consumed_rows == 0
        item.worker.step(max_records=1, deadline_ms=50)
        assert runner._source_window.snapshot()[0].consumed_rows == 1


def test_earlier_receipt_runs_before_later_resume_can_replace_permission(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        # Exercise the actual runner dispatch and ordering; the original
        # checkpoint authority's receipt effect is the only replaced boundary.
        observed = []
        monkeypatch.setattr(item.worker, 'accept_receipt',
            lambda commit_id, *, cut_id: observed.append((cut_id, runner._source_window.snapshot())))
        work, epoch = runner._work_binding
        runner.receive({'kind': 'receipt', 'commit_id': 'original-commit', 'cut_id': 'original-cut',
                        'work_id': work.work_id, 'assignment_epoch': epoch})
        grant = SourceWindowGrant('1', 3, runner.bounds.max_batch_bytes)
        credit = encode_source_window_grant(grant, bounds=runner.bounds)
        _send(item.worker, {'kind': 'resume', 'source_credit': credit})
        item.worker.step(max_records=1, deadline_ms=50)
        assert observed == [('original-cut', ())]
        assert not runner._source_window.can_read() and runner._paused
        item.worker.step(max_records=1, deadline_ms=50)
        assert runner._source_window.snapshot()[0].grant == grant


def test_resume_without_grant_never_reads_and_retry_does_not_reset_actual_use(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        reader = next(iter(item.worker._readers.values()))
        _send(item.worker, {'kind': 'resume', 'source_credit': None})
        item.worker.step(max_records=1, deadline_ms=50)
        assert reader._next_sequence == 0 and not runner._source_window.can_read()
        item.worker.step(max_records=1, deadline_ms=50)
        assert reader._next_sequence == 0 and runner._paused
        grant = SourceWindowGrant('1', 1, runner.bounds.max_row_bytes)
        credit = encode_source_window_grant(grant, bounds=runner.bounds)
        _send(item.worker, {'kind': 'resume', 'source_credit': credit})
        item.worker.step(max_records=1, deadline_ms=50)
        assert reader._next_sequence == 0
        item.worker.step(max_records=1, deadline_ms=50)
        assert reader._next_sequence == 1
        actual = runner._source_window.snapshot()
        assert actual[0].consumed_rows == 1 and actual[0].consumed_bytes > 0
        _send(item.worker, {'kind': 'resume', 'source_credit': credit})
        item.worker.step(max_records=1, deadline_ms=50)
        assert reader._next_sequence == 1 and runner._source_window.snapshot() == actual
