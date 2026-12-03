"""Real control delivery cannot change source permission inside a business step."""
import threading

from test_runtime_v3_b import worker_env, _start, _send


def test_resume_is_nonblocking_control_then_runs_at_original_business_boundary(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        initial = runner._source_credit
        credit = {'rows': 3, 'bytes': runner.bounds.max_batch_bytes}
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
            assert runner._source_credit is initial and runner._paused
            assert runner._cut_controls[-1]['kind'] == 'resume'
        item.worker.step(max_records=1, deadline_ms=50)
        assert runner._source_credit == credit
        assert runner._unconfirmed_rows == 1


def test_earlier_receipt_runs_before_later_resume_can_replace_permission(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        # Exercise the actual runner dispatch and ordering; the original
        # checkpoint authority's receipt effect is the only replaced boundary.
        observed = []
        monkeypatch.setattr(item.worker, 'accept_receipt',
            lambda commit_id, *, cut_id: observed.append((cut_id, runner._source_credit)))
        runner.receive({'kind': 'receipt', 'commit_id': 'original-commit', 'cut_id': 'original-cut'})
        credit = {'rows': 3, 'bytes': runner.bounds.max_batch_bytes}
        _send(item.worker, {'kind': 'resume', 'source_credit': credit})
        item.worker.step(max_records=1, deadline_ms=50)
        assert observed == [('original-cut', None)]
        assert runner._source_credit is None and runner._paused
        item.worker.step(max_records=1, deadline_ms=50)
        assert runner._source_credit == credit
