"""Original Worker shutdown can retry resources from failed runner construction."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.worker import key_exclusion
from test_runtime_v3_b import worker_env, _start


def test_actual_failed_runner_keeps_installed_terminal_until_close_retries(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make()
        original = key_exclusion.FixedKeyExclusion.open
        closes, captured = [], []
        def fail(cls, runner):
            if runner.e is not item.worker:
                return original(runner)
            assert runner.e._assembling_runner is runner and not hasattr(runner.e, '_runner')
            terminal = runner._terminal_blocks
            close = terminal.close
            def release():
                closes.append(True)
                if len(closes) == 1:
                    raise RuntimeError('partial terminal still owned')
                close()
            monkeypatch.setattr(terminal, 'close', release)
            captured.append(runner)
            raise ValueError('original runner construction failed')
        monkeypatch.setattr(key_exclusion.FixedKeyExclusion, 'open', classmethod(fail))
        with pytest.raises(AssertionError):
            _start(item.worker)
        runner, = captured
        assert item.worker._state == 'failed'
        assert not hasattr(item.worker, '_runner') and item.worker._assembling_runner is runner
        assert runner._thread is None and not item.worker._admit_open
        with pytest.raises(RuntimeError, match='partial terminal still owned'):
            item.worker.close()
        assert not item.worker._closed and item.worker._assembling_runner is runner
        assert not getattr(runner, '_closed_locally', False)
        item.worker.close()
        assert item.worker._closed and item.worker._assembling_runner is None
        assert runner._closed_locally and closes == [True, True]


def test_early_constructor_failure_has_cleanup_primitives_before_material_acquisition(tmp_path, monkeypatch):
    from demiflow.execution.worker import checkpoint_budget
    with worker_env(tmp_path) as env:
        item = env.make()
        def fail(*args, **kwargs):
            raise ValueError('original cohort construction failed')
        monkeypatch.setattr(checkpoint_budget, 'checkpoint_capture_cohort', fail)
        with pytest.raises(AssertionError):
            _start(item.worker)
        assert item.worker._state == 'failed'
        runner = item.worker._assembling_runner
        assert runner is not None and not hasattr(runner, '_finite_input')
        item.worker.close()
        assert runner._closed_locally and item.worker._assembling_runner is None


def test_fixed_key_partial_open_is_installed_before_second_scan_fails(monkeypatch):
    from demiflow.execution.contracts.relational_region import KEY_BATCH_ARROW_SUFFIX
    shape = ('l', 'r', 'p', 'x', 't')
    closes = []
    def close():
        closes.append(True)
        if len(closes) == 1:
            raise RuntimeError('first original scan still owned')
    first = NS(close=close)
    runner = NS()
    def left(*args, **kwargs):
        assert runner._fixed_key_exclusion.scans == {}
        return first
    def right(*args, **kwargs):
        assert runner._fixed_key_exclusion.scans == {'l': first}
        raise ValueError('second original scan cannot open')
    runner.e = NS(assignment=NS(stages=(NS(stage_id='stage'+KEY_BATCH_ARROW_SUFFIX),)),
        _graph=object(), _node_specs={name: NS(kernel=object()) for name in shape},
        source_splits=(NS(source_id='l', split_id='left'), NS(source_id='r', split_id='right')),
        _readers={'left': NS(pinned_keys=left), 'right': NS(pinned_keys=right)}, _finite_services=object())
    monkeypatch.setattr(key_exclusion, 'fixed_key_inputs', lambda graph: shape)
    monkeypatch.setattr(key_exclusion, 'fixed_key_projection', lambda spec: 'k')
    with pytest.raises(ValueError, match='second original scan'):
        key_exclusion.FixedKeyExclusion.open(runner)
    owner = runner._fixed_key_exclusion
    with pytest.raises(RuntimeError, match='still owned'):
        owner.close()
    assert owner.scans == {'l': first}
    owner.close()
    assert not owner.scans and closes == [True, True]
