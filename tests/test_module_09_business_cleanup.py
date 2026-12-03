"""Cleanup failures retain their own dependencies without stranding other roots."""
from types import SimpleNamespace as NS

import pytest
from test_runtime_v3_b import worker_env, _start


@pytest.mark.parametrize('failure', ['reader', 'iterator'])
def test_actual_runner_retries_only_failed_roots(tmp_path, monkeypatch, failure):
    from demiflow.execution.worker.finite_input import FiniteInputDrain
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    reader_close, terminal_close = FiniteInputDrain.close, TerminalBlocks.close
    counts = dict(reader=0, terminal=0, iterator=0)
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        reader, terminal = runner._finite_input, runner._terminal_blocks
        def close_reader(owner):
            if owner is reader:
                counts['reader'] += 1
                if failure == 'reader' and counts['reader'] == 1:
                    raise RuntimeError('original reader still owns a view')
            return reader_close(owner)
        def close_terminal(owner):
            if owner is terminal:
                counts['terminal'] += 1
            return terminal_close(owner)
        def close_iterator():
            counts['iterator'] += 1
            if counts['iterator'] == 1:
                raise RuntimeError('original iterator still owns its input')
        monkeypatch.setattr(FiniteInputDrain, 'close', close_reader)
        monkeypatch.setattr(TerminalBlocks, 'close', close_terminal)
        if failure == 'iterator':
            runner._active_finishes['original-finish'] = NS(close=close_iterator)
        with pytest.raises(RuntimeError, match='original'):
            runner.close()
        assert not getattr(runner, '_closed_locally', False)
        assert runner._finite_input is reader
        assert counts['terminal'] == (0 if failure == 'iterator' else 1)
        assert runner._terminal_blocks is terminal
        if failure == 'iterator':
            assert counts['reader'] == 0 and runner._active_finishes
        runner.close()
        assert runner._closed_locally and runner._finite_input is None
        assert not runner._active_finishes
        assert counts['terminal'] == 1
        assert counts['reader'] == (2 if failure == 'reader' else 1)
        runner.close()
        assert counts['terminal'] == 1


def test_fixed_key_close_preserves_failed_selection_and_independent_scan():
    from demiflow.execution.worker.key_exclusion import FixedKeyExclusion
    counts = dict(left=0, right=0, selection=0, algorithm=0)
    def owner(name):
        def close():
            counts[name] += 1
            if name in {'left', 'selection'} and counts[name] == 1:
                raise RuntimeError(name)
        return NS(close=close)
    original = FixedKeyExclusion(('l', 'r', 'p', 'x', 't'), {},
        {'l': owner('left'), 'r': owner('right')}, owner('algorithm'))
    original.selection = owner('selection')
    with pytest.raises(BaseExceptionGroup) as caught:
        original.close()
    assert len(caught.value.exceptions) == 2
    assert set(original.scans) == {'l'} and original.selection is not None
    assert counts == dict(left=1, right=1, selection=1, algorithm=0)
    original.close()
    original.close()
    assert not original.scans and original.selection is original.algorithm is None
    assert counts == dict(left=2, right=1, selection=2, algorithm=1)
