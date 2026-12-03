"""The real worker takes metadata ownership only after terminal construction."""
from test_runtime_v3_b import worker_env, _start


def test_original_frame_installs_terminal_metadata_owner_after_constructor(tmp_path, monkeypatch):
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    original = TerminalBlocks.__init__
    observed = []
    def construct(blocks, *args, **kwargs):
        original(blocks, *args, **kwargs)
        observed.append((blocks, blocks._metadata_accounted))
    monkeypatch.setattr(TerminalBlocks, '__init__', construct)
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        terminal = item.worker._runner._terminal_blocks
        assert (terminal, False) in observed
        assert all(not accounted for _, accounted in observed)
        assert terminal._metadata_accounted == (terminal._workspace_limit is not None)
