"""Select original cut history explicitly; ordinary compilation is independent."""


def select_legacy_checkpoint(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    def legacy(*args, **kwargs):
        return compile_physical_dataflow(*args, **kwargs, _operator_checkpoints=False)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', legacy)


from contextlib import contextmanager


@contextmanager
def prepared_cut_storage(*args, **kwargs):
    """Prepare original cut/terminal-custody fixtures under their sealed protocol."""
    import pytest
    from test_checkpoint_plan_storage import prepared
    with pytest.MonkeyPatch.context() as monkeypatch:
        select_legacy_checkpoint(monkeypatch)
        with prepared(*args, **kwargs) as value:
            yield value
