"""Select original cut history explicitly; ordinary compilation is independent."""


def select_legacy_checkpoint(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    def legacy(*args, **kwargs):
        return compile_physical_dataflow(*args, **kwargs, _operator_checkpoints=False)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', legacy)
