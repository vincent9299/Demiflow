"""Bind the original SDK executor; configuration and lifetime belong to RunContext."""


def current_dataset_executor():
    from demiflow.data.execution_contract import _current_executor

    return _current_executor.get()


def dataset_executor_scope(executor):
    from demiflow.data.execution_contract import _use_executor

    from demiflow.execution.pipeline.run_context import current_run
    run = current_run()
    if run is not None:
        executor.bind_declaration_scope(run.ref, execution_binding=run.execution_binding)
    return _use_executor(executor)
