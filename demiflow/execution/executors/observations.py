"""Keep the optional public Dataset observation view on the SDK owner."""

from demiflow.execution.journal.dataflow_usage import empty_usage


def record_prompt_usage(executor, usage):
    if not hasattr(executor, '_dataflow_prompt_usage'):
        executor._dataflow_prompt_usage = empty_usage()
    for key, amount in usage.items():
        executor._dataflow_prompt_usage[key] += amount


def executor_prompt_usage(executor):
    return dict(getattr(executor, '_dataflow_prompt_usage', empty_usage()))
