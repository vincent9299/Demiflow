"""Observed worker prompt usage, separate from authoritative request budgets."""
from demiflow.operator_llm.model import OperatorLLMUsage
from demiflow.execution.contracts.dataflow_errors import DataflowError


def empty_usage():
    return OperatorLLMUsage().to_dict()





def observe_prompt_usage(execution, event, payload):
    usage = payload.get('prompt_usage')
    if usage is None:
        return
    fields = empty_usage()
    if set(usage) != set(fields) or any(type(v) is not int or v < 0 for v in usage.values()):
        raise DataflowError('INVALID_CONTRACT', 'Prompt usage must contain nonnegative integer counters')
    slots = getattr(execution, '_prompt_usage_slots', None)
    if slots is None:
        execution._prompt_usage_slots = slots = {}
        execution._observed_prompt_usage = empty_usage()
    key = (payload['occurrence_id'], payload['partition_id'])
    boot, previous = slots.get(key, (event.boot_id, empty_usage()))
    if boot != event.boot_id:
        previous = empty_usage()  # A new actor reports only its new work.
    if any(usage[name] < previous[name] for name in fields):
        raise DataflowError('FENCED', 'Prompt counters moved backwards within a worker boot')
    for name in fields:
        execution._observed_prompt_usage[name] += usage[name] - previous[name]
    slots[key] = (event.boot_id, dict(usage))


def prompt_usage_delta(execution):
    """Take the as-yet unpublished part of the observed counters."""
    current = getattr(execution, '_observed_prompt_usage', empty_usage())
    previous = getattr(execution, '_published_prompt_usage', empty_usage())
    execution._published_prompt_usage = dict(current)
    return {key: current[key] - previous[key] for key in current}
