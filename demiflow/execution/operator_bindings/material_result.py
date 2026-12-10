"""Bounded invocation-local dependencies from trusted material adapters."""
from contextvars import ContextVar

from ..contracts.dataflow import MaterialOutput, MAX_RECORD_MATERIAL_REFS, validate_record_material_refs
from ..contracts.dataflow_errors import DataflowError

_CURRENT = ContextVar('demiflow_material_result', default=None)


def add_material(ref):
    """Attach a verified receipt only inside the sealed material-output call."""
    values = _CURRENT.get()
    if values is None:
        raise DataflowError('FENCED', 'Material result has no original invocation owner')
    validate_record_material_refs((ref,))
    if ref not in values:
        if len(values) >= MAX_RECORD_MATERIAL_REFS:
            raise DataflowError('BUDGET_EXCEEDED', 'Invocation material references exceed their bound')
        values.append(ref)


def invoke_material_result(invoke, instance, value):
    """Keep dependency collection with the actual call, including async work."""
    values = []
    token = _CURRENT.set(values)
    try:
        result = invoke(instance, value)
        if type(result) is MaterialOutput:
            return MaterialOutput(result.value, tuple(dict.fromkeys((*result.material_refs, *values))))
        return MaterialOutput(result, tuple(values))
    finally:
        _CURRENT.reset(token)
