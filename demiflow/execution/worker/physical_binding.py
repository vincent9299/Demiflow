"""Install 08's actual K3 resource binding before original Worker assembly."""
from dataclasses import replace
from ..contracts.dataflow_errors import DataflowError


def install_physical_binding(runtime, value, *, first):
    from .runtime import _decode_v3_assignment
    from ..contracts.physical_composition import validate_assignment_physical_binding
    assignment = _decode_v3_assignment(runtime._v3_config)
    if value is None:
        raise DataflowError('FENCED', 'Physical startup omitted its actual resource binding')
    value = validate_assignment_physical_binding(value, assignment=assignment, bounds=assignment.bounds)
    if (assignment.run_id, assignment.attempt, assignment.lease.allocation_id, assignment.lease.boot_id) != (
            runtime.run_id, runtime.controller_epoch, runtime.allocation_id, runtime.boot_id):
        raise DataflowError('FENCED', 'Physical binding differs from the original launched Worker')
    if value['scope_id'] != runtime.scope_id:
        raise DataflowError('FENCED', 'Physical binding differs from original launched scope')
    original = assignment.physical_binding
    if original is not None:
        if value != original:
            raise DataflowError('FENCED', 'Physical startup changed its original resource binding')
        return
    if not first or runtime._v3_executor is not None or runtime._v3_build_owner is not None:
        raise DataflowError('FENCED', 'Physical binding must precede original Verify assembly')
    # Keep the original grant reference, seal, work scope and bounds. This is
    # the authenticated host's actual observation, never a scheduler grant.
    from ..contracts.dataflow import thaw_json
    changes = {'physical_binding': value}
    if assignment.model_bindings is not None:
        changes['model_bindings'] = thaw_json(assignment.model_bindings)
    if assignment.chunk_policies is not None and assignment.schema not in (
            'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
        changes['chunk_policies'] = thaw_json(assignment.chunk_policies)
    runtime._v3_config = {**runtime._v3_config, 'assignment': replace(assignment, **changes)}
