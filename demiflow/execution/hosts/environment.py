"""Environment implementation."""
from __future__ import annotations

from demiflow.execution.contracts.dataflow_errors import DataflowError

import os
from typing import Mapping
from demiflow.execution.seal.pipeline_sources import uses_lance
from demiflow.pipeline.discovery import discover_pipeline_definition


LANCE_STORAGE_CREDENTIAL_ENV_NAMES=frozenset({
    "AWS_ACCESS_KEY_ID","AWS_SECRET_ACCESS_KEY","AWS_SESSION_TOKEN","AWS_REGION","AWS_DEFAULT_REGION","AWS_PROFILE","AWS_SHARED_CREDENTIALS_FILE","AWS_CONFIG_FILE",
    "GOOGLE_APPLICATION_CREDENTIALS","GOOGLE_CLOUD_PROJECT",
    "AZURE_STORAGE_ACCOUNT_NAME","AZURE_STORAGE_ACCOUNT_KEY","AZURE_STORAGE_SAS_TOKEN","AZURE_CLIENT_ID","AZURE_TENANT_ID","AZURE_CLIENT_SECRET",
})

def prompt_environment_names(bundle_root)->tuple[str,...]:
    from demiflow.execution.operator_bindings.deployment import bundle_environment_names
    return bundle_environment_names(bundle_root)

def pipeline_environment_names(bundle_root)->tuple[str,...]:
    definition=discover_pipeline_definition(__import__('pathlib').Path(bundle_root))
    names=set(prompt_environment_names(bundle_root))
    if uses_lance(bundle_root,definition.entrypoint): names.update(LANCE_STORAGE_CREDENTIAL_ENV_NAMES)
    return tuple(sorted(names))

def missing_required_environment_names(required_names,environment:Mapping[str,str]|None=None)->tuple[str,...]:
    source=os.environ if environment is None else environment
    return tuple(sorted(name for name in required_names if not str(source.get(name) or "").strip()))

def select_pipeline_environment(names,environment:Mapping[str,str]|None=None,*,required_names=())->dict[str,str]:
    source=os.environ if environment is None else environment
    missing=missing_required_environment_names(required_names, source)
    from demiflow.execution.operator_bindings.deployment import require_environment_names
    require_environment_names(missing)
    return {name:str(source[name]) for name in names if str(source.get(name) or "").strip()}

__all__=["LANCE_STORAGE_CREDENTIAL_ENV_NAMES","missing_required_environment_names","pipeline_environment_names","prompt_environment_names","select_pipeline_environment"]


def allocation_environment(assignment, *, store, bounds, deadline, control_memory):
    """Inspect eligible declarations inside the original admitted loading window.

    deadline is the caller's same absolute monotonic cutoff; control_memory
    borrows its original account and returns a releasable hold, never a grant.
    """
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_environment_names
    from demiflow.execution.operator_bindings.deployment import environment_preflight_allowed
    from demiflow.execution.seal.plan import load_sealed_dataflow, verify_dataflow_program
    from demiflow.execution.contracts.recovery_contract import document
    from .endpoints import _startup_remaining
    _startup_remaining(deadline)
    graph, physical, pin = load_sealed_dataflow(assignment.sealed,
        action_id=assignment.action_id, store=store, bounds=bounds)
    if physical.plan_id != assignment.plan_id or physical.plan_revision != assignment.plan_revision:
        raise DataflowError('FENCED', 'Native environment assignment differs from its sealed plan')
    owned = {occ for stage in assignment.stages for occ in stage.occurrences}
    selected = tuple(node for node in graph.nodes if node.occurrence_id in owned
        and node.program_ref is not None and environment_preflight_allowed(node.kernel))
    names = set()
    if selected:
        from demiflow.execution.seal.plan import program_loading_bound
        proof = program_loading_bound(graph, assignment.stages,
            constants_ref=assignment.sealed.constants_ref, bounds=bounds)
        if proof is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Environment preflight lacks its original loading proof')
        loading_bytes = proof['loading_bytes']
        if type(loading_bytes) is not int or not 0 < loading_bytes <= bounds.max_resident_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Environment loading proof exceeds the original window')
        _startup_remaining(deadline)
        held = control_memory(loading_bytes)
        if held is None:
            raise DataflowError('CAPACITY_PENDING', 'Environment loading awaits original control credit', retryable=True)
        program = None
        try:
            for node in selected:
                _startup_remaining(deadline)
                program = verify_dataflow_program(node.program_ref,
                    expected_pin=pin['programs'][node.occurrence_id], store=store, bounds=bounds,
                    loading_bytes=loading_bytes, deadline=deadline)
                if program.kind == 'callable':
                    names.update(native_environment_names(program.value))
                program = None
            _startup_remaining(deadline)
        finally:
            program = None
            held.release()
    if len(names) > 128:
        raise DataflowError('BUDGET_EXCEEDED', 'Native environment name count exceeds allocation bound')
    values = select_pipeline_environment(sorted(names), required_names=names)
    try:
        document(values, min(bounds.max_control_bytes, 65536))
    except Exception as exc:
        raise DataflowError('BUDGET_EXCEEDED', 'Native worker environment exceeds control budget') from None
    return values
