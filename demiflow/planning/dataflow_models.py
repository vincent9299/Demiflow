"""Assemble the sole model KernelSpec from the operator owner's passive facts."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds, InputPort, KernelSpec, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.planning.dataflow_budget import _model_profile


def _model(operation, facts, *, program_ref, bounds):
    definition = facts['model_definition']
    if (not isinstance(definition, Mapping)
            or set(definition) != {'kind', 'configuration', 'state', 'effect', 'resource_role'}):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Operator has no complete passive model definition')
    kind, state, role = definition['kind'], definition['state'], definition['resource_role']
    config = thaw_json(definition['configuration'])
    # This is the compiler's new declaration identity, over the complete
    # normalized configuration. Program identity still uses the original 06
    # recursion through operator_identity_facts; historical seals are untouched.
    if 'node_id' not in config:
        config['node_id'] = (identity(['routed-prompt', config]) if facts['model'] == 'routed_prompt'
                             else getattr(operation, 'node_id', None) or identity(['model-node', kind, config]))
    profile = _model_profile(role, bounds, config.get('concurrency', 1), state, operation=operation)
    devices = config.get('managed_http_devices')
    if devices:
        profile = replace(profile, requests={**profile.requests,
            'accelerators': [{'type': 'gpu', 'count': len(devices['indices'])}]})
    return KernelSpec(kind=kind, implementation_ref=program_ref, configuration=config,
        inputs=(InputPort('main', 'incremental', 'none', None),), state=state,
        effect=definition['effect'], resource_role=role, profile=profile,
        output_bound_bytes=bounds.max_row_bytes, mergeable=False)


def build_model_factory(operation, *, program_ref: ArtifactRef | None, bounds: Bounds) -> KernelSpec:
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    return _model(operation, describe_operator(operation, bounds=bounds), program_ref=program_ref, bounds=bounds)


def lower_prompt_declaration(operation, declaration, *, program_ref, bounds):
    """Retain the registered compiler signature; domain parsing belongs to 10."""
    return build_model_factory(operation, program_ref=program_ref, bounds=bounds)


def compile_routed_prompt(operation, declaration, *, program_ref, bounds):
    return build_model_factory(operation, program_ref=program_ref, bounds=bounds)
