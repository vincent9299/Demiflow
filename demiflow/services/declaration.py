"""Domain service declarations for the common sealed HTTP lifecycle.

Only native declarations cross this port. No leases, processes or network
requests are constructed here; the original finite HTTP document is copied and
sealed before the actor is handed to the unified compiler.
"""
import inspect
import os

from demiflow.execution.contracts.dataflow_errors import DataflowError
from .http import ManagedHTTPService, freeze_managed_http, restore_managed_http
from .vllm import VLLMService, _NATIVE_VLLM_METHODS


def validate_endpoint(service, model):
    """Check the original HTTP endpoint binding without constructing a lease."""
    if model.transport not in {'openai_compatible', 'systemone'}:
        raise ValueError('ManagedHTTPService requires openai_compatible or systemone transport')
    endpoint = model.base_url or os.environ.get(model.base_url_env, '')
    if endpoint.rstrip('/') != service.base_url:
        raise ValueError('Prompt endpoint differs from managed service declaration')
    if service.expected_model is not None and service.expected_model != model.name:
        raise ValueError('Prompt model differs from managed service declaration')


def managed_service_declaration(service, model):
    """Normalize native domain configuration to one immutable HTTP contract."""
    if type(service) is VLLMService:
        methods = tuple(inspect.getattr_static(VLLMService, key)
                        for key in ('__init__', 'declaration', 'bind'))
        if methods != _NATIVE_VLLM_METHODS or set(vars(service)) != {'_config', 'root', 'log_path', 'log'}:
            raise DataflowError('INVALID_CONTRACT', 'Managed vLLM service differs from its native declaration')
        service = service.declaration(model)
    # Keep the original exact-type/unknown-state/callback/document-size guard.
    # The copied argv and environment can no longer drift before compilation.
    frozen = freeze_managed_http(service)
    declaration = restore_managed_http(frozen)
    validate_endpoint(declaration, model)
    return declaration
