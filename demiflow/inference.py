"""Public, declarative request admission shared by native model operators."""
from demiflow.services.adaptive_requests import request_admission_policy


def request_admission_config(value=None, *, concurrency=None):
    """Normalize an adaptive policy without starting workers or model services.

    None preserves fixed operator concurrency. A policy only controls fresh
    requests; it does not change model inputs, retry calls, or resize services.
    """
    if concurrency is not None and (type(concurrency) is not int or concurrency < 1):
        raise ValueError('concurrency must be a positive integer')
    policy = request_admission_policy(value)
    if policy and concurrency is not None and policy['max_concurrency'] > concurrency:
        raise ValueError('Adaptive maximum must not exceed concurrency')
    return policy


def resolve_request_gate(*, policy, gate, concurrency):
    if policy is not None and gate is not None:
        raise ValueError('Choose request_policy or request_gate, not both')
    normalized = request_admission_config(policy, concurrency=concurrency)
    if normalized is None:
        return gate
    from demiflow.services.adaptive_requests import AdaptiveRequestGate
    return AdaptiveRequestGate(normalized)


__all__ = ['request_admission_config']


def request_policy_reference(value):
    """Validate a passive run policy name without constructing a request gate."""
    if value is None:
        return None
    if type(value) is not str:
        raise TypeError('request_policy must name a run request policy, not an adaptive dictionary or gate')
    from demiflow.execution.contracts.recovery_contract import identifier
    return identifier(value)


def named_http_options(options, reference, *, transport):
    """Seal a controllable HTTP path; explicit policies never inherit proxies."""
    if reference is None:
        return options
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    result = dict(options or {})
    if (transport not in {'openai_compatible', 'azure_openai', 'systemone'}
            or any(name in result for name in ('offline_dir', 'offline_store', 'codex_exec',
                                               'codex_agent', 'cli', 'gateway'))):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Named request policy requires a controlled actual HTTP sender')
    if result.get('trust_env', False) is not False:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Named request policy requires trust_env=False for actual egress proof')
    result['trust_env'] = False
    return result
