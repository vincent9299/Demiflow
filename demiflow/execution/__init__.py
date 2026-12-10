"""Public execution declarations; Dataset.run owns user run selection."""
from importlib import import_module as _import_module

_EXPORTS = {
    "ExecutionConfig": ('demiflow.execution.pipeline.execution_config', 'ExecutionConfig'),
    **{name: ('demiflow.execution.contracts.request_shares', name) for name in (
        "RateLimit", "QuotaLimit", "QuotaRule", "RequestPolicyDeclaration", "RequestResourceDeclaration",
    )},
    "report_run": ('demiflow.execution.journal.run_report', 'report_run'),
    **{name: ('demiflow.execution.contracts.recovery_contract', name) for name in (
        "RunRef", "SourcePosition", "RecoveryContractError", "UnresolvedCommit",
    )},
}


def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute = _EXPORTS[name]
    value = getattr(_import_module(module_name, __name__), attribute)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))


__all__ = [
    "RateLimit", "QuotaLimit", "QuotaRule", "RequestPolicyDeclaration", "RequestResourceDeclaration",
    "ExecutionConfig", "RunRef", "report_run", "SourcePosition", "RecoveryContractError", "UnresolvedCommit",
]
