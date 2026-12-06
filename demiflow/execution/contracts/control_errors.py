"""Shared declaration, service lifecycle and cooperative stop facts.

These errors carry no operator algorithm or deployment implementation. The
original public modules re-export these same classes for existing callers.
"""


class RuntimeContractError(TypeError):
    """A declared value or runtime call violates its checked contract."""
    __module__ = 'demiflow.data.runtime_contract'


class ServiceStopped(RuntimeError):
    """A fatal service state stops dispatch and cannot become a row verdict."""
    __module__ = 'demiflow.services.request_limits'


class ModelServiceError(RuntimeError):
    """A service deployment failed to become or remain usable."""
    __module__ = 'demiflow.services.contracts'


class ModelServiceConfigurationError(ModelServiceError, ValueError):
    """An invalid service declaration retains the public ValueError contract."""
    __module__ = 'demiflow.services.contracts'


COOPERATIVE_STOP_REASON = 'cooperative:operator_stop_file'
COOPERATIVE_RUN_STOP_REASON = 'cooperative:run_cancelled'
COOPERATIVE_FAILURE_STOP_REASON = 'cooperative:action_failed'
COOPERATIVE_TERMINAL_STOP_REASON = 'cooperative:terminal_satisfied'
_COOPERATIVE_STOPS = {COOPERATIVE_STOP_REASON: 'operator_stop_file',
                      COOPERATIVE_RUN_STOP_REASON: 'run_cancelled',
                      COOPERATIVE_FAILURE_STOP_REASON: 'action_failed',
                      COOPERATIVE_TERMINAL_STOP_REASON: 'terminal_satisfied'}


def cooperative_stop_error(reason):
    """Only an original fixed stop reason allows bounded effect draining."""
    detail = _COOPERATIVE_STOPS.get(reason) if type(reason) is str else None
    return None if detail is None else ServiceStopped(detail)


def is_cooperative_stop_error(error):
    """Recognize the same finite reason vocabulary after error transport."""
    return isinstance(error, ServiceStopped) and str(error) in _COOPERATIVE_STOPS.values()


def is_physical_cleanup_pending(error):
    """Recognize only completely known live-owner waits in a stop response.

    A mixed/truncated group or an unknown effect remains a failure. This
    permits another physical close attempt, never business replay or a refund.
    The bound matches the existing original exception transport vocabulary.
    """
    from .dataflow_errors import DataflowError
    remaining = 32
    def known(value, depth):
        nonlocal remaining
        remaining -= 1
        if remaining < 0 or getattr(value, 'code', None) == 'UNKNOWN_EFFECT':
            return False
        if isinstance(value, BaseExceptionGroup):
            return (depth < 4 and len(value.exceptions) <= 16
                    and all(known(child, depth + 1) for child in value.exceptions))
        return type(value) is DataflowError and value.code == 'CAPACITY_PENDING'
    return known(error, 0)
