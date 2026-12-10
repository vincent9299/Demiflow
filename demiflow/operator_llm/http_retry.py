"""Explicit bounded retries of complete saved HTTP errors, never uncertain calls."""
import math
from dataclasses import dataclass


def http_error_retry_policy(value):
    if value is None:
        return None
    if not isinstance(value, dict) or set(value) != {'statuses', 'max_retries', 'backoff_s'}:
        raise ValueError('http_error_retry requires statuses, max_retries and backoff_s')
    statuses, count, delays = value['statuses'], value['max_retries'], value['backoff_s']
    if (not isinstance(statuses, (list, tuple)) or not statuses
            or any(type(s) is not int or not 400 <= s <= 599 for s in statuses)
            or len(set(statuses)) != len(statuses)):
        raise ValueError('Retry statuses must be distinct HTTP errors')
    if type(count) is not int or not 1 <= count <= 5:
        raise ValueError('HTTP max_retries must be in 1..5')
    if (not isinstance(delays, (list, tuple)) or len(delays) != count
            or any(type(d) not in (int, float) or not math.isfinite(d) or not 0 <= d <= 60 for d in delays)):
        raise ValueError('Each HTTP retry requires a finite backoff_s in 0..60')
    return {'statuses': list(statuses), 'max_retries': count, 'backoff_s': list(delays)}


@dataclass(frozen=True)
class HTTPRetryCall:
    request: object
    expected_attempt: int
    expected_status: int
    max_attempts: int
    delay_s: float


@dataclass(slots=True)
class _CompletedHTTPError:
    request: object
    status: int
    attempt: int
    consumed: bool = False


def bind_completed_http_error(error, request, status, attempt):
    """Mark only an actual bounded response after the sender has closed it.

    This proof is live-call-local, never a checkpoint, saved response or request
    refund. It is not reconstructed from an exception message or public metadata.
    """
    from .errors import PromptResponseContractError
    import httpx
    code = (error.response.status_code if isinstance(error, httpx.HTTPStatusError)
            else getattr(error, 'http_status', None))
    if (isinstance(error, (PromptResponseContractError, httpx.HTTPStatusError)) and type(status) is int
            and 400 <= status <= 599 and code == status
            and type(attempt) is int and 1 <= attempt <= 6):
        error._completed_http_error = _CompletedHTTPError(request, status, attempt)


def retry_call(request, error, policy):
    if policy is None:
        return None  # No retry policy: nothing to inspect, and no HTTP library is needed.
    from .errors import PromptResponseContractError
    import httpx
    if not isinstance(error, (PromptResponseContractError, httpx.HTTPStatusError)):
        return None
    proof = getattr(error, '_completed_http_error', None)
    if type(proof) is _CompletedHTTPError:
        if (proof.consumed or proof.request is not request or proof.status not in policy['statuses']
                or not 1 <= proof.attempt <= policy['max_retries']):
            return None
        proof.consumed = True
        return HTTPRetryCall(request, proof.attempt, proof.status, policy['max_retries'] + 1,
                             policy['backoff_s'][proof.attempt - 1])
    if isinstance(error, httpx.HTTPStatusError):
        return None  # Embedding retries require the actual just-closed exchange.
    call = getattr(error, 'call', {})
    ref = call.get('response_ref') or {}
    code = getattr(error, 'http_status', None)
    attempt = ref.get('attempt', 1)
    if (call.get('reused') is not False or code not in policy['statuses']
            or not ref.get('journal_path') or ref.get('kind') != 'response'
            or type(attempt) is not int or not 1 <= attempt <= policy['max_retries']):
        return None
    return HTTPRetryCall(request, attempt, code, policy['max_retries'] + 1,
                         policy['backoff_s'][attempt - 1])
