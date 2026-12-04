"""Data-only worker failures; a fixed exception vocabulary, never remote imports."""
import asyncio
import builtins
import re
import sqlite3
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow_errors import DataflowError, DataflowRecoveryError, DataflowUnresolvedCommit, DATAFLOW_ERROR_CODES
from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from .operator_errors import OperatorFailureSpec, OperatorFailure, operator_failure_spec, operator_failure_data, is_unknown_operator_failure
from .control_errors import RuntimeContractError, ServiceStopped, ModelServiceError, ModelServiceConfigurationError
from .training import FitConflict

_BUILTINS = {name: getattr(builtins, name) for name in (
    'ValueError', 'TypeError', 'KeyError', 'IndexError', 'LookupError', 'TimeoutError',
    'RuntimeError', 'AssertionError', 'OSError', 'FileNotFoundError', 'PermissionError',
    'NotImplementedError', 'ZeroDivisionError', 'MemoryError')}
_KNOWN = {cls.__module__ + '.' + cls.__qualname__: cls for cls in _BUILTINS.values()}
_BUILTIN_BASES = frozenset(_BUILTINS.values())
_OS_ERRORS = frozenset(cls for cls in _BUILTINS.values() if issubclass(cls, OSError))
_KNOWN['sqlite3.OperationalError'] = sqlite3.OperationalError
# Arrow is the shared value codec; this is its fixed invalid-value exception,
# never a domain class resolved from an incoming name.
from pyarrow import ArrowInvalid
_KNOWN[ArrowInvalid.__module__ + '.' + ArrowInvalid.__qualname__] = ArrowInvalid
# Located JSON readers historically expose these parse errors to their callers.
# Admit only the two fixed library classes, never import a remote type name.
try:
    from ijson.common import JSONError, IncompleteJSONError
except ImportError:
    pass
else:
    _KNOWN.update({cls.__module__ + '.' + cls.__qualname__: cls
                   for cls in (JSONError, IncompleteJSONError)})
_KNOWN[asyncio.CancelledError.__module__ + '.' + asyncio.CancelledError.__qualname__] = asyncio.CancelledError
_RECOVERY_TYPE = DataflowRecoveryError.__module__ + '.' + DataflowRecoveryError.__qualname__
_UNRESOLVED_TYPE = DataflowUnresolvedCommit.__module__ + '.' + DataflowUnresolvedCommit.__qualname__
_BUDGET_TYPE = 'demiflow.execution.run_journal.ExecutionBudgetExceeded'
_KNOWN[_BUDGET_TYPE] = ExecutionBudgetExceeded
_KNOWN['demiflow.execution.recovery_contract.RecoveryContractError'] = RecoveryContractError
_KNOWN['demiflow.execution.recovery_contract.UnresolvedCommit'] = UnresolvedCommit
# This exact pure declaration keeps the original training caller/wire contract.
# Its transaction authority remains in 15; unknown subclasses are not admitted.
_KNOWN['demiflow.execution.journal.training_index.FitConflict'] = FitConflict
# Stable public wire names for the original common control classes. Their
# implementations contain no operator algorithms or service runtime imports.
_KNOWN['demiflow.data.runtime_contract.RuntimeContractError'] = RuntimeContractError
_KNOWN['demiflow.services.request_limits.ServiceStopped'] = ServiceStopped
_KNOWN['demiflow.services.contracts.ModelServiceError'] = ModelServiceError
_KNOWN['demiflow.services.contracts.ModelServiceConfigurationError'] = ModelServiceConfigurationError
from demiflow.execution.contracts.errors import _CapacityPending
# Preserve the original non-admission signal so the existing async client
# releases its journal slot and retries; never block the driver response lane.
# The wire vocabulary is stable when the implementation changes module.
_KNOWN['demiflow.operator_llm.stream_recovery._CapacityPending'] = _CapacityPending
_HTTP_TYPE = 'httpx.HTTPStatusError'


def _os_error_fields(value, *, decode=False):
    """Closed, bounded OS facts; never deserialize arbitrary exception args."""
    if (not isinstance(value, Mapping) or not {'errno', 'strerror'} <= set(value)
            or set(value) - {'errno', 'strerror', 'filename', 'filename2'}
            or type(value['errno']) is not int or not -(1 << 31) <= value['errno'] < (1 << 31)
            or value['strerror'] is not None and (
                type(value['strerror']) is not str or len(value['strerror']) > 2048)):
        raise DataflowError('INVALID_CONTRACT', 'Invalid bounded OS failure fields')
    fields = dict(value)
    for key in ('filename', 'filename2'):
        if key not in fields:
            continue
        path = fields[key]
        if path is None or type(path) is str and len(path) <= 4096:
            continue
        if (isinstance(path, Mapping) and set(path) == {'bytes_hex'}
                and type(path['bytes_hex']) is str and len(path['bytes_hex']) <= 8192
                and len(path['bytes_hex']) % 2 == 0
                and re.fullmatch(r'[0-9a-f]*', path['bytes_hex'])):
            if decode:
                fields[key] = bytes.fromhex(path['bytes_hex'])
            continue
        raise DataflowError('INVALID_CONTRACT', 'Invalid bounded OS failure filename')
    return fields


def _os_error_payload(exc):
    number = exc.errno
    if type(number) is not int or not -(1 << 31) <= number < (1 << 31):
        return None  # Preserve the legacy message-only OSError surface.
    text = exc.strerror
    fields = {'errno': number, 'strerror': text[:2048] if type(text) is str else None}
    for key in ('filename', 'filename2'):
        path = getattr(exc, key, None)
        if type(path) is str and len(path) <= 4096:
            fields[key] = path
        elif type(path) is bytes and len(path) <= 4096:
            fields[key] = {'bytes_hex': path.hex()}
        # Oversized/non-data optional fields stay only in bounded diagnostics;
        # they cannot turn exception transport into arbitrary object loading.
    return fields


def _http_status_fields(value, *, redact=False):
    from urllib.parse import urlsplit, urlunsplit
    if (not isinstance(value, Mapping) or set(value) != {'method', 'url', 'status'}
            or type(value['method']) is not str or not re.fullmatch(r'[A-Z]{1,16}', value['method'])
            or type(value['status']) is not int or not 100 <= value['status'] <= 599
            or type(value['url']) is not str or len(value['url']) > 4096):
        raise DataflowError('INVALID_CONTRACT', 'Invalid bounded HTTP failure fields')
    try:
        parts = urlsplit(value['url'])
        if parts.scheme not in {'http', 'https'} or not parts.hostname:
            raise ValueError('HTTP URL required')
        host = '[' + parts.hostname + ']' if ':' in parts.hostname else parts.hostname
        if parts.port is not None:
            host += ':' + str(parts.port)
        safe = urlunsplit((parts.scheme, host, parts.path, '', ''))
        if not redact and safe != value['url']:
            raise ValueError('HTTP failure URL contains nonpublic components')
    except (ValueError, UnicodeError) as error:
        raise DataflowError('INVALID_CONTRACT', 'Invalid public HTTP failure URL') from error
    return {'method': value['method'], 'url': safe, 'status': value['status']}


def _engine_code(value):
    return type(value) is str and value in DATAFLOW_ERROR_CODES and value != 'INTERNAL_PROTOCOL'


def _exception_data(exc, name, default=None):
    """Read existing data fields without invoking a user's attribute hooks."""
    fields = BaseException.__dict__['__dict__'].__get__(exc)
    if name in fields:
        return fields[name]
    for base in type.__getattribute__(type(exc), '__mro__'):
        namespace = type.__getattribute__(base, '__dict__')
        if name not in namespace:
            continue
        value = namespace[name]
        if type(value) in (str, int, bool, type(None)):
            return default if value is None else value
    return default


def _exception_name(exc):
    cls = type(exc)
    module = type.__getattribute__(cls, '__module__')
    qualified = type.__getattribute__(cls, '__qualname__')
    return (module[:128] if type(module) is str else '<unknown>') + '.' + qualified[:256]


def _bounded_message(exc):
    """Project supported existing strings/builtin fields, never arbitrary str.

    Exception args may contain user objects or enormous containers. They are
    not a serializer contract: unknown formatting gets a fixed summary and its
    original type still appears in the bounded frame metadata.
    """
    name = type.__getattribute__(type(exc), '__name__')[:256]
    own = _exception_data(exc, '_message') if isinstance(exc, DataflowError) else None
    if type(own) is str:
        return own[:2048] or name
    if isinstance(exc, OSError):
        number = OSError.errno.__get__(exc)
        text = OSError.strerror.__get__(exc)
        if type(number) is int and -(1 << 31) <= number < 1 << 31 and type(text) in (str, type(None)):
            first, second = OSError.filename.__get__(exc), OSError.filename2.__get__(exc)
            first = first[:4096] if type(first) in (str, bytes) else None
            second = second[:4096] if type(second) in (str, bytes) else None
            # Calling the builtin on a bounded native clone invokes no unknown
            # formatter and preserves familiar errno/path wording.
            known = OSError(number, text[:2048] if text is not None else None, first, None, second)
            return OSError.__str__(known)[:2048]
    if type(exc) is UnicodeDecodeError:
        encoding, raw, start, end, reason = (
            getattr(UnicodeDecodeError, key).__get__(exc)
            for key in ('encoding', 'object', 'start', 'end', 'reason'))
        if (type(encoding) is str and type(raw) is bytes and type(reason) is str
                and type(start) is int and type(end) is int and 0 <= start < end <= len(raw)):
            where = ('byte 0x%02x in position %d' % (raw[start], start) if end == start + 1
                     else 'bytes in position %d-%d' % (start, end - 1))
            return ("'%s' codec can't decode %s: %s" % (encoding[:128], where, reason[:2048]))[:2048]
    args = BaseException.args.__get__(exc)
    if len(args) == 1 and type(args[0]) is str:
        message = args[0][:2048]
        return (repr(message)[:2048] if isinstance(exc, KeyError) else message) or name
    if isinstance(exc, BaseExceptionGroup):
        message = BaseExceptionGroup.message.__get__(exc)
        if type(message) is str:
            return message[:2048] or name
    return name + ' (message formatting unavailable)'


def _frame_traceback(exc, *, maximum):
    """Format a finite suffix of frame identities, without source or locals.

    Walking existing traceback links creates no recursive traceback document.
    Only 32 borrowed frames and bounded filename/function fragments coexist;
    formatting never calls linecache, exception repr or user __str__ hooks.
    """
    from collections import deque
    frames = deque(maxlen=32)
    current = BaseException.__traceback__.__get__(exc)
    while current is not None:
        frames.append(current)
        current = current.tb_next
    parts = []
    remaining = maximum
    # Keep the original type readable even if its remote class is represented
    # by the existing nearest builtin base contract.
    name = _exception_name(exc)
    tail = name[-remaining:]
    remaining -= len(tail)
    for item in reversed(frames):
        code = item.tb_frame.f_code
        line = ('  File "' + code.co_filename[-256:] + '", line ' + str(item.tb_lineno)
                + ', in ' + code.co_name[:128] + '\n')
        if remaining <= 0:
            break
        line = line[-remaining:]
        parts.append(line)
        remaining -= len(line)
    return ''.join(reversed(parts)) + tail


def failure_memory_bound(exc):
    """Pure coexistence bound for this exception's existing data-only shape.

    No message formatting, source access or exception methods execute here.
    The original 32-node/four-depth vocabulary bounds every projected field;
    only actual group membership changes the required workspace.
    """
    remaining = 32

    def visit(error, depth):
        nonlocal remaining
        remaining -= 1
        extra = 18432 if isinstance(error, OSError) else 4120
        trace = 8000 if not depth else 2048
        size = 3 * (4096 + 4 * (trace + 2048 + 512 + extra))
        data = operator_failure_data(error)
        if data is not None:
            # Retained text, worst-case JSON escapes/UTF-8 and frame copies.
            size += 3 * (256 + 24 * len(data))
        if isinstance(error, BaseExceptionGroup) and depth < 4 and remaining:
            children = BaseExceptionGroup.exceptions.__get__(error)
            for index in range(min(16, len(children))):
                if not remaining:
                    break
                size += visit(children[index], depth + 1)
        return size

    return visit(exc, 0)


def failure_code(exc):
    """Keep unknown effects fatal even inside bounded cleanup groups.

    A group outside the existing transport budget cannot prove all its omitted
    members safe. Its summary therefore remains unknown; truncating diagnostics
    must never authorize a retry or turn the group into a definite rejection.
    """
    remaining = 32

    def classify(error, depth):
        nonlocal remaining
        if remaining <= 0:
            return 'UNKNOWN_EFFECT'
        remaining -= 1
        if isinstance(error, UnresolvedCommit) or is_unknown_operator_failure(error):
            return 'UNKNOWN_EFFECT'
        code = _exception_data(error, 'code', 'INTERNAL_PROTOCOL')
        code = code if type(code) is str and code in DATAFLOW_ERROR_CODES else 'INTERNAL_PROTOCOL'
        if code == 'UNKNOWN_EFFECT':
            return code
        if isinstance(error, BaseExceptionGroup):
            children = BaseExceptionGroup.exceptions.__get__(error)
            if depth >= 4 or len(children) > 16:
                return 'UNKNOWN_EFFECT'
            for child in children:
                if classify(child, depth + 1) == 'UNKNOWN_EFFECT':
                    return 'UNKNOWN_EFFECT'
        return code

    return classify(exc, 0)


def _failure_notes(exc):
    # Read the native exception dictionary without invoking a subclass's
    # attribute hooks. Notes are diagnostics, never exception reconstruction.
    values = BaseException.__dict__['__dict__'].__get__(exc, BaseException).get('__notes__')
    if type(values) not in (list, tuple):
        return []
    return [value[:512] for value in values[:4] if type(value) is str]


def _payload_has_http(payload):
    kind = payload.get('error_type')
    return kind == _HTTP_TYPE or (kind == 'builtins.BaseExceptionGroup' and any(
        _payload_has_http(child) for child in payload.get('children', ())))


def failure_payload(exc, *, builtin_base=False, _depth=0, _budget=None):
    """The bounded, data-only description of a failure.

    builtin_base is set by a worker reporting to the caller of its action. A type
    outside the vocabulary is then named by the nearest built-in base class the
    vocabulary has: a user's ``class BadRecord(ValueError)`` or a library's
    ValueError subclass reaches the caller as ValueError with the same message,
    not as an INTERNAL_PROTOCOL engine error. A failure that carries an engine
    error code keeps it, and a type with no such base stays an engine error.
    Replies from the driver to a worker do not set it: there an unknown type must
    remain an engine failure that a row ``catch`` cannot swallow.
    """
    _budget = [32] if _budget is None else _budget
    _budget[0] -= 1
    name = next((name for name, cls in _KNOWN.items() if type(exc) is cls),
                _exception_name(exc))
    message = _bounded_message(exc)
    code = failure_code(exc)
    payload = {'code': code,
            'error_type': name if name in _KNOWN or name in {_RECOVERY_TYPE, _UNRESOLVED_TYPE, _BUDGET_TYPE} else None,
            'message': message[:2048], 'traceback': _frame_traceback(exc, maximum=8000 if not _depth else 2048)}
    spec = operator_failure_spec(exc)
    if (spec is not None and not isinstance(exc, BaseExceptionGroup)
            and not (code == 'UNKNOWN_EFFECT' and spec.kind != 'unknown_effect')):
        payload.update(error_type=spec.tag, operator_error={'kind': spec.kind},
                       code='UNKNOWN_EFFECT' if spec.kind == 'unknown_effect' else 'INTERNAL_PROTOCOL')
        data = operator_failure_data(exc)
        if data is not None:
            payload['operator_error']['data'] = data
    if type(exc) in _OS_ERRORS:
        fields = _os_error_payload(exc)
        if fields is not None:
            payload['os_error'] = fields
    if name == _HTTP_TYPE:
        fields = _http_status_fields({'method': exc.request.method, 'url': str(exc.request.url),
                                     'status': exc.response.status_code}, redact=True)
        # Exception text/traceback can contain headers, credentials or provider
        # body excerpts. HTTP diagnostics carry only the whitelisted public fact.
        payload.update(error_type=_HTTP_TYPE, http=fields, traceback='',
                       message=f"HTTP {fields['status']} for {fields['method']} {fields['url']}")
    if isinstance(exc, UnresolvedCommit):
        payload.update(code='UNKNOWN_EFFECT', error_type=_UNRESOLVED_TYPE)
    if type(exc) is ExecutionBudgetExceeded:
        try:
            budget = _budget_name(exc.budget)
        except DataflowError:
            # Error reporting must still return a control reply. Invalid local
            # exception fields do not become a definite budget rejection.
            payload.update(code='INVALID_CONTRACT', error_type=None,
                           message='Invalid execution budget failure', traceback='')
        else:
            payload.update(code='BUDGET_EXCEEDED', budget=budget)
    if builtin_base and payload['error_type'] is None and not _engine_code(payload['code']):
        base = next((cls for cls in type(exc).__mro__ if cls in _BUILTIN_BASES), None)
        if base is not None:
            payload['error_type'] = base.__module__ + '.' + base.__qualname__
    if _depth:
        payload['traceback'] = payload['traceback'][-2048:]
    if isinstance(exc, BaseExceptionGroup) and _depth < 4 and _budget[0] > 0:
        payload['error_type'] = 'builtins.BaseExceptionGroup'
        children = []
        members = BaseExceptionGroup.exceptions.__get__(exc)
        for child in members[:16]:
            if not _budget[0]:
                break
            children.append(failure_payload(child, builtin_base=builtin_base, _depth=_depth + 1, _budget=_budget))
        payload['children'] = children
        if any(_payload_has_http(child) for child in children):
            payload.update(message='Worker exception group with HTTP status failure', traceback='')
        if len(children) != len(members):
            payload['message'] += ' [additional cleanup errors truncated by control budget]'
    if not _payload_has_http(payload):
        notes = _failure_notes(exc)
        if notes:
            payload['notes'] = notes
            # Share the existing text allowance with traceback, including on
            # another RPC hop; do not enlarge the control failure workspace.
            room = (2048 if _depth else 8000) - sum(map(len, notes))
            payload['traceback'] = payload['traceback'][-room:] if room else ''
    return payload


def _budget_name(value):
    from demiflow.execution.contracts.recovery_contract import identifier
    try:
        identifier(value)  # The original journal admits per-node names with '-'.
    except RecoveryContractError as exc:
        raise DataflowError('INVALID_CONTRACT', 'execution budget name must be a bounded identifier') from exc
    return value


def restore_failure(payload, *, _depth=0, _budget=None):
    _budget = [32] if _budget is None else _budget
    _budget[0] -= 1
    if _budget[0] < 0 or not isinstance(payload, Mapping):
        raise DataflowError('INVALID_CONTRACT', 'failure payload exceeds node budget')
    code = payload.get('code', 'INTERNAL_PROTOCOL')
    if type(code) is not str or type(payload.get('error_type')) not in (str, type(None)):
        raise DataflowError('INVALID_CONTRACT', 'Failure code and type must use the string vocabulary')
    message = payload.get('message') or 'worker failed'
    if type(message) is not str:
        raise DataflowError('INVALID_CONTRACT', 'Failure message must be bounded text')
    message = message[:2048]
    cls = _KNOWN.get(payload.get('error_type'))
    if 'operator_error' in payload:
        declaration = payload['operator_error']
        if not isinstance(declaration, Mapping) or set(declaration) not in ({'kind'}, {'kind', 'data'}):
            raise DataflowError('INVALID_CONTRACT', 'Invalid operator error projection')
        spec = OperatorFailureSpec(payload.get('error_type'), declaration['kind'])
        required = 'UNKNOWN_EFFECT' if spec.kind == 'unknown_effect' else 'INTERNAL_PROTOCOL'
        if code != required:
            raise DataflowError('INVALID_CONTRACT', 'Operator error must retain ' + required)
        error = OperatorFailure(spec, message, data=declaration.get('data'))
    elif payload.get('error_type') == 'builtins.BaseExceptionGroup':
        children = payload.get('children')
        if _depth >= 4 or type(children) not in (list, tuple) or not 1 <= len(children) <= 16:
            raise DataflowError('INVALID_CONTRACT', 'invalid failure group depth/membership')
        error = BaseExceptionGroup(message, [restore_failure(child, _depth=_depth + 1, _budget=_budget) for child in children])
        # UNKNOWN can summarize an omitted member. Preserve that neutral fact
        # across another transport hop even when the bounded children alone
        # would look like ordinary business exceptions.
        if code == 'UNKNOWN_EFFECT' or failure_code(error) == 'UNKNOWN_EFFECT':
            error.code = 'UNKNOWN_EFFECT'
    elif payload.get('error_type') == _RECOVERY_TYPE:
        error = DataflowRecoveryError(code if code in DATAFLOW_ERROR_CODES else 'UNKNOWN_EFFECT', message)
    elif payload.get('error_type') == _UNRESOLVED_TYPE:
        if code != 'UNKNOWN_EFFECT':
            raise DataflowError('INVALID_CONTRACT', 'unresolved publication must retain its unknown-effect classification')
        error = DataflowUnresolvedCommit(message)
    elif payload.get('error_type') == _BUDGET_TYPE:
        if code != 'BUDGET_EXCEEDED':
            raise DataflowError('INVALID_CONTRACT', 'unknown failure cannot be promoted to a definite budget rejection')
        error = ExecutionBudgetExceeded(_budget_name(payload.get('budget')), message=message)
    elif payload.get('error_type') == _HTTP_TYPE:
        import httpx
        fields = _http_status_fields(payload.get('http'))
        request = httpx.Request(fields['method'], fields['url'])
        # Ignore remote text/traceback for this type even if a sender forges it.
        message = f"HTTP {fields['status']} for {fields['method']} {fields['url']}"
        error = httpx.HTTPStatusError(message, request=request,
                                    response=httpx.Response(fields['status'], request=request))
    elif cls is UnresolvedCommit:
        # Compatibility with an older host's fixed legacy exception tag.
        error = DataflowUnresolvedCommit(message)
    elif cls in _OS_ERRORS and 'os_error' in payload:
        fields = _os_error_fields(payload['os_error'], decode=True)
        error = cls(fields['errno'], fields['strerror'])
        for key in ('filename', 'filename2'):
            if key in fields:
                setattr(error, key, fields[key])
    elif cls is not None:
        error = cls(message)
    else:
        error = DataflowError(code if code in DATAFLOW_ERROR_CODES else 'INTERNAL_PROTOCOL', message)
    if code == 'UNKNOWN_EFFECT' and failure_code(error) != 'UNKNOWN_EFFECT':
        # A known exception name cannot turn an unresolved original effect
        # into a catchable business/quota rejection on this or the next hop.
        error = DataflowUnresolvedCommit(message)
    notes = payload.get('notes', ())
    if (type(notes) not in (list, tuple) or len(notes) > 4
            or any(type(note) is not str or len(note) > 512 for note in notes)):
        raise DataflowError('INVALID_CONTRACT', 'Failure notes must be bounded native text')
    if not _payload_has_http(payload):
        for note in notes:
            error.add_note(note)
    else:
        notes = ()
    if payload.get('traceback') and not _payload_has_http(payload):
        if type(payload['traceback']) is not str:
            raise DataflowError('INVALID_CONTRACT', 'Failure traceback must be bounded text')
        room = (2048 if _depth else 8000) - sum(map(len, notes))
        if room:
            error.add_note(payload['traceback'][-room:])
    return error
