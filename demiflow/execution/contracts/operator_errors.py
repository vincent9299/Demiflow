"""Passive operator error declarations and their bounded transport carrier.

Operators declare a ``(tag, kind)`` tuple on the exact exception class, without
importing an execution runtime for passive SDK construction. The engine transports
data only; the operator boundary alone maps approved tags back to public types.
No tag grants an import, retry, resource release or execution permission.
"""
from dataclasses import dataclass
import re

from .dataflow_errors import DataflowError


@dataclass(frozen=True)
class OperatorFailureSpec:
    """Inert public error tag and control classification for one exact class.

    ``kind`` is business or unknown_effect. Unknown effects always retain
    UNKNOWN_EFFECT; callers cannot promote them to capacity waits or retries.
    """
    tag: str
    kind: str = 'business'

    def __post_init__(self):
        if (type(self.tag) is not str or not 1 <= len(self.tag) <= 384
                or re.fullmatch(r'[A-Za-z_][A-Za-z0-9_.]*', self.tag) is None
                or type(self.kind) is not str or self.kind not in ('business', 'unknown_effect')):
            raise DataflowError('INVALID_CONTRACT', 'Invalid passive operator error declaration')


class OperatorFailure(DataflowError):
    """Data-only transported error; common modules never construct its domain type.

    ``spec`` is the bounded passive declaration, ``message`` the original
    bounded diagnostic. It deliberately remains an uncatchable engine control
    failure until a trusted operator/public boundary translates the tag.
    """
    def __init__(self, spec, message):
        if type(spec) is not OperatorFailureSpec:
            raise DataflowError('INVALID_CONTRACT', 'Operator failure requires a passive declaration')
        self.spec = spec
        super().__init__('UNKNOWN_EFFECT' if spec.kind == 'unknown_effect' else 'INTERNAL_PROTOCOL', message)


def operator_failure_spec(error):
    """Read exact-class data without descriptors, user hooks or subclass inference."""
    if type(error) is OperatorFailure:
        spec = BaseException.__dict__['__dict__'].__get__(error).get('spec')
        return spec if type(spec) is OperatorFailureSpec else None
    namespace = type.__getattribute__(type(error), '__dict__')
    declaration = namespace.get('__operator_failure_spec__')
    if type(declaration) is tuple and len(declaration) == 2:
        try:
            return OperatorFailureSpec(*declaration)
        except DataflowError:
            # A malformed local user annotation is not a trusted tag and must
            # not break the original bounded failure reporting lane.
            pass
    return None


def is_unknown_operator_failure(error):
    """Unknown-effect subclasses remain fatal without gaining a public type tag."""
    spec = operator_failure_spec(error)
    if spec is not None and spec.kind == 'unknown_effect':
        return True
    for base in type.__getattribute__(type(error), '__mro__'):
        declaration = type.__getattribute__(base, '__dict__').get('__operator_failure_spec__')
        if (type(declaration) is tuple and len(declaration) == 2
                and type(declaration[1]) is str and declaration[1] == 'unknown_effect'):
            return True
    return False
