"""Strict control JSON with a bounded-state shape pass and one parsed tree.

No complete Unicode document or object-pairs list is built. Immutable scalar
leaves are shared by validation/projection/freeze; only containers are rebuilt.
The format proof covers the raw bytes, leaves, six container generations, the
largest scalar decoder scratch and the bounded recursion stack. It is an owned
Python representation bound, not a claim about process RSS or business objects.
"""
import json
import math
import re
from types import MappingProxyType

from .dataflow_errors import DataflowError

_NUMBER = re.compile(rb'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?')
_STRING_BOUNDARY = re.compile(rb'["\\\x00-\x1f]')


def _invalid():
    raise DataflowError('INVALID_CONTRACT', 'Control document is not strict UTF-8 JSON')


def _proof(size, containers, leaves, token, depth):
    # dict: 256 + 64/entry includes table growth, MappingProxy and DTO shells;
    # list: 128 + 16/entry includes append growth and frozen tuple coexistence.
    # Strings use a full UCS-4 ceiling even for ASCII and keys are not interned.
    # Six container trees cover parsed input, projection, constructor kwargs,
    # frozen DTOs and the transient validation/freeze builders. Leaves share.
    return dict(encoded_bytes=size, decoded_upper_bytes=containers+leaves,
        load_peak_bytes=size+leaves+6*containers+16*token+2048*(depth+1)+4096)


class _Parser:
    __slots__ = ('raw', 'pos', 'maximum_depth', 'emit', 'containers', 'leaves', 'token', 'depth', 'nodes', 'available')

    def __init__(self, raw, depth, emit, available=None):
        self.raw, self.pos, self.maximum_depth, self.emit = raw, 0, depth, emit
        self.containers = self.leaves = self.token = self.depth = self.nodes = 0
        self.available = available

    def preflight(self, depth):
        if self.available is not None:
            from .record_codec import _admit
            _admit(len(self.raw)+4096+2048*(depth+1), self.available)

    def white(self):
        raw = self.raw
        while self.pos < len(raw) and raw[self.pos] in b' \t\r\n':
            self.pos += 1

    def string(self):
        raw, start = self.raw, self.pos
        self.pos += 1
        while self.pos < len(raw):
            # Ordinary UTF-8 bytes cannot close or escape a JSON string.
            # Scan that span without copying it or dispatching per byte.
            match = _STRING_BOUNDARY.search(raw, self.pos)
            if match is None:
                _invalid()
            self.pos = match.end()
            byte = raw[self.pos-1]
            if byte == 34:
                span = self.pos-start
                self.leaves += 80+4*span
                self.token = max(self.token, span)
                if not self.emit:
                    return None
                try:
                    # Only this single admitted scalar is copied/decoded.
                    return json.loads(raw[start:self.pos])
                except (ValueError, UnicodeError, OverflowError) as exc:
                    raise DataflowError('INVALID_CONTRACT', 'Invalid control string') from exc
            if byte < 32:
                _invalid()
            if byte == 92:
                self.pos += 1
        _invalid()

    def value(self, depth):
        self.nodes += 1
        self.depth = max(self.depth, depth)
        if self.nodes > 262144:
            raise DataflowError('BUDGET_EXCEEDED', 'Control document exceeds structural bounds')
        self.white()
        raw = self.raw
        if self.pos == len(raw):
            _invalid()
        byte = raw[self.pos]
        if byte == 34:
            return self.string()
        if byte in (123, 91):
            if depth > self.maximum_depth:
                raise DataflowError('BUDGET_EXCEEDED', 'Control document exceeds its original container depth budget')
            mapping = byte == 123
            end = 125 if mapping else 93
            self.containers += 256 if mapping else 128
            result = ({} if mapping else []) if self.emit else None
            self.pos += 1
            self.white()
            if self.pos < len(raw) and raw[self.pos] == end:
                self.pos += 1
                return result
            while True:
                self.white()
                if mapping:
                    if self.pos >= len(raw) or raw[self.pos] != 34:
                        _invalid()
                    key = self.string()
                    if self.emit and key in result:
                        raise DataflowError('INVALID_CONTRACT', 'Control document has a duplicate key')
                    self.white()
                    if self.pos >= len(raw) or raw[self.pos] != 58:
                        _invalid()
                    self.pos += 1
                self.containers += 64 if mapping else 16
                self.preflight(depth+1)
                child = self.value(depth+1)
                if self.emit:
                    if mapping:
                        result[key] = child
                    else:
                        result.append(child)
                self.white()
                if self.pos >= len(raw):
                    _invalid()
                delimiter = raw[self.pos]
                self.pos += 1
                if delimiter == end:
                    return result
                if delimiter != 44:
                    _invalid()
        for literal, result in ((b'true', True), (b'false', False), (b'null', None)):
            if raw.startswith(literal, self.pos):
                self.pos += len(literal)
                self.leaves += 64
                return result
        match = _NUMBER.match(raw, self.pos)
        if match is None:
            _invalid()
        start, self.pos = self.pos, match.end()
        span = self.pos-start
        self.leaves += 64+2*span
        self.token = max(self.token, span)
        if not self.emit:
            return None
        token = raw[start:self.pos]
        try:
            if b'.' in token or b'e' in token or b'E' in token:
                number = float(token)
                if not math.isfinite(number):
                    _invalid()
                return number
            return int(token)
        except (ValueError, OverflowError) as exc:
            raise DataflowError('INVALID_CONTRACT', 'Invalid control number') from exc

    def run(self):
        self.preflight(1)
        result = self.value(1)
        self.white()
        if self.pos != len(self.raw):
            _invalid()
        return result


def _decode_bound(raw, bounds, available=None):
    if type(raw) is not bytes:
        raise DataflowError('INVALID_CONTRACT', 'Control decoder requires original bytes')
    if len(raw) > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Control document exceeds its original byte window')
    parser = _Parser(raw, bounds.max_depth, False, available)
    parser.run()
    return _proof(len(raw), parser.containers, parser.leaves, parser.token, parser.depth)


def control_document_decode_bound(raw, *, bounds):
    """Prove parse/validation/freeze peak from bytes without building a tree."""
    return _decode_bound(raw, bounds)


def decode_control_document(raw, *, bounds, maximum, retained):
    """Admit the complete lifecycle, then construct one tree directly from bytes."""
    from .record_codec import _admit
    # Admit the scanner itself before allocating it, then admit each extra
    # recursion level before descent. A tiny remaining window cannot hide an
    # uncharged full-depth preflight stack, even when the tree will be refused.
    _admit(retained+4096, maximum, retained=retained)
    proof = _decode_bound(raw, bounds, maximum-retained)
    _admit(retained+proof['load_peak_bytes'], maximum, retained=retained)
    return _Parser(raw, bounds.max_depth, True).run()


def control_document_format_bound(value, *, bounds):
    """Same proof for a canonical strict JSON value without encoding a document."""
    from .dataflow_codec import _Projection
    shape = _Projection(bounds, emit=False, exact_only=True)
    shape.json(value, 1)
    containers = leaves = token = depth = 0

    def visit(item, level):
        nonlocal containers, leaves, token, depth
        depth = max(depth, level)
        kind = type(item)
        if kind in (dict, MappingProxyType):
            containers += 256+64*len(item)
            for key, child in item.items():
                visit(key, level)
                visit(child, level+1)
        elif kind in (list, tuple):
            containers += 128+16*len(item)
            for child in item:
                visit(child, level+1)
        elif kind is str:
            span = 2
            for char in item:
                code = ord(char)
                span += (2 if char in '\b\f\n\r\t"\\' else 6 if code < 32
                    else 1 if code < 128 else 2 if code < 2048 else 3 if code < 65536 else 4)
            leaves += 80+4*span
            token = max(token, span)
        elif kind in (int, float):
            span = len(str(item))
            leaves += 64+2*span
            token = max(token, span)
        else:
            leaves += 64
    try:
        visit(value, 1)
    finally:
        visit = None
    return _proof(shape.size, containers, leaves, token, depth)
