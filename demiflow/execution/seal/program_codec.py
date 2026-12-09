"""Passive, bounded program reconstruction in the original payload stream.

The pickle envelope contains only scalar/container recipes, never GLOBAL,
REDUCE, NEWOBJ or BUILD. Python declarations are reconstructed explicitly;
neither a constructor nor a user serialization hook is called. The profile is
specific to CPython 3.11's object layout. Other layouts require a new proof.
"""
from __future__ import annotations

import builtins
import contextvars
import threading
from collections import deque
import dis
import abc
import enum
import functools
import pickle
import pickletools
import sys
import time
import types
import typing
from pyarrow import csv as _arrow_csv
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath, PosixPath, WindowsPath

from demiflow.execution.contracts.dataflow_errors import DataflowError
# Fixed engine declarations initialize with the decoder module, just like its
# stdlib helpers. Artifact contents never select an import, and no business
# source module is imported to reconstruct a declaration in a fresh worker.
from demiflow.data import plan as _plan_declarations
from demiflow.data import aggregate as _aggregate_declarations
from demiflow.data import datasource as _source_declarations
from demiflow.data import datasink as _sink_declarations
from demiflow.data import sources as _source_nodes
from demiflow.data import training as _training_declarations
from demiflow.execution.sources import literal_source as _literal_declarations
from demiflow.execution.sources import materialized_input as _input_declarations
from demiflow.execution.outputs import dataflow_handles as _materialized_declarations
from demiflow.lance import model as _write_declarations
from demiflow.operators.request_client import RequestClient as _RequestClient
from demiflow.operators import admission as _admission_declarations
from demiflow import environment as _environment_declarations

PROFILE = 'demiflow.program.recipe.cpython311.64.arrow25.v2'
LIVE_PROFILE = 'demiflow.program.live.cpython311.64.arrow25.v2'
SCHEMA = 'demiflow.program_recipe.v1'
_CODE = ('co_argcount', 'co_posonlyargcount', 'co_kwonlyargcount', 'co_nlocals',
         'co_stacksize', 'co_flags', 'co_code', 'co_consts', 'co_names',
         'co_varnames', 'co_filename', 'co_name', 'co_qualname', 'co_firstlineno',
         'co_linetable', 'co_exceptiontable', 'co_freevars', 'co_cellvars')
_OPS = frozenset(('PROTO FRAME STOP MARK NONE NEWTRUE NEWFALSE BININT BININT1 '
    'BININT2 LONG1 LONG4 BINFLOAT SHORT_BINUNICODE BINUNICODE BINUNICODE8 '
    'SHORT_BINBYTES BINBYTES BINBYTES8 EMPTY_TUPLE TUPLE TUPLE1 TUPLE2 TUPLE3 '
    'EMPTY_LIST APPEND APPENDS EMPTY_DICT SETITEM SETITEMS EMPTY_SET ADDITEMS '
    'FROZENSET MEMOIZE BINGET LONG_BINGET').split())
_ATOMS = (type(None), bool, int, float, str, bytes)
_TYPE_CONSTANTS = {'NoneType': type(None), 'EllipsisType': type(Ellipsis),
                   'NotImplementedType': type(NotImplemented), 'Any': typing.Any,
                   **{'pathlib.' + value.__name__: value for value in
                      (Path, PurePath, PurePosixPath, PureWindowsPath, PosixPath, WindowsPath)}}


def _annotation(value):
    """Check operands before stdlib union equality/hash can call user hooks."""
    if value is typing.Any or type(value) in (type, typing._TypedDictMeta):
        return value
    if type(value) in (types.UnionType, types.GenericAlias):
        if type(value) is types.GenericAlias:
            _annotation(value.__origin__)
        for item in value.__args__:
            if item is not Ellipsis:
                _annotation(item)
        return value
    _fail('Annotation requires an unproved metaclass or hash callback')


def _fail(message, code='UNSUPPORTED_CAPABILITY'):
    raise DataflowError(code, message)


def check_window(loading_bytes, deadline, *, required=0):
    """Check a caller's existing loading window and absolute deadline."""
    if (type(loading_bytes) is not int or not 0 <= loading_bytes < 2**63
            or type(deadline) not in (int, float) or not 0 < deadline < float('inf')):
        _fail('Loading requires an original finite window and absolute deadline', 'INVALID_CONTRACT')
    if time.monotonic() >= deadline:
        _fail('Program loading exceeded its original deadline', 'DEADLINE_EXCEEDED')
    if required > loading_bytes:
        _fail('Program loading exceeds its retained original window', 'RESOURCE_INFEASIBLE')


def _environment():
    if (sys.implementation.name != 'cpython' or sys.version_info[:2] != (3, 11)
            or sys.maxsize != 2**63 - 1):
        _fail('Program decoder profile does not cover this interpreter ABI')
    arrow = sys.modules.get('pyarrow')
    if arrow is not None and arrow.__version__.split('.')[0] != '25':
        _fail('Program decoder profile does not cover this Arrow ABI')


def _reference(value):
    """Reference already-loaded platform/stdlib declarations without imports."""
    if type(value) not in (type, abc.ABCMeta, enum.EnumMeta, types.FunctionType, types.BuiltinFunctionType):
        return None
    module = getattr(value, '__module__', None)
    name = getattr(value, '__qualname__', None)
    if not module or not name or '<locals>' in name:
        return None
    if module.split('.')[0] not in sys.stdlib_module_names and not module.startswith('demiflow.'):
        return None
    current = sys.modules.get(module)
    for part in name.split('.'):
        if current is None:
            return None
        current = vars(current).get(part)
    return (module, name) if current is value else None


def _resolve(module, name):
    if (type(module) is not str or type(name) is not str or
            (module.split('.')[0] not in sys.stdlib_module_names and not module.startswith('demiflow.'))):
        _fail('Program reference is outside the passive declaration profile')
    value = sys.modules.get(module)
    for part in name.split('.'):
        if value is None or not isinstance(value, (type, types.ModuleType)):
            _fail('Program reference is not an already-loaded declaration: ' + module + '.' + name)
        value = vars(value).get(part)
    if not isinstance(value, (type, types.FunctionType, types.BuiltinFunctionType)):
        _fail('Program reference does not name a declaration')
    return value


def _key(value):
    # Container insertion must not execute a business __hash__/__eq__ hook.
    if type(value) in _ATOMS or value is Ellipsis:
        return value
    if type(value) in (tuple, frozenset):
        for item in value:
            _key(item)
        return value
    _fail('Program container key requires an unproved hash callback')


def _object_state(value):
    cls = type(value)
    if type(cls) not in (type, abc.ABCMeta):
        _fail('Program object has an unproved metaclass')
    # The profile copies passive instance storage, not pickle's user callbacks.
    for base in cls.__mro__:
        if base is object:
            continue
        if '__del__' in vars(base):
            _fail('Program finalizer is outside the passive reconstruction profile')
        if '__dict__' in vars(base) and type(vars(base)['__dict__']) is not types.GetSetDescriptorType:
            _fail('Program object has an active dictionary descriptor')
        for name in ('__reduce__', '__reduce_ex__', '__setstate__', '__getstate__'):
            if name in vars(base):
                _fail('Program requires an unproven reconstruction hook: ' + cls.__module__ + '.' + cls.__qualname__ + '.' + name)
    state = object.__getattribute__(value, '__dict__') if cls.__dictoffset__ else {}
    slots = {}
    for base in cls.__mro__:
        for name, descriptor in vars(base).items():
            if type(descriptor) is types.MemberDescriptorType:
                try:
                    slots[name] = descriptor.__get__(value, cls)
                except AttributeError:
                    pass
    return state, slots


# Arrow schema declarations are engine input, not arbitrary IPC messages. Store
# their closed field/type tree; no extension registry, IPC decoder or user
# deserializer participates in reconstruction.
def _arrow_record(value, child):
    pa = sys.modules.get('pyarrow')
    if pa is None:
        return None
    if type(value) is _arrow_csv.ReadOptions:
        # A known passive Arrow declaration. Do not invoke its pickle hooks;
        # the fixed constructor only copies these original scalar/vector fields.
        return ('arrow_csv_read_options', value.use_threads, value.block_size,
                value.skip_rows, value.skip_rows_after_names, tuple(value.column_names),
                value.autogenerate_column_names, value.encoding)
    if isinstance(value, pa.Schema):
        return ('arrow_schema', child(list(value)), child(value.metadata))
    if isinstance(value, pa.Field):
        return ('arrow_field', value.name, child(value.type), value.nullable, child(value.metadata))
    if not isinstance(value, pa.DataType):
        return None
    t = pa.types
    if isinstance(value, pa.BaseExtensionType):
        _fail('Arrow extension reconstruction is outside the passive profile')
    if t.is_struct(value):
        return ('arrow_type', 'struct', child(list(value)))
    if t.is_list(value) or t.is_large_list(value) or t.is_fixed_size_list(value):
        name = 'large_list' if t.is_large_list(value) else 'list_'
        return ('arrow_type', name, child((value.value_field, value.list_size) if t.is_fixed_size_list(value) else (value.value_field,)))
    if t.is_map(value):
        return ('arrow_type', 'map_', child((value.key_field, value.item_field, value.keys_sorted)))
    if t.is_dictionary(value):
        return ('arrow_type', 'dictionary', child((value.index_type, value.value_type, value.ordered)))
    if t.is_timestamp(value):
        return ('arrow_type', 'timestamp', child((value.unit, value.tz)))
    if t.is_duration(value) or t.is_time32(value) or t.is_time64(value):
        name = 'duration' if t.is_duration(value) else 'time32' if t.is_time32(value) else 'time64'
        return ('arrow_type', name, child((value.unit,)))
    if t.is_decimal(value):
        return ('arrow_type', 'decimal' + str(value.bit_width), child((value.precision, value.scale)))
    if t.is_fixed_size_binary(value):
        return ('arrow_type', 'binary', child((value.byte_width,)))
    primitive = {'null', 'bool', 'int8', 'int16', 'int32', 'int64', 'uint8', 'uint16', 'uint32', 'uint64',
                 'halffloat', 'float', 'double', 'string', 'large_string', 'binary', 'large_binary', 'date32[day]', 'date64[ms]'}
    name = str(value)
    if name not in primitive:
        _fail('Arrow type has no bounded passive reconstruction: ' + name)
    return ('arrow_type', {'bool': 'bool_', 'halffloat': 'float16', 'float': 'float32', 'double': 'float64',
                          'date32[day]': 'date32', 'date64[ms]': 'date64'}.get(name, name), child(()))


def recipe(value, *, maximum, allow_live=False):
    """Describe ordinary cold programs without running constructors/reducers."""
    _environment()
    nodes, seen, held = [], {}, []
    namespaces = {}
    size = 0

    def add(value, depth=0):
        nonlocal size
        if depth > 128 or len(nodes) >= 100000:
            _fail('Program recipe exceeds its structural limit', 'BUDGET_EXCEEDED')
        key = id(value)
        if key in seen:
            return seen[key]
        index = len(nodes)
        seen[key] = index
        held.append(value)
        nodes.append(None)
        size += 512
        if size > maximum:
            _fail('Program recipe exceeds the original preparation window', 'BUDGET_EXCEEDED')
        child = lambda item: add(item, depth + 1)
        kind = type(value)
        if allow_live and kind.__module__ == '_thread' and kind.__name__ in ('lock', 'RLock'):
            record = ('live_resource', kind.__name__)
        elif allow_live and kind is contextvars.ContextVar:
            # A current-attempt binding keeps the original variable. Both its
            # default and its current value can retain objects; traverse them
            # with the same finite recipe budget, without reconstructing the
            # native ContextVar or running a business callback.
            try:
                default = contextvars.Context().run(value.get)
            except LookupError:
                default = None
            record = ('live_object', 'ContextVar', child((value.name, default, value.get(default))))
        elif allow_live and kind in (threading.Event, threading.Barrier, threading.Condition):
            state = dict(object.__getattribute__(value, '__dict__'))
            fields = {threading.Event: {'_cond', '_flag'},
                      threading.Barrier: {'_cond', '_action', '_timeout', '_parties', '_state', '_count'},
                      threading.Condition: {'_lock', 'acquire', 'release', '_release_save',
                                            '_acquire_restore', '_is_owned', '_waiters'}}
            if set(state) - fields[kind]:
                _fail('Live synchronization object has unproved additional state')
            if kind is threading.Condition:
                lock = state['_lock']
                for name in ('acquire', 'release', '_release_save', '_acquire_restore', '_is_owned'):
                    method = state.pop(name, None)
                    if method is not None and (type(method) is not types.BuiltinMethodType
                            or method.__self__ is not lock):
                        _fail('Live condition has an unproved lock callback')
                waiters = state['_waiters']
                if type(waiters) is not deque or waiters:
                    _fail('Live condition must be quiescent at program admission')
                state['_waiters'] = ()
            # This record is a retained-shape proof only. The cold decoder
            # cannot recreate a live synchronization owner from it.
            record = ('live_object', kind.__name__, child(state))
        elif kind in _ATOMS:
            if kind is str:
                size += 4 * len(value)
            # Existing immutable bytes are streamed from their original owner;
            # the preparation recipe holds a reference, not another body.
            elif kind is int:
                size += (value.bit_length() + 7) // 8
            record = ('atom', value)
        elif value is Ellipsis:
            record = ('ellipsis',)
        elif any(value is item for item in _TYPE_CONSTANTS.values()):
            record = ('type_constant', next(name for name, item in _TYPE_CONSTANTS.items() if value is item))
        elif kind in (types.UnionType, types.GenericAlias):
            _annotation(value)
            record = (('union', child(value.__args__)) if kind is types.UnionType else
                      ('generic_alias', child(value.__origin__), child(value.__args__)))
        elif kind in (list, tuple, set, frozenset):
            size += 512 * len(value)
            if size > maximum:
                _fail('Program container exceeds its preparation window', 'BUDGET_EXCEEDED')
            record = (kind.__name__, [child(x) for x in value])
        elif kind in (dict, types.MappingProxyType):
            size += 1024 * len(value)
            if size > maximum:
                _fail('Program mapping exceeds its preparation window', 'BUDGET_EXCEEDED')
            record = ('mapping' if kind is types.MappingProxyType else 'dict',
                      [(child(k), child(v)) for k, v in value.items()])
        elif kind is types.CodeType:
            record = ('code', [child(getattr(value, attr)) for attr in _CODE])
        elif (reference := _reference(value)) is not None:
            record = ('reference', *reference)
        elif kind is types.FunctionType:
            names = set()
            def globals_used(code):
                # Attribute and method names are not global dependencies.
                # Capturing a coincidentally named global can pull unrelated
                # driver-only declarations into an otherwise passive program.
                names.update(instruction.argval for instruction in dis.get_instructions(code)
                    if instruction.opname in {'LOAD_GLOBAL', 'STORE_GLOBAL', 'DELETE_GLOBAL', 'LOAD_NAME'})
                for const in code.co_consts:
                    if type(const) is types.CodeType:
                        globals_used(const)
            globals_used(value.__code__)
            globals_used = None  # Release the recursive helper and its frame.
            group = id(value.__globals__)
            if group not in namespaces:
                namespace = {}
                namespaces[group] = (namespace, child(namespace))
            namespace, namespace_index = namespaces[group]
            names.update(('__name__', '__package__', '__file__', '__path__'))
            for name in sorted(names):
                if name not in namespace and name in value.__globals__ and name != '__builtins__':
                    # Publish membership before recursive function discovery.
                    namespace[name] = value.__globals__[name]
                    nodes[namespace_index][1].append((child(name), child(namespace[name])))
            record = ('function', child(value.__code__), namespace_index,
                      child(value.__defaults__), child(value.__kwdefaults__),
                      child(value.__closure__), value.__module__, value.__qualname__,
                      child(value.__dict__), child(value.__annotations__))
        elif kind is types.CellType:
            try:
                record = ('cell', child(value.cell_contents))
            except ValueError:
                record = ('cell', None)
        elif kind is typing._TypedDictMeta:
            allowed = {'__module__', '__annotations__', '__orig_bases__', '__dict__', '__weakref__',
                       '__doc__', '__required_keys__', '__optional_keys__', '__total__'}
            if set(vars(value)) - allowed or value.__bases__ != (dict,):
                _fail('TypedDict declaration contains non-schema class behavior')
            record = ('typed_dict', value.__name__, value.__module__, value.__qualname__,
                child(value.__annotations__), child(value.__required_keys__),
                child(value.__optional_keys__), value.__total__)
        elif kind in (type, abc.ABCMeta):
            if any('__del__' in vars(base) for base in value.__mro__):
                _fail('Program finalizer is outside the passive reconstruction profile')
            if any('__init_subclass__' in vars(b) for b in value.__mro__[1:-1]):
                _fail('Program class has an unproven subclass constructor')
            attrs = {}
            for name, item in vars(value).items():
                if name in ('__dict__', '__weakref__', '_abc_impl') or type(item) is types.MemberDescriptorType:
                    continue
                if hasattr(type(item), '__set_name__') and type(item) is not property:
                    _fail('Program class requires an unproven descriptor constructor')
                attrs[name] = item
            record = ('class', value.__name__, value.__module__, value.__qualname__,
                      child(value.__bases__), child(attrs))
        elif kind in (staticmethod, classmethod):
            record = (kind.__name__, child(value.__func__))
        elif kind is property:
            record = ('property', *(child(x) for x in (value.fget, value.fset, value.fdel, value.__doc__)))
        elif kind is functools.partial:
            record = ('partial', child(value.func), child(value.args), child(value.keywords), child(value.__dict__))
        elif kind is types.MethodType:
            record = ('method', child(value.__func__), child(value.__self__))
        elif type(kind) is enum.EnumMeta and _reference(kind) is not None:
            record = ('enum', child(kind), value.name)
        elif kind is types.ModuleType:
            # Business modules are passive namespaces. Reconstruct captured
            # definitions; never execute their top-level source on loading.
            if (value.__name__.split('.')[0] in sys.stdlib_module_names
                    or value.__name__ == 'pyarrow' and sys.modules.get('pyarrow') is value):
                # Arrow is already part of this decoder's fixed ABI profile.
                # Keep the loaded module reference; traversing its native
                # classes would require unsupported reconstruction hooks.
                record = ('module_reference', value.__name__)
            elif value.__name__.startswith('demiflow.'):
                record = ('module_reference', value.__name__)
            else:
                group = id(vars(value))
                if group not in namespaces:
                    namespace = {}
                    namespaces[group] = (namespace, child(namespace))
                namespace, namespace_index = namespaces[group]
                for name, item in vars(value).items():
                    if name not in namespace and (not name.startswith('__') or
                            name in ('__name__', '__package__', '__file__', '__path__')):
                        namespace[name] = item
                        nodes[namespace_index][1].append((child(name), child(item)))
                record = ('module', value.__name__, namespace_index)
        elif isinstance(value, PurePath):
            record = ('path', str(value))
        elif kind is bytearray:
            record = ('bytearray', bytes(value))
        elif kind is range:
            record = ('range', value.start, value.stop, value.step)
        elif kind is _RequestClient:
            if value._runtime is not None:
                _fail('A bound request client cannot become a program declaration', 'INVALID_CONTRACT')
            # This platform declaration has a reducer for ordinary pickle.
            # Copy only its passive policy, never invoke that reducer or carry
            # a live resource binding into the loading phase.
            record = ('request_client', value._policy_ref)
        elif (arrow := _arrow_record(value, child)) is not None:
            record = arrow
        else:
            state, slots = _object_state(value)
            record = ('object', child(kind), child(state), child(slots))
        nodes[index] = record
        if size > maximum:
            _fail('Program recipe exceeds the original preparation window', 'BUDGET_EXCEEDED')
        return index

    root = add(value)
    add = None  # Do not leave a recursive closure retaining the whole recipe.
    return (SCHEMA, root, nodes)


def _identity_bytes(identities):
    # Canonical bytes remove Python alias/memo differences after manifest JSON
    # decoding, while keeping the original semantic code pin unchanged.
    from demiflow.execution.contracts.recovery_contract import document
    return None if identities is None else document(identities)


def encode(value, *, maximum, allow_live=False, identities=None):
    """Encode only passive recipes into the original charged payload stream."""
    document = (*recipe(value, maximum=maximum, allow_live=allow_live), _identity_bytes(identities))
    raw = pickle.dumps(document, protocol=4)
    if len(raw) > maximum:
        _fail('Program encoding exceeds the original preparation window', 'BUDGET_EXCEEDED')
    retained, peak = analyse(raw, maximum=maximum)
    return raw, retained, peak


def _primitive(raw, *, maximum):
    # Scan before pickle can allocate memo entries or invoke an opcode. The
    # closed producer uses dense MEMOIZE only (no attacker-sized PUT index).
    if 4096 + 16 * len(raw) > maximum:
        _fail('Program recipe parsing exceeds its original window', 'RESOURCE_INFEASIBLE')
    memo = count = position = 0
    view = memoryview(raw)
    while position < len(view):
        info = pickletools.code2op.get(chr(view[position]))
        position += 1
        count += 1
        if info is None or info.name not in _OPS:
            _fail('Program payload is not the closed passive recipe format')
        width = None if info.arg is None else info.arg.n
        argument = None
        if width is not None:
            prefix = width if width >= 0 else {-2: 1, -3: 4, -4: 4, -5: 8}[width]
            if position + prefix > len(view):
                _fail('Truncated program opcode header', 'CORRUPT_ARTIFACT')
            argument = int.from_bytes(view[position:position + prefix], 'little')
            position += prefix
            if width < 0:
                position += argument
                if position > len(view):
                    _fail('Program literal exceeds its authenticated extent', 'CORRUPT_ARTIFACT')
        if info.name == 'PROTO' and argument != 4:
            _fail('Program payload is not the closed passive recipe format')
        if info.name in ('BINGET', 'LONG_BINGET') and not 0 <= argument < memo:
            _fail('Program recipe memo reference is invalid', 'CORRUPT_ARTIFACT')
        if info.name == 'MEMOIZE':
            memo += 1
        if info.name == 'FRAME' and argument > len(view) - position:
            _fail('Program recipe frame exceeds its authenticated extent', 'CORRUPT_ARTIFACT')
        if info.name == 'STOP' and position != len(view):
            _fail('Program has trailing bytes after its passive envelope', 'CORRUPT_ARTIFACT')
    del view
    # Every opcode contributes at most one primitive object/container slot,
    # plus stack and memo entries. 512 covers their CPython-3.11 allocated
    # headers/table capacity, 16*N covers decoded Unicode and encoded copies.
    metadata = 4096 + count * 512 + len(raw) * 16
    if metadata > maximum:
        _fail('Program recipe parsing exceeds its original window', 'RESOURCE_INFEASIBLE')
    value = pickle.loads(raw)
    if (type(value) is not tuple or len(value) != 4 or value[0] != SCHEMA
            or type(value[1]) is not int or type(value[2]) is not list
            or not 0 <= value[1] < len(value[2])):
        _fail('Invalid program recipe envelope', 'CORRUPT_ARTIFACT')
    return value, metadata


def analyse(raw, *, maximum):
    """Prove the controlled decoder's object inventory, never execute it."""
    _environment()
    value, metadata = _primitive(raw, maximum=maximum)
    return _analyse_document(value, metadata=metadata, maximum=maximum)


def _analyse_document(value, *, metadata, maximum):
    nodes = value[2]
    retained = 4096
    if value[3] is not None:
        from demiflow.execution.contracts.record_codec import raw_workspace
        if type(value[3]) is not bytes:
            _fail('Invalid original program identities', 'CORRUPT_ARTIFACT')
        # Scan the original identity bytes before JSON parsing, so a wide
        # string is charged as a string, not as one object per encoded byte.
        # Include duplicate-key hook pairs and the original encoded pin.
        retained += raw_workspace(value[3], typed=False) + 72 * value[3].count(b':') + 64 * value[3].count(b'{')
    arities = {'atom': 2, 'ellipsis': 1, 'list': 2, 'tuple': 2, 'set': 2,
        'frozenset': 2, 'dict': 2, 'mapping': 2, 'code': 2, 'reference': 3,
        'function': 10, 'cell': 2, 'class': 6, 'staticmethod': 2, 'classmethod': 2,
        'property': 5, 'partial': 5, 'method': 3, 'module': 3,
        'module_reference': 2, 'path': 2, 'bytearray': 2, 'range': 4, 'object': 4,
        'enum': 3, 'live_resource': 2, 'live_object': 3, 'arrow_schema': 3, 'arrow_field': 5, 'arrow_type': 3,
        'type_constant': 2, 'union': 2, 'generic_alias': 3, 'request_client': 2,
        'arrow_csv_read_options': 8, 'typed_dict': 8}
    if len(nodes) > 100000:
        _fail('Program recipe exceeds its structural limit', 'CORRUPT_ARTIFACT')
    layouts, visiting = {}, set()
    def record_at(index):
        if type(index) is not int or not 0 <= index < len(nodes):
            _fail('Invalid reconstruction layout reference', 'CORRUPT_ARTIFACT')
        record = nodes[index]
        if type(record) is not tuple or not record or type(record[0]) is not str:
            _fail('Invalid reconstruction layout', 'CORRUPT_ARTIFACT')
        return record
    def entries(index):
        record = record_at(index)
        return record[1] if record[0] in ('dict', 'list', 'tuple') else ()
    def atom(index):
        record = record_at(index)
        return record[1] if record[0] == 'atom' else None
    def layout(index):
        if index in layouts:
            return layouts[index]
        if index in visiting or len(visiting) >= 128:
            _fail('Cyclic or excessive class layout', 'CORRUPT_ARTIFACT')
        visiting.add(index)
        record = record_at(index)
        if record[0] == 'reference':
            cls = _resolve(*record[1:])
            if not isinstance(cls, type):
                _fail('Instance layout does not name a class', 'CORRUPT_ARTIFACT')
            result = len(cls.__mro__), cls.__basicsize__ + 512
        elif record[0] == 'class':
            parents = [layout(parent) for parent in entries(record[4])]
            slots = 0
            for key, item in entries(record[5]):
                if atom(key) == '__slots__':
                    slots = 1 if type(atom(item)) is str else len(entries(item))
            # Repeated ancestry only overestimates. Store two integers per
            # class, never an O(classes²) copied transitive-ancestor cache.
            result = (min(len(nodes), 1 + sum(n for n, _ in parents)),
                      512 + 8 * slots + sum(size for _, size in parents))
        else:
            _fail('Unproved instance layout', 'CORRUPT_ARTIFACT')
        visiting.remove(index)
        layouts[index] = result
        return result
    layout_workspace = 0
    for index, record in enumerate(nodes):
        if (type(record) is not tuple or not record or type(record[0]) is not str
                or record[0] not in arities or len(record) != arities[record[0]]):
            _fail('Invalid program reconstruction instruction', 'CORRUPT_ARTIFACT')
        tag = record[0]
        # Heap types include their MRO, slots, method caches and dictionaries;
        # code/function/object headers use separate caps, not a payload ratio.
        retained += {'class': 65536, 'typed_dict': 65536, 'code': 16384, 'function': 2048, 'live_resource': 16384, 'arrow_schema': 65536, 'arrow_field': 65536, 'arrow_type': 65536}.get(tag, 512)
        if tag in ('list', 'tuple', 'set', 'frozenset', 'dict', 'mapping', 'code'):
            if type(record[1]) is not list:
                _fail('Invalid program sequence instruction', 'CORRUPT_ARTIFACT')
            retained += len(record[1]) * 512
        if tag == 'arrow_csv_read_options':
            _, threads, block, skip, after, names, automatic, encoding = record
            if (type(threads) is not bool or type(automatic) is not bool
                    or any(type(v) is not int or not 0 <= v < 2**63 for v in (block, skip, after))
                    or block == 0 or type(names) is not tuple or any(type(v) is not str for v in names)
                    or type(encoding) is not str):
                _fail('Invalid passive Arrow CSV read options', 'CORRUPT_ARTIFACT')
            # Keep the Python declaration and its copied C++ string/vector
            # storage together; this bound is checked before the constructor.
            retained += 65536 + 512 * len(names) + 8 * sum(len(v) for v in (*names, encoding))
        if tag == 'class':
            ancestors, _ = layout(index)
            retained += 64 * ancestors + 128 * len(entries(record[5]))
            layout_workspace = max(layout_workspace, 128 * sum(layout(base)[0] for base in entries(record[4])))
        elif tag == 'object':
            retained += layout(record[1])[1] + 128 * len(entries(record[2]))
        elif tag == 'function':
            retained += 128 * len(entries(record[8]))
        elif tag in ('union', 'generic_alias'):
            # Union construction copies/deduplicates argument vectors. Every
            # intermediate vector is bounded by the same original arguments.
            retained += 1024 * len(entries(record[-1]))
            layout_workspace = max(layout_workspace, 1024 * len(entries(record[-1])))
        elif tag in ('arrow_schema', 'arrow_field', 'arrow_type'):
            # C++ schema/struct vectors and metadata are copied per owner,
            # even when several recipe instructions share one input list/map.
            if tag == 'arrow_schema':
                retained += 128 * len(entries(record[1]))
                metadata_index = record[2]
            elif tag == 'arrow_field':
                metadata_index = record[4]
            else:
                retained += 128 * len(entries(record[2]))
                for item in entries(record[2]):
                    literal = atom(item)
                    if type(literal) in (str, bytes):
                        retained += 16 * len(literal)
                metadata_index = None
            if metadata_index is not None:
                for key, item in entries(metadata_index):
                    key_value, item_value = atom(key), atom(item)
                    if type(key_value) is not bytes or type(item_value) is not bytes:
                        _fail('Arrow metadata requires passive bytes', 'CORRUPT_ARTIFACT')
                    retained += 128 + len(key_value) + len(item_value)
        for field in record[1:]:
            if type(field) in (str, bytes):
                retained += len(field) * 16
            elif type(field) is int:
                retained += (field.bit_length() + 7) // 8 * 4
        if retained + metadata + layout_workspace > maximum:
            _fail('Program reconstruction exceeds its original window', 'RESOURCE_INFEASIBLE')
    result = retained, retained + metadata + layout_workspace
    # Recursive local functions otherwise form a GC cycle that retains the
    # parsed body into the next decode pass. Release it synchronously.
    layout = record_at = entries = atom = None
    return result


def decode(raw, *, loading_bytes, deadline, retained_bytes, decode_peak_bytes, source_paths=None,
           expected_pin=None, occurrence_id=None, shared_members=None, identities_out=None):
    """Rebuild a proved program without imports, constructors or pickle hooks."""
    check_window(loading_bytes, deadline, required=decode_peak_bytes)
    proven = analyse(raw, maximum=decode_peak_bytes)
    if proven != (retained_bytes, decode_peak_bytes):
        _fail('Program loading proof differs from its authenticated recipe', 'CORRUPT_ARTIFACT')
    document, _ = _primitive(raw, maximum=decode_peak_bytes)
    root, nodes, identities = document[1:]
    if identities is not None:
        import json
        from demiflow.execution.contracts.dataflow_codec import _scan_depth, _no_duplicate_keys, _reject_constant
        _scan_depth(identities, 64)
        identities = json.loads(identities, object_pairs_hook=_no_duplicate_keys, parse_constant=_reject_constant)
        if type(identities) is not dict or any(type(k) is not str or type(v) is not dict for k, v in identities.items()):
            _fail('Invalid original program identities', 'CORRUPT_ARTIFACT')
    if expected_pin is not None:
        members = (occurrence_id,) if shared_members is None else shared_members
        if (type(identities) is not dict or set(identities) != set(members)
                or identities.get(occurrence_id) != expected_pin):
            _fail('Program payload differs from its sealed original code pin', 'CODE_MISMATCH')
        if identities_out is not None:
            identities_out.update(identities)
    values, active, pending = {}, set(), []
    module_namespaces = {}
    for index, record in enumerate(nodes):
        if record[0] == 'module':
            namespace = record[2]
            if namespace in module_namespaces:
                _fail('Two module owners share an invalid namespace', 'CORRUPT_ARTIFACT')
            module_namespaces[namespace] = index

    def get(index):
        check_window(loading_bytes, deadline)
        if type(index) is not int or not 0 <= index < len(nodes):
            _fail('Invalid program object reference', 'CORRUPT_ARTIFACT')
        if index in values:
            return values[index]
        if index in module_namespaces:
            get(module_namespaces[index])
            return values[index]
        if index in active:
            _fail('Program contains an unsupported immutable construction cycle')
        active.add(index)
        tag, *args = nodes[index]
        if tag == 'atom':
            result = args[0]
            if type(result) not in _ATOMS:
                _fail('Invalid passive program atom', 'CORRUPT_ARTIFACT')
        elif tag == 'ellipsis':
            result = Ellipsis
        elif tag == 'type_constant':
            if type(args[0]) is not str or args[0] not in _TYPE_CONSTANTS:
                _fail('Invalid builtin annotation constant', 'CORRUPT_ARTIFACT')
            result = _TYPE_CONSTANTS[args[0]]
        elif tag in ('union', 'generic_alias'):
            operands = get(args[-1])
            if type(operands) is not tuple or not operands:
                _fail('Invalid passive annotation operands', 'CORRUPT_ARTIFACT')
            for operand in operands:
                if operand is not Ellipsis:
                    _annotation(operand)
            if tag == 'generic_alias':
                result = types.GenericAlias(_annotation(get(args[0])), operands)
            else:
                result = operands[0]
                for operand in operands[1:]:
                    # The explicit builtin slot cannot invoke a metaclass's
                    # __or__ override; operands were checked before hashing.
                    slot = types.UnionType if type(result) is types.UnionType else types.GenericAlias if type(result) is types.GenericAlias else type
                    result = slot.__or__(result, operand)
                    if result is NotImplemented:
                        _fail('Unsupported passive union operand')
        elif tag in ('list', 'dict', 'set', 'cell', 'module'):
            result = {'list': list, 'dict': dict, 'set': set,
                      'cell': types.CellType, 'module': lambda: types.ModuleType(args[0])}[tag]()
            values[index] = result
            if tag == 'module':
                namespace = args[1]
                if type(namespace) is not int or not 0 <= namespace < len(nodes) or nodes[namespace][0] != 'dict':
                    _fail('Module namespace is not passive storage', 'CORRUPT_ARTIFACT')
                values[namespace] = result.__dict__
                pending.append((namespace, 'dict', nodes[namespace][1:]))
            pending.append((index, tag, args))
        elif tag in ('tuple', 'frozenset'):
            result = (tuple if tag == 'tuple' else frozenset)(
                get(i) if tag == 'tuple' else _key(get(i)) for i in args[0])
        elif tag == 'mapping':
            result = types.MappingProxyType({_key(get(k)): get(v) for k, v in args[0]})
        elif tag == 'reference':
            result = _resolve(*args)
        elif tag == 'module_reference':
            name = args[0]
            if (type(name) is not str or name not in sys.modules or
                    name.split('.')[0] not in sys.stdlib_module_names
                    and not name.startswith('demiflow.') and name != 'pyarrow'):
                _fail('Program requires an unproved module import')
            result = sys.modules[name]
        elif tag == 'code':
            if len(args[0]) != len(_CODE):
                _fail('Program code ABI differs', 'CORRUPT_ARTIFACT')
            fields = [get(i) for i in args[0]]
            if (any(type(fields[i]) is not int or fields[i] < 0 for i in (0, 1, 2, 3, 4, 5, 13))
                    or type(fields[6]) is not bytes or type(fields[9]) is not tuple
                    or fields[3] != len(fields[9]) or fields[0] + fields[2] > fields[3]
                    or fields[4] > len(fields[6]) + fields[3]):
                _fail('Program code allocation exceeds its structural proof', 'CORRUPT_ARTIFACT')
            result = types.CodeType(*fields)
        elif tag == 'function':
            code, namespace, defaults, kwdefaults, closure, module, name, attrs, annotations = args
            code_value = get(code)
            if source_paths is not None and module in source_paths:
                code_value = code_value.replace(co_filename=str(source_paths[module]))
            namespace_value = get(namespace)
            if type(namespace_value) is not dict:
                _fail('Function globals are not passive storage', 'CORRUPT_ARTIFACT')
            namespace_value['__builtins__'] = vars(builtins)
            if source_paths is not None and module in source_paths:
                namespace_value['__file__'] = str(source_paths[module])
            result = types.FunctionType(code_value, namespace_value,
                code_value.co_name,
                get(defaults), get(closure))
            values[index] = result
            pending.append((index, tag, args))
        elif tag == 'typed_dict':
            name, module, qualname, annotations, required, optional, total = args
            if any(type(v) is not str for v in (name, module, qualname)) or type(total) is not bool:
                _fail('Invalid passive TypedDict declaration', 'CORRUPT_ARTIFACT')
            # Only the fixed stdlib metaclass creates an empty schema shell.
            # Its passive annotations are installed after all containers fill.
            result = typing.TypedDict(name, {}, total=total)
            type.__setattr__(result, '__module__', module)
            type.__setattr__(result, '__qualname__', qualname)
            values[index] = result
            pending.append((index, tag, args))
        elif tag == 'class':
            name, module, qualname, bases, attrs = args
            parents = get(bases)
            if (type(parents) is not tuple or any(type(p) not in (type, abc.ABCMeta) or
                    any('__init_subclass__' in vars(b) for b in p.__mro__ if b is not object)
                    for p in parents)):
                _fail('Program class requires an unproved metaclass/subclass hook')
            # Slots must exist when the heap type is allocated. Only strings
            # from the passive attribute dictionary may select slot names.
            attr_record = nodes[attrs]
            slots = None
            if attr_record[0] != 'dict':
                _fail('Invalid class attribute recipe', 'CORRUPT_ARTIFACT')
            for key, value in attr_record[1]:
                if get(key) == '__del__':
                    _fail('Program finalizer is outside the passive reconstruction profile')
                if get(key) == '__slots__':
                    slots = get(value)
            namespace = {'__module__': module, '__qualname__': qualname}
            if slots is not None:
                namespace['__slots__'] = slots
            metaclass = abc.ABCMeta if any(type(p) is abc.ABCMeta for p in parents) else type
            result = metaclass(name, parents, namespace)
            if metaclass is abc.ABCMeta:
                for key, item in attr_record[1]:
                    if get(key) == '__abstractmethods__':
                        abstract = get(item)
                        if type(abstract) is not frozenset or any(type(n) is not str for n in abstract):
                            _fail('Invalid abstract declaration', 'CORRUPT_ARTIFACT')
                        type.__setattr__(result, '__abstractmethods__', abstract)
            values[index] = result
            pending.append((index, tag, args))
        elif tag == 'object':
            cls = get(args[0])
            if type(cls) not in (type, abc.ABCMeta):
                _fail('Program instance requires an unproved metaclass')
            if any('__del__' in vars(base) for base in cls.__mro__):
                _fail('Program finalizer is outside the passive reconstruction profile')
            result = object.__new__(cls)
            values[index] = result
            pending.append((index, tag, args))
        elif tag in ('staticmethod', 'classmethod'):
            result = (staticmethod if tag == 'staticmethod' else classmethod)(get(args[0]))
        elif tag == 'property':
            result = property(*(get(i) for i in args))
        elif tag == 'partial':
            result = functools.partial(get(args[0]))
            values[index] = result
            pending.append((index, tag, args))
        elif tag == 'method':
            result = types.MethodType(get(args[0]), get(args[1]))
        elif tag == 'enum':
            cls = get(args[0])
            if type(cls) is not enum.EnumMeta or type(args[1]) is not str:
                _fail('Invalid enum declaration', 'CORRUPT_ARTIFACT')
            result = cls.__members__[args[1]]
        elif tag.startswith('arrow_'):
            pa = sys.modules.get('pyarrow')
            if pa is None:
                _fail('Arrow schema requires the original engine Arrow runtime')
            if tag == 'arrow_csv_read_options':
                threads, block, skip, after, names, automatic, encoding = args
                result = _arrow_csv.ReadOptions(use_threads=threads, block_size=block,
                    skip_rows=skip, skip_rows_after_names=after, column_names=list(names),
                    autogenerate_column_names=automatic, encoding=encoding)
            elif tag == 'arrow_schema':
                fields, metadata = get(args[0]), get(args[1])
                # The field list's shell is populated below, so explicitly
                # collect its immutable members for the C++ constructor.
                fields = [get(i) for i in nodes[args[0]][1]]
                metadata = None if metadata is None else {get(k): get(v) for k, v in nodes[args[1]][1]}
                result = pa.schema(fields, metadata=metadata)
            elif tag == 'arrow_field':
                metadata = get(args[3])
                metadata = None if metadata is None else {get(k): get(v) for k, v in nodes[args[3]][1]}
                result = pa.field(args[0], get(args[1]), args[2], metadata)
            else:
                name, parameters = args[0], get(args[1])
                allowed = {'null', 'bool_', 'int8', 'int16', 'int32', 'int64', 'uint8', 'uint16', 'uint32', 'uint64',
                           'float16', 'float32', 'float64', 'string', 'large_string', 'binary', 'large_binary',
                           'date32', 'date64', 'timestamp', 'duration', 'time32', 'time64', 'decimal128', 'decimal256',
                           'list_', 'large_list', 'map_', 'dictionary', 'struct'}
                if name not in allowed:
                    _fail('Arrow constructor is outside its closed profile')
                if name == 'struct':
                    parameters = ([get(i) for i in nodes[args[1]][1]],)
                result = getattr(pa, name)(*parameters)
        elif tag == 'path':
            from pathlib import Path
            result = Path(args[0])
        elif tag == 'bytearray':
            if type(args[0]) is not bytes:
                _fail('Invalid bytearray instruction', 'CORRUPT_ARTIFACT')
            result = bytearray(args[0])
        elif tag == 'range':
            if any(type(a) is not int for a in args):
                _fail('Invalid range instruction', 'CORRUPT_ARTIFACT')
            result = range(*args)
        elif tag == 'request_client':
            from demiflow.execution.contracts.request_shares import request_policy_ref_set
            if type(args[0]) is not str:
                _fail('Invalid passive request policy', 'CORRUPT_ARTIFACT')
            request_policy_ref_set(args[0])
            result = object.__new__(_RequestClient)
            _RequestClient._policy_ref.__set__(result, args[0])
            _RequestClient._runtime.__set__(result, None)
        else:
            _fail('Unsupported program reconstruction instruction')
        values[index] = result
        active.remove(index)
        return result

    result = get(root)
    # Allocate referenced shells first; then fill storage. No __setstate__ or
    # overloaded __setattr__ dispatch occurs in this phase.
    for index in range(len(nodes)):
        get(index)
    # Containers must be populated before function globals/object state are
    # copied from them. References to other shells preserve original aliases.
    for index, tag, args in sorted(pending, key=lambda entry: entry[1] not in ('list', 'dict', 'set', 'cell')):
        value = values[index]
        if tag == 'list':
            value.extend(get(i) for i in args[0])
        elif tag == 'dict':
            value.update((_key(get(k)), get(v)) for k, v in args[0])
        elif tag == 'set':
            value.update(_key(get(i)) for i in args[0])
        elif tag == 'cell' and args[0] is not None:
            value.cell_contents = get(args[0])
        elif tag == 'module':
            value.__dict__.update(get(args[1]))
            if source_paths is not None and args[0] in source_paths:
                value.__dict__['__file__'] = str(source_paths[args[0]])
                if '__path__' in value.__dict__:
                    value.__dict__['__path__'] = [str(source_paths[args[0]].parent)]
        elif tag == 'function':
            value.__globals__.update(get(args[1]))
            if source_paths is not None and args[5] in source_paths:
                value.__globals__['__file__'] = str(source_paths[args[5]])
                if '__path__' in value.__globals__:
                    value.__globals__['__path__'] = [str(source_paths[args[5]].parent)]
            value.__kwdefaults__ = get(args[3])
            value.__module__, value.__qualname__ = args[5:7]
            value.__dict__.update(get(args[7]))
            value.__annotations__ = get(args[8])
        elif tag == 'typed_dict':
            annotations, required, optional = (get(i) for i in args[3:6])
            if (type(annotations) is not dict or any(type(k) is not str for k in annotations)
                    or type(required) is not frozenset or type(optional) is not frozenset
                    or any(type(k) is not str for k in required | optional)
                    or required & optional or required | optional != annotations.keys()):
                _fail('Invalid passive TypedDict members', 'CORRUPT_ARTIFACT')
            type.__setattr__(value, '__annotations__', annotations)
            type.__setattr__(value, '__required_keys__', required)
            type.__setattr__(value, '__optional_keys__', optional)
        elif tag == 'class':
            for key, item in get(args[4]).items():
                if key != '__slots__':
                    type.__setattr__(value, key, item)
        elif tag == 'object':
            state, slots = get(args[1]), get(args[2])
            if type(state) is not dict or type(slots) is not dict:
                _fail('Invalid program object state', 'CORRUPT_ARTIFACT')
            if state:
                object.__getattribute__(value, '__dict__').update(state)
            for name, item in slots.items():
                descriptor = next((vars(c).get(name) for c in type(value).__mro__
                    if type(vars(c).get(name)) is types.MemberDescriptorType), None)
                if descriptor is None:
                    _fail('Program slot is not passive storage')
                descriptor.__set__(value, item)
        elif tag == 'partial':
            value.__setstate__((get(args[0]), get(args[1]), get(args[2]), get(args[3])))
        check_window(loading_bytes, deadline)
    get = None  # Only the returned program keeps roots, not a helper GC cycle.
    return result


def stage_recipe(value, scratch, *, maximum, window, identities=None):
    """Stream the passive envelope with bounded preparation buffers.

    Decode residency is a future loading requirement, not an allocation in the
    preparation scratch window. Compute it from this original recipe and actual
    opcode count without reading or decoding large literal byte bodies.
    """
    document = (*recipe(value, maximum=maximum), _identity_bytes(identities))
    class Writer:
        def write(self, raw):
            view = memoryview(raw)
            for offset in range(0, len(view), window):
                scratch.append(bytes(view[offset:offset + window]))
    pickler = pickle._Pickler(Writer(), protocol=4)
    pickler.framer._FRAME_SIZE_TARGET = max(1, min(1024, window // 4))
    pickler.dump(document)
    del pickler
    # Scan only opcode headers. All data came from our closed primitive
    # producer; variable-length literal bodies are skipped, never allocated.
    infos = {ord(op.code): op for op in pickletools.opcodes if op.name in _OPS}
    position = count = 0
    while position < scratch.size:
        code = scratch.read_at(position, 1)[0]
        position += 1
        info = infos.get(code)
        if info is None:
            _fail('Passive encoder emitted an unsupported opcode', 'INVALID_CONTRACT')
        count += 1
        width = None if info.arg is None else info.arg.n
        if width is not None:
            if width >= 0:
                position += width
            else:
                prefix = {-2: 1, -3: 4, -4: 4, -5: 8}[width]
                length = int.from_bytes(scratch.read_at(position, prefix), 'little')
                position += prefix + length
        if position > scratch.size:
            _fail('Passive encoder emitted an invalid extent', 'INVALID_CONTRACT')
    metadata = 4096 + 512 * count + 16 * scratch.size
    return _analyse_document(document, metadata=metadata, maximum=2**63 - 1)
