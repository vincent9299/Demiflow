"""C04 unified operator state policy: classification and bounded auto_json.

One policy function shared by caller precheck, runtime registration, semantic
identity, OperatorSpec compilation and trait derivation, so no consumer guesses
state ownership independently. ``auto_json`` is the platform's adaptation for
plain ``__dict__`` data instances, not a second journal: the data still flows
through OperatorStates -> StateArtifacts -> the same commit. A hookless instance
is never treated as stateless; a class is a factory blueprint and is never
constructed here.
"""
from __future__ import annotations

import dis
from pathlib import PurePath, PurePosixPath, PureWindowsPath, PosixPath, WindowsPath
from types import FunctionType, ModuleType

import inspect

import math
import types
from dataclasses import dataclass
from typing import Literal

from demiflow.execution.contracts.recovery_contract import RecoveryContractError, MAX_DOCUMENT_BYTES


import re
from demiflow.execution.contracts import operator as operator_contract
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.contracts.recovery_contract import document, identifier, identity

_MODULE_KEY = re.compile(r"p_[0-9a-f]{24}\Z")

AUTO_STATE_SCHEMA = "demiflow.auto_state.v1"
_OWNERSHIP = ("none", "partitionable", "shared_colocated")
_PHASES = ("declaration", "instance")
# Built-in object-protocol descriptors are not user state; only genuine custom
# data descriptors, properties and slots force a native adapter.
_PROTOCOL_DESCRIPTORS = (
    types.WrapperDescriptorType, types.MethodWrapperType, types.MethodDescriptorType,
    types.BuiltinFunctionType, types.BuiltinMethodType, types.GetSetDescriptorType,
)
_ABSENT_ATTRIBUTE = object()


def _has_type(value, kinds):
    return any(type(value) is kind for kind in kinds)


def _class_fields(cls):
    # Calling the builtin descriptor also bypasses custom metaclass access.
    return type.__dict__['__dict__'].__get__(cls)


def _class_mro(cls):
    return type.__dict__['__mro__'].__get__(cls)


def _class_attribute(cls, name, default=None):
    for base in _class_mro(cls):
        fields = _class_fields(base)
        if name in fields:
            return fields[name]
    return default


def _passive_attribute(owner, name):
    """Inspect actual class/instance storage without binding any descriptor."""
    if issubclass(type(owner), type):
        return _class_attribute(owner, name)
    cls = type(owner)
    declared = _class_attribute(cls, name, _ABSENT_ATTRIBUTE)
    if declared is not _ABSENT_ATTRIBUTE and any(
            _class_attribute(type(declared), hook, _ABSENT_ATTRIBUTE) is not _ABSENT_ATTRIBUTE
            for hook in ('__set__', '__delete__')):
        return declared
    dictionary = _class_attribute(cls, '__dict__')
    if (type(dictionary) is types.GetSetDescriptorType and dictionary.__name__ == '__dict__'
            and any(dictionary.__objclass__ is base for base in _class_mro(cls))):
        fields = dictionary.__get__(owner, cls)
        if name in fields:
            return fields[name]
    return None if declared is _ABSENT_ATTRIBUTE else declared


@dataclass(frozen=True)
class StatePolicy:
    mode: Literal["function", "factory", "hooks", "auto_json", "unsupported"]
    ownership: Literal["none", "partitionable", "shared_colocated"]
    adapter_present: bool
    reason: str | None


def _resolved_ownership(mode, ownership):
    # A function carries no cross-row business state. Anything else whose caller
    # has not declared ownership defaults to shared_colocated: unknown is never
    # silently downgraded to stateless.
    if mode == "function":
        return "none"
    return "shared_colocated" if ownership == "none" else ownership


def _json_fields(value, maximum):
    """Bounded, type-only strict-JSON admission. Executes no user code.

    Tuples/sets/bytes/custom objects are rejected: auto_json must round-trip
    losslessly through JSON, which cannot preserve those types.
    """
    pending = [(value, 0)]
    nodes = 0
    size = 0
    while pending:
        item, depth = pending.pop()
        nodes += 1
        if nodes > 65536 or depth > 32:
            return False, "auto_json state exceeds structural budget"
        kind = type(item)
        if kind is dict:
            if len(item) > 16384 or any(type(k) is not str for k in item):
                return False, "auto_json state keys must be bounded strings"
            size += sum(len(key) for key in item)
            if size > maximum:
                return False, "auto_json state exceeds byte budget"
            if nodes + len(pending) + len(item) > 65536:
                return False, "auto_json state exceeds structural budget"
            pending.extend((v, depth + 1) for v in item.values())
        elif kind is list:
            if len(item) > 16384:
                return False, "auto_json state collection exceeds budget"
            if nodes + len(pending) + len(item) > 65536:
                return False, "auto_json state exceeds structural budget"
            pending.extend((v, depth + 1) for v in item)
        elif kind is float:
            if not math.isfinite(item):
                return False, "auto_json state must be finite"
        elif kind is str:
            size += len(item)
            if size > maximum:
                return False, "auto_json state exceeds byte budget"
        elif not _has_type(item, (int, bool, type(None))):
            return False, "auto_json state must be strict JSON, not " + type.__dict__['__name__'].__get__(kind)
    return True, None


def _auto_json_eligible(owner):
    """Decide plain-data adaptability from type structure, without probing code."""
    cls = type(owner)
    if _class_attribute(cls, '__getattribute__') is not object.__getattribute__:
        return False, "custom __getattribute__ requires a native state adapter"
    classes = _class_mro(cls)
    dictionary = _class_attribute(cls, '__dict__')
    # The first MRO entry is the descriptor vars(owner) will actually use.
    # A subclass property can hide a perfectly ordinary base-instance dict.
    if (type(dictionary) is not types.GetSetDescriptorType or dictionary.__name__ != '__dict__'
            or not any(dictionary.__objclass__ is base for base in classes)):
        return False, "auto_json requires a plain __dict__ instance; slots are unsupported"
    for klass in classes:
        for name, attr in _class_fields(klass).items():
            if name in ("__dict__", "__weakref__"):
                continue
            if issubclass(type(attr), property):
                return False, "property descriptors require a native state adapter"
            if type(attr) is types.MemberDescriptorType:
                return False, "slots require a native state adapter"
            if _has_type(attr, (*_PROTOCOL_DESCRIPTORS, types.FunctionType, classmethod, staticmethod)):
                continue
            attr_type = type(attr)
            if any(_class_attribute(attr_type, name) is not None for name in ("__set__", "__delete__")):
                return False, "custom data descriptors require a native state adapter"
    return _json_fields(vars(owner), MAX_DOCUMENT_BYTES)


def _declared_state_method(owner, name):
    method = _passive_attribute(owner, name)
    if _has_type(method, (classmethod, staticmethod)):
        method = method.__func__
    return callable(method)


def classify_operator_state(target, *, phase, ownership="none"):
    """Return the single C04 StatePolicy for a function, factory or instance."""
    if phase not in _PHASES:
        raise RecoveryContractError("unknown state classification phase: " + str(phase))
    if ownership not in _OWNERSHIP:
        raise RecoveryContractError("unknown state ownership: " + str(ownership))
    if _has_type(target, (types.FunctionType, types.BuiltinFunctionType)):
        return StatePolicy("function", "none", False, None)
    if issubclass(type(target), type):
        # Factory blueprint: the platform's deferred adaptation is available, but
        # the real instance is still verified after construction. Never built here.
        return StatePolicy("factory", _resolved_ownership("factory", ownership), True, None)
    owner = target.__self__ if type(target) is types.MethodType else target
    # Instance revalidation is still a capability query. Actual hook access
    # belongs to the later snapshot/restore invocation on the owner's loop.
    snapshot = _declared_state_method(owner, 'snapshot_state')
    restore = _declared_state_method(owner, 'restore_state')
    if snapshot and restore:
        return StatePolicy("hooks", _resolved_ownership("hooks", ownership), True, None)
    if snapshot != restore:
        return StatePolicy("unsupported", ownership, False,
                           "half-declared state adapter: exactly one of snapshot_state/restore_state")
    eligible, reason = _auto_json_eligible(owner)
    if not eligible:
        return StatePolicy("unsupported", ownership, False, reason)
    if ownership == "partitionable":
        return StatePolicy("unsupported", ownership, False,
                           "auto_json state is shared_colocated; partitionable needs a native adapter")
    return StatePolicy("auto_json", _resolved_ownership("auto_json", ownership), True, None)


def function_fields(function):
    """Describe only direct function-owned data, without invoking user code.

    Mutable module globals and nested callable state do not belong to this task.
    They require an explicit state owner; claiming they restore would be false.
    """
    if type(function) is not types.FunctionType:
        return {}, None
    result = {}
    for name, cell in zip(function.__code__.co_freevars, function.__closure__ or ()):
        try:
            value = cell.cell_contents
        except ValueError:
            continue
        result['cell:' + name] = value
    result['defaults'] = function.__defaults__
    result['kwdefaults'] = function.__kwdefaults__
    result['attributes'] = function.__dict__
    # A default tuple is a declaration wrapper, not a JSON business value.
    result['defaults'] = list(result['defaults']) if result['defaults'] is not None else None
    immutable = (str, bytes, int, float, bool, type(None), PurePath, PurePosixPath, PureWindowsPath, PosixPath, WindowsPath)
    instructions = tuple(dis.get_instructions(function))
    written_cells = {'cell:' + item.argval for item in instructions
                     if item.opname in {'STORE_DEREF', 'DELETE_DEREF'}}
    fields = {}
    for name, value in result.items():
        valid, _ = _json_fields(value, 1 << 30)
        if valid:
            fields[name] = value
        elif name in written_cells:
            return {}, 'task function rebinds a non-JSON closure cell: ' + name
        elif _has_type(value, immutable) or issubclass(type(value), type) or type(value) is ModuleType:
            continue  # Sealed immutable dependency, never overwritten by restore.
        elif type(value) is types.FunctionType and not value.__closure__ and not value.__defaults__ and not value.__dict__:
            continue
        else:
            return {}, 'task function captures state without a data-only adapter: ' + name
    names = {instruction.argval for instruction in instructions
             if instruction.opname in {'LOAD_GLOBAL', 'STORE_GLOBAL', 'DELETE_GLOBAL'}}
    for name in names:
        value = function.__globals__.get(name)
        if _has_type(value, (dict, list, set)) or any(instruction.opname in {'STORE_GLOBAL', 'DELETE_GLOBAL'}
                and instruction.argval == name for instruction in instructions):
            return {}, 'task function uses mutable module-global state: ' + name
    return fields, None

def function_has_state(function):
    if type(function) is not types.FunctionType:
        return False
    fields, reason = function_fields(function)
    return bool(reason or function.__closure__ or function.__defaults__ or function.__kwdefaults__ or function.__dict__)

def _resident_slots(target, *, call_args=(), call_kwargs=None, task_private=False):
    """Owned function data, with declaration dependencies left in their slots.

    This is deliberately narrower than serializing a callable: no module state,
    arbitrary object, shared mutable alias, or user hook enters a checkpoint.
    """
    import functools
    import types
    slots, bindings, seen = {}, {}, set()
    call_kwargs = {} if call_kwargs is None else call_kwargs
    partials = []
    function = target
    if (type(function) is types.MethodWrapperType and function.__name__ == '__call__'
            and type(function.__self__) is functools.partial):
        function = function.__self__
    while type(function) is functools.partial:
        partials.append(function)
        function = function.func
        if len(partials) > 32:
            return {}, {}, 'function partial nesting exceeds structural budget'
    if type(function) is types.BuiltinFunctionType and not partials and not call_args and not call_kwargs:
        owner = function.__self__
        return ({}, {}, None) if owner is None or type(owner) is types.ModuleType else (
            {}, {}, 'bound builtin owns unadapted external state')
    if type(function) is not types.FunctionType:
        return {}, {}, 'function state requires a plain function declaration'
    if (function.__defaults__ is not None and type(function.__defaults__) is not tuple
            or function.__kwdefaults__ is not None and type(function.__kwdefaults__) is not dict
            or type(call_args) is not tuple or type(call_kwargs) is not dict):
        return {}, {}, 'function binding containers must be plain tuple/dict'

    def dependency(value, depth=0):
        if depth > 16:
            return False
        if _has_type(value, (str, bytes, int, float, bool, type(None), PurePath,
                           PurePosixPath, PureWindowsPath, PosixPath, WindowsPath)):
            return True
        if type(value) is types.ModuleType or issubclass(type(value), type):
            return not task_private
        if type(value) is types.BuiltinFunctionType:
            return value.__self__ is None or type(value.__self__) is types.ModuleType
        if type(value) is types.FunctionType:
            # Immutable default values are part of a sealed declaration, e.g.
            # task_message(..., pool='default'). They do not make its caller
            # own mutable helper state. Mutable defaults/closures/attributes
            # still need an explicit owner and cannot silently be restored.
            # A helper can own further globals. Rehydrate its sealed graph for
            # a private task, including any aliases inside those dependencies.
            return (not task_private and not value.__closure__ and not value.__dict__
                    and all(dependency(item, depth + 1) for item in value.__defaults__ or ())
                    and all(dependency(item, depth + 1) for item in (value.__kwdefaults__ or {}).values()))
        if type(value) is tuple:
            return all(dependency(item, depth + 1) for item in value)
        return False

    def add(name, value, binding, *, written=False, attribute=False):
        if len(slots) >= 65536:
            return 'function state slots exceed structural budget'
        if value is function:
            return None  # The cloned function self-reference is rebound, not serialized.
        if name.startswith(('call:arg:', 'call:keyword:')):
            from demiflow.operators.request_client import RequestClient
            if type(value) is RequestClient:
                return None  # Explicit resource, rebound before use; never checkpoint live HTTP state.
        mutable = _has_type(value, (list, dict))
        if not (mutable or written or attribute):
            if dependency(value):
                return None
        valid, reason = _json_fields(value, 1 << 30)
        if not valid:
            if not written and dependency(value):
                return None
            return 'function slot has no data-only adapter: ' + name + ': ' + str(reason)
        if not (mutable or written or attribute):
            return None
        pending = [value]
        while pending:
            item = pending.pop()
            if _has_type(item, (list, dict)):
                if id(item) in seen:
                    return 'function state has aliased mutable data; declare a state adapter'
                seen.add(id(item))
                pending.extend(item.values() if type(item) is dict else item)
        slots[name], bindings[name] = value, binding
        return None

    codes, instructions, seen_codes = [function.__code__], [], set()
    while codes:
        code = codes.pop()
        if id(code) in seen_codes:
            continue
        seen_codes.add(id(code))
        if len(seen_codes) > 1024:
            return {}, {}, 'function code exceeds structural budget'
        instructions.extend(dis.get_instructions(code))
        if len(instructions) > 65536:
            return {}, {}, 'function code exceeds structural budget'
        codes.extend(value for value in code.co_consts if type(value) is types.CodeType)
    written = {i.argval for i in instructions if i.opname in {'STORE_DEREF', 'DELETE_DEREF'}}
    for name, cell in zip(function.__code__.co_freevars, function.__closure__ or ()):
        try:
            value = cell.cell_contents
        except ValueError:
            if name in written:
                return {}, {}, 'function initializes an unbound state cell; declare a state adapter'
            continue
        reason = add('cell:' + name, value, ('cell', cell, None), written=name in written)
        if reason:
            return {}, {}, reason
    for index, value in enumerate(function.__defaults__ or ()):
        reason = add('default:' + str(index), value, ('default', function, index))
        if reason:
            return {}, {}, reason
    for name, value in (function.__kwdefaults__ or {}).items():
        reason = add('kwdefault:' + name, value, ('kwdefault', function, name))
        if reason:
            return {}, {}, reason
    for name, value in function.__dict__.items():
        reason = add('attribute:' + name, value, ('attribute', function, name), attribute=True)
        if reason:
            return {}, {}, reason
    for index, partial in enumerate(partials):
        for number, value in enumerate(partial.args):
            reason = add(f'partial:{index}:arg:{number}', value, ('partial_arg', partial, number))
            if reason:
                return {}, {}, reason
        for name, value in (partial.keywords or {}).items():
            reason = add(f'partial:{index}:keyword:{name}', value, ('partial_keyword', partial, name))
            if reason:
                return {}, {}, reason
        for name, value in partial.__dict__.items():
            reason = add(f'partial:{index}:attribute:{name}', value, ('attribute', partial, name), attribute=True)
            if reason:
                return {}, {}, reason
    for index, value in enumerate(call_args):
        reason = add('call:arg:'+str(index), value, ('call_arg', call_args, index))
        if reason:
            return {}, {}, reason
    for name, value in call_kwargs.items():
        reason = add('call:keyword:'+name, value, ('call_keyword', call_kwargs, name))
        if reason:
            return {}, {}, reason
    self_reference = any(function.__globals__.get(i.argval) is function
                         for i in instructions if i.opname == 'LOAD_GLOBAL')
    for cell in function.__closure__ or ():
        try:
            self_reference |= cell.cell_contents is function
        except ValueError:
            pass
    if self_reference and (any(i.opname in {'STORE_ATTR', 'DELETE_ATTR'} and i.argval not in function.__dict__
                               for i in instructions)
            or any(i.opname == 'LOAD_GLOBAL' and i.argval in {'setattr','delattr','vars'} for i in instructions)
            or any(i.opname == 'LOAD_ATTR' and i.argval in {'__globals__','__dict__','__defaults__','__kwdefaults__','__closure__'}
                   for i in instructions)):
        return {}, {}, 'function dynamically changes undeclared attribute slots; declare a state adapter'
    for instruction in instructions:
        if instruction.opname not in {'LOAD_GLOBAL', 'STORE_GLOBAL', 'DELETE_GLOBAL'}:
            continue
        value = function.__globals__.get(instruction.argval)
        if instruction.argval in {'globals', 'eval', 'exec'}:
            return {}, {}, 'dynamic global state needs an explicit adapter'
        if instruction.opname != 'LOAD_GLOBAL' or (value is not function and not dependency(value)):
            return {}, {}, 'function uses external mutable or unadapted global: ' + instruction.argval
    return slots, bindings, None

def function_residency_kind(function, *, call_args=(), call_kwargs=None):
    fields, _, reason = _resident_slots(function, call_args=call_args, call_kwargs=call_kwargs)
    return 'nonrecoverable' if reason else 'adapter' if fields else 'none'


def callback_state_owner(value):
    """Return the semantic callback owner without constructing or invoking it."""
    import functools
    while type(value) is functools.partial:
        if vars(value):
            raise TypeError('Callback partial with mutable wrapper attributes needs an explicit adapter')
        value = value.func
    return value.__self__ if type(value) is types.MethodType else value


def callback_state_policy(value, *, call_args=(), call_kwargs=None):
    """Classify the original callback, bound arguments and semantic owner.

    Returns (owner, mode, reason); partial function slots remain owned by their
    original callback while actor hooks cannot silently own outside arguments.
    """
    import functools
    owner = callback_state_owner(value)
    if owner is None:
        return owner, 'none', None
    policy = classify_operator_state(owner, phase='declaration')
    if policy.mode == 'unsupported':
        return owner, policy.mode, policy.reason
    if policy.mode == 'function':
        kind = function_residency_kind(value, call_args=call_args, call_kwargs=call_kwargs)
        if kind == 'nonrecoverable':
            _, _, reason = _resident_slots(value, call_args=call_args, call_kwargs=call_kwargs)
            return owner, kind, reason
        return owner, 'function_slots_v1' if kind == 'adapter' else 'none', None
    # Actor hooks own the actor, not mutable values bound outside that actor.
    # Reuse the existing function call-binding admission without serializing an
    # actor into a new state format. Immutable partial bindings remain usable.
    partial = value
    while type(partial) is functools.partial:
        if function_residency_kind(lambda: None, call_args=partial.args,
                                   call_kwargs=partial.keywords) != 'none':
            return owner, 'nonrecoverable', 'Callback partial actor has unadapted bound argument state'
        partial = partial.func
    if function_residency_kind(lambda: None, call_args=call_args, call_kwargs=call_kwargs) != 'none':
        return owner, 'nonrecoverable', 'Callback actor hooks do not own mutable call arguments'
    return owner, policy.mode, policy.reason


def task_uses_function_slots(declaration):
    """Can this task share its program and isolate state through declared slots?

    A helper or class can itself own mutable globals or defaults. Reconstruct
    opaque dependency graphs from the sealed payload to preserve their aliases.
    """
    from demiflow.data.plan import CallableSpec
    import functools
    if type(declaration) is not CallableSpec:
        return False
    target = declaration.target
    while type(target) is functools.partial:
        target = target.func
    if type(target) is not FunctionType:
        return False
    _, _, reason = _resident_slots(declaration.target, call_args=declaration.call_args,
                                  call_kwargs=declaration.call_kwargs, task_private=True)
    return reason is None

def owned_factory_declaration(spec):
    """A class blueprint is durable only when it borrows no mutable state.

    Reuse the existing passive function-state policy for methods and constructor
    arguments. A serializable external list is still shared caller state; pickle
    success alone cannot justify replacing it with a disconnected copy.
    """
    import types
    if spec is None or not spec.is_class:
        return False
    immutable = (str, bytes, int, float, bool, type(None))
    classes = _class_mro(spec.target)
    if len(classes) > 32:
        return False
    visited = 0
    for cls in classes:
        if cls is object:
            continue
        fields = _class_fields(cls)
        visited += len(fields)
        if visited > 1024:
            return False
        for name, value in fields.items():
            if name in {'__dict__', '__weakref__', '__module__', '__doc__', '__qualname__'}:
                continue
            if _has_type(value, (classmethod, staticmethod)):
                value = value.__func__
            if type(value) is types.FunctionType:
                args, kwargs = (spec.constructor_args, spec.constructor_kwargs) if name in {'__new__', '__init__'} else (
                    (spec.call_args, spec.call_kwargs) if name == '__call__' else ((), {}))
                if function_residency_kind(value, call_args=args, call_kwargs=kwargs) != 'none':
                    return False
            elif not _has_type(value, immutable):
                return False
    return True

def task_has_measurable_state(declaration):
    """Whether a private task can account its own plain data without callbacks."""
    from demiflow.data.plan import CallableSpec
    if type(declaration) is not CallableSpec:
        return False
    target = declaration.target
    if type(target) is FunctionType:
        return task_uses_function_slots(declaration)
    if (type(target) is not type
            or _class_attribute(target, '__getattribute__') is not object.__getattribute__
            or _class_attribute(target, '__new__') is not object.__new__
            or any(_class_attribute(target, name) is not None for name in
                   ('snapshot_state', 'restore_state', '__demiflow_snapshot__', '__demiflow_restore__',
                    '__slots__', '__getattr__'))):
        return False
    return owned_factory_declaration(declaration)



def _json_digest(value, label):
    try:
        document(value)
    except RecoveryContractError as error:
        raise ProtocolError("INVALID_SPEC", label + " must be strict JSON for the durable protocol") from error
    return identity(value)

def _callable_path(target):
    """Importable artifact entry path; lambdas/local scopes/__main__ reject."""
    if inspect.isclass(target):
        module, qualname = target.__module__, target.__qualname__
    elif inspect.ismethod(target):
        owner = target.__self__
        cls = owner if inspect.isclass(owner) else type(owner)
        module, qualname = cls.__module__, cls.__qualname__ + "." + target.__name__
    elif inspect.isfunction(target):
        module, qualname = target.__module__, target.__qualname__
    else:
        module, qualname = type(target).__module__, type(target).__qualname__
    if module == "__main__" or "<lambda>" in qualname or "<locals>" in qualname:
        raise ProtocolError("INVALID_SPEC",
                            "callable has no durable artifact entry: " + module + "." + qualname)
    return module + "." + qualname

def _lifecycle_facts(target):
    kind = "fn" if type(target) is types.FunctionType else "actor"
    owner = target.__self__ if type(target) is types.MethodType else (
        target if kind == "actor" else None)
    hooks = {}
    for name in ("astart", "astop", "aclose"):
        hooks[name] = owner is not None and _declared_state_method(owner, name)
    return {"kind": kind, **hooks}

def _adapter_present(target):
    owner = target
    if type(owner) is types.FunctionType:
        return False
    # A class is a factory blueprint: adapter_present means the platform's
    # deferred adaptation is available, not that an instance was verified. The
    # real instance is the mandatory check after construction (never built here).
    if issubclass(type(owner), type):
        return True
    if type(owner) is types.MethodType:
        owner = owner.__self__
    return _declared_state_method(owner, "snapshot_state") and _declared_state_method(owner, "restore_state")

def compile_operator_spec(callable_spec, *, logical_node_id, occurrence_id,
                          artifact_manifest_ref, module_key, traits=None,
                          bound_inputs=None, bound_outputs=None,
                          profile_ref=None, native_options_digest=None,
                          batching=None):
    """Compile existing fn/actor declarations without changing their semantics."""
    identifier(logical_node_id)
    identifier(occurrence_id)
    if type(artifact_manifest_ref) is not dict or set(artifact_manifest_ref) != {"manifest_id", "sha256"}:
        raise ProtocolError("INVALID_SPEC", "artifact_manifest_ref needs manifest_id/sha256")
    identifier(artifact_manifest_ref["manifest_id"])
    if operator_contract.SHA256.fullmatch(artifact_manifest_ref["sha256"]) is None:
        raise ProtocolError("INVALID_SPEC", "artifact_manifest_ref.sha256 must be a digest")
    if type(module_key) is not str or _MODULE_KEY.fullmatch(module_key) is None:
        raise ProtocolError("INVALID_SPEC", "module_key must be a bundle-bound p_<24 hex> key")
    target = callable_spec.target
    entry_path = _callable_path(target)
    constructor = {"args": list(callable_spec.constructor_args),
                   "kwargs": dict(callable_spec.constructor_kwargs)}
    call = {"args": list(callable_spec.call_args), "kwargs": dict(callable_spec.call_kwargs)}
    entry = {
        "artifact_manifest_ref": dict(artifact_manifest_ref), "module_key": module_key,
        "callable_path": entry_path,
        "constructor_args_digest": _json_digest(constructor, "constructor arguments"),
        "call_args_digest": _json_digest(call, "call arguments"),
    }
    traits = traits or {}
    cardinality = traits.get("cardinality", "one")
    ordering = traits.get("ordering", "unordered")
    ownership = traits.get("state_ownership", "none")
    effect_kind = traits.get("effect_kind", "pure")
    if cardinality not in operator_contract.CARDINALITY or ordering not in operator_contract.ORDERING \
            or ownership not in operator_contract.OWNERSHIP or effect_kind not in operator_contract.EFFECTS:
        raise ProtocolError("INVALID_SPEC", "unsupported trait value")
    adapter = _adapter_present(target)
    if not adapter and not inspect.isfunction(target) and not inspect.isclass(target):
        # A hookless plain-data instance is platform-adaptable (auto_json) only
        # under shared_colocated; the same C04 policy gates precheck and compile.
        policy = classify_operator_state(target, phase="instance", ownership=ownership)
        if policy.mode == "auto_json" and ownership == "shared_colocated":
            adapter = True
    if ownership != "none" and not adapter:
        raise ProtocolError("STATE_ADAPTER_MISSING",
                            "stateful operator lacks snapshot_state/restore_state")
    if ownership == "none" and not inspect.isfunction(target) and not inspect.isclass(target):
        instance_state = getattr(target, "__dict__", {})
        if instance_state and not adapter:
            raise ProtocolError("STATE_ADAPTER_MISSING",
                                "callable instance carries state without a state adapter")
    state = {"ownership": ownership, "adapter_present": adapter}
    contract = callable_spec.runtime_contract or {}
    derivation = "declared" if contract.get("request_key_derivation") == "declared" else "occurrence_lineage"
    if batching is None:
        batching = {"unit": traits.get("batching", "record")}
    if type(batching) is not dict or batching.get("unit") not in ("record", "batch") \
            or set(batching) - {"unit", "max_batch", "flush_interval_ms"}:
        raise ProtocolError("INVALID_SPEC", "unsupported batching declaration")
    if native_options_digest is not None and operator_contract.SHA256.fullmatch(native_options_digest) is None:
        raise ProtocolError("INVALID_SPEC", "native_options_digest must be a digest")
    resources = {"profile_ref": profile_ref}
    if native_options_digest is not None:
        resources["native_options_digest"] = native_options_digest
    value = {
        "schema_version": operator_contract.SPEC_SCHEMA,
        "logical_node_id": logical_node_id, "occurrence_id": occurrence_id,
        "entry": entry, "lifecycle": _lifecycle_facts(target),
        "io": {"input_schema_ref": None, "output_schema_ref": None,
               "bound_inputs": dict(bound_inputs) if bound_inputs is not None else None,
               "bound_outputs": dict(bound_outputs) if bound_outputs is not None else None},
        "cardinality": cardinality, "ordering": ordering, "state": state,
        "effect": {"kind": effect_kind, "request_key_derivation": derivation},
        "batching": batching, "resources": resources,
        "closure_check": {"packable": True, "method": "artifact_entry"},
    }
    value["spec_id"] = operator_contract.spec_id(value)
    return operator_contract.validate_operator_spec(value)


def operator_lifecycle_facts(target, *, after_construct=False):
    """Inspect the actual semantic owner without binding a descriptor or hook.

    A factory/managed adapter whose resulting type is not yet known has an
    explicit deferred fact. The worker rechecks it after its one construction.
    Function attributes never become actor lifecycle hooks.
    """
    names = ('start', 'astart', 'astop', 'close', 'aclose')
    owner = target.__self__ if type(target) is types.MethodType else target
    if (issubclass(type(owner), type)
            and (type(owner) is not type or _class_attribute(owner, '__new__') is not object.__new__)):
        after_construct = True
    if after_construct:
        hooks = dict.fromkeys(names)
    elif owner is None or type(owner) in (types.FunctionType, types.BuiltinFunctionType):
        hooks = dict.fromkeys(names, False)
    else:
        hooks = {name: _declared_state_method(owner, name) for name in names}
    return {'schema': 'demiflow.operator_lifecycle.v1',
            'resolution': 'after_construct' if after_construct else 'static', 'hooks': hooks}
