"""Passive native reducer type facts for the existing CallableSpec validator.

Only the original public value type vocabulary is projected. No annotation is
executed, no business module is imported, and no graph or invocation is built.
"""
import ast
import inspect
import types
import typing

from demiflow.data.flow_contract import field, scalar, union_type


class _Unavailable(ValueError):
    pass


class _Types:
    def __init__(self):
        self.remaining = 1024

    def step(self, depth):
        self.remaining -= 1
        if depth > 16 or self.remaining < 0:
            raise _Unavailable('Reducer annotation exceeds the native type bound')

    def name(self, node, namespace):
        builtins = {'str': str, 'bytes': bytes, 'int': int, 'float': float,
                    'bool': bool, 'list': list, 'tuple': tuple, 'dict': dict}
        if isinstance(node, ast.Name):
            if node.id in namespace:
                return namespace[node.id]
            if node.id in builtins:
                return builtins[node.id]
            raise _Unavailable('Unknown reducer annotation name')
        if isinstance(node, ast.Attribute):
            owner = self.name(node.value, namespace)
            if type(owner) is types.ModuleType and node.attr in vars(owner):
                return vars(owner)[node.attr]
        raise _Unavailable('Annotation name is not a passive type')

    def generic(self, origin, args):
        if origin in (typing.Union, types.UnionType):
            return union_type(*args)
        if origin is typing.Optional and len(args) == 1:
            return {**args[0], 'nullable': True}
        if origin in (typing.Required, typing.NotRequired) and len(args) == 1:
            return args[0]
        if origin in (list, typing.List, tuple, typing.Tuple) and len(args) == 1:
            return {**scalar('list' if origin in (list, typing.List) else 'tuple'), 'item': args[0]}
        if origin in (dict, typing.Dict) and len(args) == 2:
            return {**scalar('dict'), 'key': args[0], 'value': args[1]}
        raise _Unavailable('Annotation has no original native value contract')

    def expression(self, node, namespace, depth):
        self.step(depth)
        if isinstance(node, ast.Constant) and node.value is None:
            return scalar('none')
        if isinstance(node, ast.Constant) and type(node.value) is str:
            return self.project(node.value, namespace, depth + 1)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            return union_type(self.expression(node.left, namespace, depth + 1),
                              self.expression(node.right, namespace, depth + 1))
        if isinstance(node, ast.Subscript):
            args = node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]
            if len(args) == 2 and isinstance(args[-1], ast.Constant) and args[-1].value is Ellipsis:
                args = args[:1]
            return self.generic(self.name(node.value, namespace),
                [self.expression(arg, namespace, depth + 1) for arg in args])
        return self.project(self.name(node, namespace), namespace, depth + 1)

    def project(self, annotation, namespace, depth=0):
        self.step(depth)
        if isinstance(annotation, typing.ForwardRef):
            annotation = annotation.__forward_arg__
        if type(annotation) is str:
            if len(annotation) > 4096:
                raise _Unavailable('Reducer annotation text exceeds the native type bound')
            return self.expression(ast.parse(annotation, mode='eval').body, namespace, depth + 1)
        if annotation is None or annotation is type(None):
            return scalar('none')
        for native, kind in ((str, 'str'), (bytes, 'bytes'), (int, 'int'), (float, 'float'), (bool, 'bool')):
            if annotation is native:
                return scalar(kind)
        origin = typing.get_origin(annotation)
        if origin is not None:
            args = typing.get_args(annotation)
            if len(args) == 2 and args[-1] is Ellipsis:
                args = args[:1]
            return self.generic(origin, [self.project(arg, namespace, depth + 1) for arg in args])
        if typing.is_typeddict(annotation):
            import sys
            owner = sys.modules.get(vars(annotation).get('__module__'))
            namespace = vars(owner) if type(owner) is types.ModuleType else namespace
            annotations = vars(annotation).get('__annotations__', {})
            if len(annotations) > 128:
                raise _Unavailable('Reducer record field count exceeds the native type bound')
            required = vars(annotation).get('__required_keys__', frozenset(annotations))
            fields = {}
            for name, item in annotations.items():
                if type(name) is not str or not name or len(name) > 1024:
                    raise _Unavailable('Invalid reducer record field')
                needed = name in required
                origin = typing.get_origin(item)
                if origin in (typing.Required, typing.NotRequired):
                    needed = origin is typing.Required
                elif isinstance(item, (str, typing.ForwardRef)):
                    raw = item if type(item) is str else item.__forward_arg__
                    if len(raw) > 4096:
                        raise _Unavailable('Reducer field annotation exceeds the native type bound')
                    expr = ast.parse(raw, mode='eval').body
                    if isinstance(expr, ast.Subscript):
                        wrapper = self.name(expr.value, namespace)
                        if wrapper in (typing.Required, typing.NotRequired):
                            needed = wrapper is typing.Required
                fields[name] = field(self.project(item, namespace, depth + 1), required=needed)
            return {**scalar('record'), 'fields': fields}
        raise _Unavailable('Annotation has no original native value contract')


def declared_reducer_contract(reducer, *, max_row_bytes):
    """Describe supported declared ports without changing the user's reducer."""
    target = reducer.__func__ if inspect.ismethod(reducer) else reducer
    if not inspect.isfunction(target):
        return None
    annotations = inspect.get_annotations(target, eval_str=False)
    if 'return' not in annotations:
        return None  # Ordinary untyped native callables retain their semantics.
    projection = _Types()
    try:
        parameters = [{'name': name, 'type': projection.project(annotations[name], target.__globals__)}
                      for name in inspect.signature(target, follow_wrapped=False, eval_str=False).parameters
                      if name in annotations]
        returns = projection.project(annotations['return'], target.__globals__)
    except (_Unavailable, SyntaxError, ValueError, TypeError):
        return None  # Unsupported hints are not evaluated or guessed.
    return dict(label=target.__qualname__, parameters=parameters, returns=returns,
                max_row_bytes=max_row_bytes)
