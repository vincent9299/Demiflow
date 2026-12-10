"""Closed native instance state inside the original publication reservation.

This measures retained target data; it does not promise to contain arbitrary
business callback RSS. Unknown native handles require an explicit adapter.
No user attribute, size, state or serialization hook supplies a memory proof.
"""
import sys
import types
from pathlib import PurePath, PurePosixPath, PureWindowsPath, PosixPath, WindowsPath

from demiflow.data.datasink import Datasink, WriteResult
from demiflow.execution.contracts.control_memory import owned_control_memory
from demiflow.execution.contracts.dataflow_errors import DataflowError


def retained_targets(targets, lifecycle, *, maximum):
    """Measure all simultaneously live targets and their original metadata."""
    budget = 0
    nodes = 0
    active = set()
    paths = (PurePath, PurePosixPath, PureWindowsPath, PosixPath, WindowsPath)

    def reserve(size):
        nonlocal budget
        budget += size
        if budget > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Custom targets exceed publication resident memory')

    def project(value, depth=0):
        nonlocal nodes
        nodes += 1
        if nodes > 65536 or depth > 32:
            raise DataflowError('BUDGET_EXCEEDED', 'Custom target retained shape exceeds its finite bound')
        kind = type(value)
        if kind in (str, bytes, bool, int, float, type(None)):
            return value
        if kind in paths:
            # Exact stdlib Path types have native slots; their original parts
            # and cached strings are counted without invoking __str__.
            reserve(object.__sizeof__(value) + 256)
            fields = []
            for cls in type.__getattribute__(kind, '__mro__'):
                for descriptor in type.__getattribute__(cls, '__dict__').values():
                    if type(descriptor) is types.MemberDescriptorType:
                        try:
                            item = descriptor.__get__(value, kind)
                        except AttributeError:
                            continue
                        if descriptor.__name__ == '_flavour':
                            continue  # Shared immutable stdlib implementation.
                        fields.append(project(item, depth + 1))
            return fields
        if kind is WriteResult:
            reserve(object.__sizeof__(value) + 256)
            return project(instance_fields(value), depth + 1)
        if kind not in (dict, list, tuple, set, frozenset):
            raise DataflowError('UNSUPPORTED_CAPABILITY',
                'Custom target retained field has no closed memory shape: ' + kind.__name__)
        if id(value) in active:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Custom target retained fields contain a cycle')
        # Count original container and the bounded projection before making it.
        reserve(sys.getsizeof(value) + 256 + 128 * len(value))
        active.add(id(value))
        try:
            if kind is dict:
                return [(project(key, depth + 1), project(item, depth + 1))
                        for key, item in value.items()]
            return [project(item, depth + 1) for item in value]
        finally:
            active.remove(id(value))

    def instance_fields(target):
        kind = type(target)
        fields = []
        seen_names = set()
        for cls in type.__getattribute__(kind, '__mro__'):
            for name, descriptor in type.__getattribute__(cls, '__dict__').items():
                if name == '__dict__' and name not in seen_names:
                    seen_names.add(name)
                    if type(descriptor) is not types.GetSetDescriptorType:
                        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Custom target overrides native field storage')
                    attributes = descriptor.__get__(target, kind)
                    if type(attributes) is not dict:
                        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Custom target has unknown field storage')
                    fields.append(attributes)
                elif type(descriptor) is types.MemberDescriptorType and name != '__weakref__':
                    try:
                        fields.append(descriptor.__get__(target, kind))
                    except AttributeError:
                        pass
        return fields

    images = []
    reserve(256 + 128 * len(targets))
    for occurrence, (target, sink_id, options, bounds, disk_bytes) in targets.items():
        reserve(object.__sizeof__(target) + 512)
        images.append((occurrence, project(instance_fields(target)), sink_id,
                       options, bounds, disk_bytes))
    images.append(lifecycle)
    remaining = maximum - budget
    if remaining <= 0:
        raise DataflowError('BUDGET_EXCEEDED', 'Custom targets exhaust publication resident memory')
    return budget + owned_control_memory(images, maximum=remaining, unique=True)


class OwnedTarget(Datasink):
    """One existing adapter with a retained-state check at each SPI boundary."""
    def __init__(self, native, check, run, *, start):
        self.native, self.check, self.run = native, check, run
        self.start = start

    def _call(self, name, *args):
        try:
            from demiflow.execution.pipeline.run_context import payload_scope
            available = self.check()
            with payload_scope(self.run, None, owner_limits={'memory_bytes': available}):
                result = getattr(self.native, name)(*args)
        except BaseException as original:
            try:
                self.check()
            except BaseException as error:
                original.add_note('Target residency check also failed: ' + str(error))
            raise
        self.check()
        return result

    def prepare(self, blocks, context):
        self.start()
        return self._call('prepare', blocks, context)

    def commit(self, prepared, context):
        self.start()
        return self._call('commit', prepared, context)

    def inspect(self, prepared, context):
        return self._call('inspect', prepared, context)

    def abort(self, prepared, context):
        return self._call('abort', prepared, context)
