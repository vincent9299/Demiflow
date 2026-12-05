"""Bounded, content-pinned business imports delivered with each program."""
from dataclasses import dataclass
from contextlib import contextmanager
from contextvars import ContextVar
import hashlib
import inspect
import os
from pathlib import Path, PurePosixPath
import stat
import sys

from ..contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity

SOURCE_MEDIA = 'text/x-python'
MAX_SOURCES = 64
PROJECT_IMPORTS = 'project-python-v2'
MODULE_IMPORTS = 'project-python-v1'
HISTORY_IMPORTS = 'audit-unversioned-imports'
EAGER_IMPORTS = 'legacy-eager'
LOADED_IMPORTS = 'legacy-loaded'


_SOURCE_CAPTURE = ContextVar('demiflow_program_source_capture', default=None)


@contextmanager
def _source_capture():
    """Share captured file identities only for this program or shared group."""
    current = _SOURCE_CAPTURE.get()
    token = _SOURCE_CAPTURE.set({}) if current is None else None
    try:
        yield
    finally:
        if token is not None:
            _SOURCE_CAPTURE.reset(token)


def source_media(name):
    return 'application/octet-stream' if ':' in name else SOURCE_MEDIA


def _package_name(name):
    if type(name) is not str or len(name) > 512 or not all(part.isidentifier() for part in name.split('.')):
        raise DataflowError('INVALID_CONTRACT', 'Invalid Python package or module name')
    return name


def _relative_member(value):
    if type(value) is not str or not value or len(value) > 512 or any(ch in value for ch in ('\\', ':', '\x00')):
        raise DataflowError('INVALID_CONTRACT', 'Invalid package member')
    path = PurePosixPath(value)
    if path.is_absolute() or '..' in path.parts or not path.parts or value != path.as_posix():
        raise DataflowError('INVALID_CONTRACT', 'Package member must be a canonical relative file')
    return path


def _member_chunks(path):
    # Anchor every directory descriptor before opening the next component. Directories are only looked up
    # (O_PATH): a sandbox may let the file be read while / and other ancestors grant no directory read.
    flags = os.O_PATH | os.O_NOFOLLOW | os.O_DIRECTORY
    fd = os.open(path.anchor, flags)
    try:
        for component in path.parts[1:-1]:
            child = os.open(component, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        leaf = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(leaf, 'rb') as stream:
            info = os.fstat(leaf)
            if not stat.S_ISREG(info.st_mode):
                raise DataflowError('INVALID_CONTRACT', 'Package member must be a regular file')
            remaining = info.st_size
            while remaining:
                chunk = stream.read(min(65536, remaining))
                if not chunk:
                    raise DataflowError('CODE_MISMATCH', 'Package member changed during sealing')
                remaining -= len(chunk)
                yield chunk
            if stream.read(1):
                raise DataflowError('CODE_MISMATCH', 'Package member changed during sealing')
    except OSError as exc:
        raise DataflowError('CODE_MISMATCH', 'Cannot read a direct declared package member: ' + str(path)) from exc
    finally:
        os.close(fd)


@dataclass(frozen=True)
class SourceFile:
    path: Path
    digest: str
    size: int

    @classmethod
    def capture(cls, path, *, deadline=None):
        def check():
            if deadline is not None:
                from time import monotonic
                if monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Source authentication exceeded original deadline')
        check()
        path = Path(path)
        captured = _SOURCE_CAPTURE.get()
        if captured is not None and path in captured:
            return captured[path]
        if captured is not None and len(captured) >= MAX_SOURCES:
            raise DataflowError('BUDGET_EXCEEDED', 'Business capture exceeds its source count budget')
        digest = hashlib.sha256()
        size = 0
        for chunk in _member_chunks(path):
            check()
            digest.update(chunk)
            size += len(chunk)
        check()
        result = cls(path, digest.hexdigest(), size)
        if captured is not None:
            captured[path] = result
        return result

    def chunks(self):
        """Recheck the pinned bytes before the receiver publishes the file."""
        digest = hashlib.sha256()
        size = 0
        for chunk in _member_chunks(self.path):
            size += len(chunk)
            if size > self.size:
                raise DataflowError('CODE_MISMATCH', 'Business source changed during sealing')
            digest.update(chunk)
            yield chunk
        if size != self.size or digest.hexdigest() != self.digest:
            raise DataflowError('CODE_MISMATCH', 'Business source changed during sealing')


def _add_declared_members(target, sources):
    declared = inspect.getattr_static(target, '__demiflow_package_files__', None)
    if declared is None:
        return
    if type(declared) is not dict or len(declared) > MAX_SOURCES:
        raise DataflowError('INVALID_CONTRACT', 'Package files require a bounded package-to-tuple mapping')
    for package, files in declared.items():
        _package_name(package)
        module = sys.modules.get(package)
        # Only loaded business packages can contribute files. Declaring a name
        # must never import or execute that package to locate it.
        path = _classify_dependency_module(module) if module is not None else None
        if (path is None or path.name != '__init__.py' or not path.is_absolute() or type(files) is not tuple
                or Path(vars(module).get('__file__', '')) != path):
            raise DataflowError('INVALID_CONTRACT', 'Package files require a loaded business package and relative file tuple')
        if len(files) > MAX_SOURCES:
            raise DataflowError('BUDGET_EXCEEDED', 'Package files exceed the source count budget')
        seen = set()
        for item in files:
            relative = _relative_member(item)
            if relative in seen:
                raise DataflowError('INVALID_CONTRACT', 'Duplicate declared package file')
            seen.add(relative)
            member = path.parent / relative
            if member.suffix == '.py':
                parts = relative.parent.parts if relative.name == '__init__.py' else relative.with_suffix('').parts
                name = _package_name('.'.join((package, *parts)))
            else:
                name = package + ':' + item
            if name not in sources and len(sources) >= MAX_SOURCES:
                raise DataflowError('BUDGET_EXCEEDED', 'Package files exceed the source count budget')
            old = sources.get(name)
            source = SourceFile.capture(member)
            if old is not None and old != source:
                raise DataflowError('CODE_MISMATCH', 'One package member has conflicting source bytes')
            sources[name] = source


def business_sources(kind, value, *, discovery=PROJECT_IMPORTS):
    with _source_capture():
        return _business_sources(kind, value, discovery=discovery)


def _business_sources(kind, value, *, discovery):
    from ...data.plan import LogicalPlan, MapOp
    if kind == 'callable':
        sources = business_dependency_modules(LogicalPlan((MapOp(callable=value),)), discovery=discovery)
        _add_declared_members(value.target, sources)
    elif kind == 'source':
        sources = business_dependency_modules(LogicalPlan(()), source=value, discovery=discovery)
    elif kind in ('aggregate', 'sink'):
        # These declarations carry business classes, method globals and
        # captured factories just like a callable. Seed the same bounded,
        # passive walk; do not invent a second dependency discovery policy.
        roots = value if kind == 'aggregate' and type(value) is tuple else (value,)
        sources = business_dependency_modules(LogicalPlan(()), declaration_roots=roots,
                                              discovery=discovery)
        for root in roots:
            _add_declared_members(root, sources)
    else:
        sources = {}
    # A package initializer executes before its member; pin it as actual code.
    for name in tuple(sources):
        if ':' in name:
            continue
        parts = name.split('.')
        source_path = sources[name].path
        folder = source_path.parent
        for length in range(1, len(parts)):
            parent = '.'.join(parts[:length])
            # Resolve from the member's owned source directory without importing
            # or executing a package merely to seal a program.
            levels = len(parts) - length - (0 if source_path.name == '__init__.py' else 1)
            directory = folder
            for _ in range(levels):
                directory = directory.parent
            path = directory / '__init__.py'
            if path.is_file() and parent not in sources:
                if len(sources) >= MAX_SOURCES:
                    raise DataflowError('BUDGET_EXCEEDED', 'Business imports exceed their source count budget')
                sources[parent] = SourceFile.capture(path)
    return sources


def source_identity(sources):
    return {name: {'sha256': source.digest, 'bytes': source.size,
                   'package': source.path.name == '__init__.py'}
            for name, source in sorted(sources.items())}


def stage_sources(sources, *, store):
    from dataclasses import asdict
    return {name: asdict(store.put(source.chunks(), max_bytes=max(1, source.size), media_type=source_media(name)))
            for name, source in sorted(sources.items())}


def mount_sources(refs, expected, *, store, cache, deadline=None):
    """Populate the managed worker cache only from sealed, hash-verified bytes."""
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields
    from demiflow.execution.storage.reading import read_sealed_chunks
    from demiflow.execution.storage.state_artifacts import atomic_chunks
    if not isinstance(refs, dict) or set(refs) != set(expected) or len(refs) > MAX_SOURCES:
        raise DataflowError('CORRUPT_ARTIFACT', 'Business import membership differs')
    if not refs:
        return {}
    root = Path(cache) / 'business' / identity(expected)
    paths = {}
    for name, fact in expected.items():
        if deadline is not None:
            from time import monotonic
            if monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Source mounting exceeded original loading deadline')
        if ':' in name:
            package, _, item = name.partition(':')
            member = _relative_member(item)
            if member.suffix == '.py' or fact['package']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Ambiguous sealed package member')
            relative = Path(*_package_name(package).split('.')) / member
        else:
            relative = Path(*_package_name(name).split('.'))
            relative = relative / '__init__.py' if fact['package'] else relative.with_suffix('.py')
        target = root / relative
        paths[name] = target
        if any(path.is_symlink() for path in (target, *target.parents)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Business code cache contains a symlink')
        ref = artifact_reference_from_fields(refs[name])
        if ref.digest != fact['sha256'] or ref.size_bytes != fact['bytes']:
            raise DataflowError('CODE_MISMATCH', 'Business source differs from the program pin')
        def checked_chunks():
            chunks = read_sealed_chunks(store, ref, media_type=source_media(name))
            try:
                for chunk in chunks:
                    if deadline is not None:
                        from time import monotonic
                        if monotonic() >= deadline:
                            raise DataflowError('DEADLINE_EXCEEDED', 'Source mounting exceeded original deadline')
                    yield chunk
            finally:
                chunks.close()
        chunks = checked_chunks()
        if target.exists():
            for _ in chunks:
                pass
            cached = SourceFile.capture(target, deadline=deadline)
            if cached.size != ref.size_bytes or cached.digest != ref.digest:
                raise DataflowError('CODE_MISMATCH', 'Cached business code differs')
        else:
            atomic_chunks(target, chunks)
    # Existing imports are deliberately not replaced: recomputing the loaded
    # program pin detects stale modules. Fresh workers import this exact bundle.
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    # A sealed namespace package must not resolve to an unrelated regular
    # package later on PYTHONPATH (e.g. another project's operators package).
    from importlib.machinery import ModuleSpec
    from types import ModuleType
    for name in expected:
        if ':' in name:
            continue
        parts = name.split('.')
        for length in range(1, len(parts)):
            parent = '.'.join(parts[:length])
            if parent in expected:
                continue
            location = str(root.joinpath(*parts[:length]))
            module = sys.modules.get(parent)
            if module is None:
                module = ModuleType(parent)
                module.__package__ = parent
                module.__spec__ = ModuleSpec(parent, loader=None, is_package=True)
                module.__path__ = module.__spec__.submodule_search_locations
                sys.modules[parent] = module
            if getattr(module, '__file__', None) is not None or not hasattr(module, '__path__'):
                raise DataflowError('CODE_MISMATCH', 'Business namespace is occupied by another package')
            if location not in module.__path__:
                module.__path__.append(location)
    return paths


_DEP_MAX_MODULES = 64
_DEP_MAX_FUNCTIONS = 256
_DEP_MAX_NODES = 4096


def stable_code_identity(value):
    """Normalize ``describe`` output for cross-process cloudpickle stability.

    cloudpickle reconstructs a function-local class with a stripped ``__qualname__``
    (the enclosing ``<locals>`` scope does not exist in the worker), so describe's
    qualified-name label is not round-trip stable. The code-pin binds the actually
    executed code (``source_hash`` + ``code_record`` + closure), not that label, so
    reduce each function/class ``name`` to its final component. Structural plan
    identity is bound separately by the sealed logical_dag operator recheck.
    """
    if isinstance(value, dict):
        return {k: (v.rsplit(".", 1)[-1]
                    if k == "name" and isinstance(v, str) and "module" in value
                    else stable_code_identity(v))
                for k, v in value.items()}
    if isinstance(value, list):
        return [stable_code_identity(v) for v in value]
    return value


def _classify_dependency_module(module):
    """Classify a ``__globals__`` module: return a business source Path to pin, or
    None to skip (platform / stdlib / site-packages third-party / compiled ext).

    Passive — reads only module metadata and the source path, never executes code.
    A module that is neither stdlib nor platform nor third-party and has no
    resolvable Python source (dynamic, no ``__file__``) fail-closes: the code-pin
    refuses rather than silently leaving an unpinned business dependency.
    """
    import inspect
    import os
    import sys
    name = getattr(module, "__name__", "") or ""
    if name.split(".", 1)[0] in sys.stdlib_module_names:
        return None
    if name == "demiflow" or name.startswith("demiflow."):
        return None
    try:
        filename = inspect.getsourcefile(module)
    except (TypeError, OSError):
        filename = None
    module_filename = getattr(module, "__file__", None)
    filename = filename or module_filename
    if filename:
        return _business_source_path(filename, module_filename)
    if getattr(module, "__path__", None) is not None:
        return None
    raise RecoveryContractError(
        "Business dependency module has no resolvable source; code-pin refuses (fail-closed): " + name)


def _business_source_path(filename, module_filename):
    import site
    import sysconfig
    path = Path(filename)
    try:
        resolved = path.resolve()
    except OSError:
        resolved = path
    if resolved.is_relative_to(Path(__file__).resolve().parents[2]):
        return None
    # A virtual environment may explicitly inherit its base installation.
    # Only accept active interpreter installation roots, never arbitrary
    # PYTHONPATH directories that merely end in "site-packages".
    roots = {sysconfig.get_path(key) for key in ('purelib', 'platlib')}
    roots.update(path for path in site.getsitepackages() if path in sys.path)
    for base in roots:
        if base and resolved.is_relative_to(Path(base).resolve()):
            return None
        if base and module_filename:
            # An installation may link a package to shared wheel files.
            # Keep its original installation ownership before following
            # that link; arbitrary sys.path entries are not installation
            # roots. Both source and module metadata must agree. Editable
            # sources outside this root remain business code to be pinned.
            installed = Path(os.path.abspath(base))
            if all(Path(os.path.abspath(value)).is_relative_to(installed)
                   for value in (filename, module_filename)):
                return None
    if resolved.suffix == ".py" and resolved.is_file():
        return resolved
    return None


def _module_registered_by_value(module_name):
    """True if cloudpickle carries this module (or a parent package) by value, so
    its importable functions/classes still travel by value (workbench seal, F9).
    Mirrors cloudpickle's ``_is_registered_pickle_by_value`` via its public registry.
    """
    import cloudpickle
    registered = cloudpickle.list_registry_pickle_by_value()
    name = module_name
    while True:
        if name in registered:
            return True
        parent = name.rsplit(".", 1)[0]
        if parent == name:
            return False
        name = parent


def _static_reference_member(owner, name):
    import inspect
    value = inspect.getattr_static(owner, name, None)
    # Native staticmethod lookup returns the underlying function. Preserve
    # cloudpickle's import-by-name classification without running descriptors.
    if issubclass(type(owner), type) and type(value) is staticmethod:
        return value.__func__
    return value


def _is_by_reference_udf(function):
    """True if cloudpickle carries this UDF by reference (importable module +
    qualname, not registered by value), so the worker re-imports the identical
    module namespace. Mirrors cloudpickle's ``_should_pickle_by_reference``.

    By-value UDFs (lambdas, ``<locals>`` closures, ``__main__`` scripts, or functions
    in a ``register_pickle_by_value`` module) reconstruct a minimal ``__globals__`` on
    the worker that differs from the driver's full module namespace, so traversing
    them by reference would diverge the manifest; their code is pinned by ``describe``
    (source/bytecode/closure) and the cloudpickle payload.
    """
    import sys
    import inspect
    module_name = getattr(function, "__module__", None)
    if not module_name or module_name == "__main__":
        return False
    module = sys.modules.get(module_name)
    if module is None:
        return False
    obj = module
    for part in getattr(function, "__qualname__", "").split("."):
        if part == "<locals>":
            return False
        obj = _static_reference_member(obj, part)
        if obj is None:
            return False
    if obj is not function:
        return False
    return not _module_registered_by_value(module_name)


def _is_by_reference_class(cls):
    """True if cloudpickle carries this class by reference (importable module +
    qualname, not registered by value), so the worker re-imports it; its defining
    module is then pinnable. A by-value class (``<locals>``/``__main__``/registered
    module) is reconstructed on the worker, so its defining module is never pinned
    (R4) — only its captured state is walked.
    """
    import sys
    import inspect
    module_name = _class_module(cls)
    if not module_name or module_name == "__main__":
        return False
    module = sys.modules.get(module_name)
    if module is None:
        return False
    obj = module
    for part in type.__dict__["__qualname__"].__get__(cls, type(cls)).split("."):
        if part == "<locals>":
            return False
        obj = _static_reference_member(obj, part)
        if obj is None:
            return False
    if obj is not cls:
        return False
    return not _module_registered_by_value(module_name)


def code_global_names(code):
    """Global names a code object (and its nested code constants) references.

    Mirrors cloudpickle's ``_extract_code_globals``: only global-referencing opcodes
    (LOAD/STORE/DELETE_GLOBAL), not the broader ``co_names`` (which also lists
    attribute/import names). This is exactly the globals subset cloudpickle carries
    by value, so the driver's full namespace and the worker's reconstructed subset
    reach the same values (F9). Freevars (closure cells) are reached via ``__closure__``.
    """
    import dis
    import opcode
    import types
    global_ops = {opcode.opmap[name] for name in
                  ("LOAD_GLOBAL", "STORE_GLOBAL", "DELETE_GLOBAL")}
    names = set()

    def walk(co):
        for instr in dis.get_instructions(co):
            if instr.opcode in global_ops:
                names.add(instr.argval)
        for const in co.co_consts:
            if isinstance(const, types.CodeType):
                walk(const)

    walk(code)
    return names


def _by_value_reachable(function):
    """Values a by-value function carries, mirroring cloudpickle ``_function_getstate``:
    referenced globals subset + closure cells + ``__defaults__`` + ``__kwdefaults__``
    + ``__dict__`` + ``__annotations__``. A business module in any of these travels by
    name (the worker re-imports it), so it must be pinned (F7c).

    Passive — reads attributes only, never executes code. An empty cell (ValueError)
    is skipped, mirroring ``describe``.
    """
    namespace = function.__globals__
    values = [namespace[name] for name in code_global_names(function.__code__)
              if name in namespace]
    for cell in function.__closure__ or ():
        try:
            values.append(cell.cell_contents)
        except ValueError:
            pass
    values.extend(function.__defaults__ or ())
    values.extend((function.__kwdefaults__ or {}).values())
    values.extend(function.__dict__.values())
    values.extend((function.__annotations__ or {}).values())
    return values


def _class_namespace(cls):
    # Read the built-in type storage, not a metaclass attribute or descriptor.
    return type.__dict__["__dict__"].__get__(cls, type(cls))


def _class_mro(cls):
    return type.__dict__["__mro__"].__get__(cls, type(cls))


def _class_module(cls):
    name = type.__dict__["__module__"].__get__(cls, type(cls))
    if type(name) is not str:
        raise RecoveryContractError("Class module name must be a plain string")
    return name


def _instance_namespace(value):
    import types
    for base in _class_mro(type(value)):
        descriptor = _class_namespace(base).get("__dict__")
        if type(descriptor) is types.GetSetDescriptorType:
            return descriptor.__get__(value, type(value))
    return None


def _declared_slots(cls):
    """Actual native slots, including private names and dict/iterator declarations."""
    import types
    slots = []
    for base in _class_mro(cls):
        namespace = _class_namespace(base)
        if '__slots__' in namespace:
            slots.extend(name for name, descriptor in namespace.items()
                         if name not in ('__dict__', '__weakref__')
                         and type(descriptor) is types.MemberDescriptorType)
    return slots


def _instance_slots(value):
    import types
    # Member descriptors are native storage readers. An arbitrary property with
    # the same name is never invoked while sealing code.
    for base in _class_mro(type(value)):
        namespace = _class_namespace(base)
        for slot in _declared_slots(base):
            descriptor = namespace.get(slot)
            if type(descriptor) is types.MemberDescriptorType:
                try:
                    yield descriptor.__get__(value, type(value))
                except AttributeError:
                    pass


def _is_walkable_value(value):
    """True if a value is a composite the dependency walk recurses (not a leaf).

    Filtering leaves before enqueue keeps the value budget meaningful: primitives,
    bytes and opaque C objects without introspectable state carry no by-name
    business module and are skipped passively.
    """
    import functools
    import inspect
    import types
    kind = type(value)
    if value is None or issubclass(kind, (str, int, float, bool, bytes, bytearray)):
        return False
    if issubclass(kind, (types.ModuleType, functools.partial,
                          list, tuple, set, frozenset, dict)):
        return True
    if kind in (types.FunctionType, types.MethodType) or issubclass(kind, type):
        return True
    if type(value) in (staticmethod, classmethod, property) or _instance_namespace(value) is not None:
        return True
    return bool(_declared_slots(type(value)))


def _bytecode_import_names(function):
    """Yield statically named imports, including those in nested functions."""
    import dis
    import types
    from importlib.util import resolve_name

    package = function.__globals__.get('__package__') or (function.__module__ or '').rpartition('.')[0]
    pending = [function.__code__]
    while pending:
        code = pending.pop()
        pending.extend(item for item in code.co_consts if type(item) is types.CodeType)
        # Python compiles an import statement as LOAD_CONST level,
        # LOAD_CONST fromlist, IMPORT_NAME. No import or user hook is run.
        level = fromlist = None
        for instruction in dis.get_instructions(code):
            if instruction.opname in ('CACHE', 'EXTENDED_ARG'):
                continue
            if instruction.opname == 'IMPORT_NAME':
                if type(level) is not int or (fromlist is not None and type(fromlist) is not tuple):
                    raise DataflowError('INVALID_CONTRACT', 'Cannot seal a nonliteral import instruction')
                name = instruction.argval
                if level:
                    try:
                        name = resolve_name('.' * level + name, package)
                    except (ImportError, ValueError) as exc:
                        raise DataflowError('INVALID_CONTRACT', 'Relative import has no defining package') from exc
                yield name, True
                for member in fromlist or ():
                    if member != '*':
                        yield name + '.' + member, False
            level, fromlist = fromlist, instruction.argval if instruction.opname in ('LOAD_CONST', 'LOAD_SMALL_INT') else None


def _file_import_chain(name, roots, *, require_origin=False, workspace_bytes=None, deadline=None):
    """Follow Python file/package precedence without invoking import hooks."""
    from importlib.machinery import EXTENSION_SUFFIXES
    parts = name.split('.')
    if parts[0] == 'demiflow' or parts[0] in sys.stdlib_module_names:
        return
    for index, part in enumerate(parts):
        if deadline is not None:
            from time import monotonic
            if monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Source lookup exceeded original deadline')
        root_bytes = (sum(512 * (len(str(root)) + len(name)) + 4096 for root in roots)
                      if workspace_bytes is not None and isinstance(roots, (list, tuple)) else 0)
        namespace_bytes = 0
        if not part.isidentifier():
            return
        namespaces = []
        for root in roots:
            if workspace_bytes is not None:
                temporary = 512 * (len(str(root)) + len(name)) + 4096
                if root_bytes + namespace_bytes + temporary > workspace_bytes:
                    raise DataflowError('RESOURCE_INFEASIBLE', 'Source lookup exceeds its original workspace')
            if deadline is not None and monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Source lookup exceeded original deadline')
            stem = root / part
            directory = stem.is_dir()
            bases = (stem / '__init__', stem) if directory else (stem,)
            # A native extension can take precedence over an adjacent .py.
            file = next((path for base in bases for suffix in (*EXTENSION_SUFFIXES, '.py', '.pyc')
                         if (path := base.with_suffix(suffix)).is_file()), None)
            if file is None:
                if directory:
                    namespaces.append(stem)
                    if workspace_bytes is not None:
                        namespace_bytes += temporary
                continue
            source = _business_source_path(file, file)
            if source is None:
                return
            yield '.'.join(parts[:index + 1]), source
            if file.parent != stem:
                return
            roots = (stem,)
            break
        else:
            roots = namespaces
            if not roots:
                if require_origin and name not in sys.modules:
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Cannot establish the original import origin: ' + name)
                return


def _by_value_import_paths(function, *, audit=False):
    """Find script and cell imports on the worker's actual roots, including mounted code."""
    roots = [Path(entry).absolute() for entry in sys.path if type(entry) is str]
    found, seen = {}, set()
    for name, explicit in _bytecode_import_names(function):
        if (name, explicit) in seen:
            continue
        seen.add((name, explicit))
        if len(seen) > _DEP_MAX_NODES:
            raise RecoveryContractError('Business import walk exceeds its name budget')
        for module_name, path in _file_import_chain(name, roots, require_origin=audit and explicit):
            found[module_name] = path
            if len(found) > MAX_SOURCES:
                raise DataflowError('BUDGET_EXCEEDED', 'Business imports exceed their source count budget')
    return found.items()


def _by_value_business_modules(function, *, discovery=PROJECT_IMPORTS):
    """Business modules reachable from a by-value UDF's captured state (gap④ R2).

    cloudpickle carries a by-value closure's captured modules BY NAME (the worker
    re-imports them), but ``describe`` records them name-only and the by-reference
    walk excludes by-value UDFs entirely. This walks the closure's referenced
    globals + cells and recurses composite capture forms — nested by-value
    functions/classes, bound methods, ``functools.partial`` (func/args/keywords),
    containers (list/tuple/dict/set/frozenset) and instances (type module if
    by-reference + ``__dict__`` + declared slots) — to reach every captured business
    module. The returned modules seed the SAME module BFS, which pins their source
    and recurses their full namespace (consistent worker-side once re-imported by
    name). Bounded (function/value budgets), cycle-safe (visited ids), passive (no
    code execution) and fail-closed (over-budget refuses). ``__main__`` and by-value
    defining modules are never pinned (R4); their own code is bound by ``describe``.
    """
    import functools
    import inspect
    import sys
    import types
    from collections import deque

    modules, pending, visited = [], deque([function]), set()
    functions = nodes = 0

    def enqueue(values):
        pending.extend(v for v in values if _is_walkable_value(v))
        if len(pending) > _DEP_MAX_NODES:
            raise RecoveryContractError(
                "Business dependency walk exceeds value budget; code-pin refuses (fail-closed)")

    while pending:
        value = pending.popleft()
        marker = id(value)
        if marker in visited:
            continue
        visited.add(marker)
        nodes += 1
        if nodes > _DEP_MAX_NODES:
            raise RecoveryContractError(
                "Business dependency walk exceeds value budget; code-pin refuses (fail-closed)")
        kind = type(value)
        if issubclass(kind, types.ModuleType):
            name = types.ModuleType.__dict__["__dict__"].__get__(value, kind).get("__name__", "")
            if name and name != "__main__":
                modules.append(value)
            continue
        if type(value) in (staticmethod, classmethod):
            enqueue((value.__func__,))
            continue
        if type(value) is property:
            enqueue((value.fget, value.fset, value.fdel))
            continue
        if kind is types.MethodType:
            enqueue((value.__self__, value.__func__))
            continue
        if kind is types.FunctionType:
            functions += 1
            if functions > _DEP_MAX_FUNCTIONS:
                raise RecoveryContractError(
                    "Business dependency walk exceeds function budget; code-pin refuses (fail-closed)")
            if _is_by_reference_udf(value):
                module = sys.modules.get(value.__module__)
                if module is not None:
                    pending.append(module)
            else:
                if discovery in (PROJECT_IMPORTS, HISTORY_IMPORTS):
                    modules.extend(_by_value_import_paths(value, audit=discovery == HISTORY_IMPORTS))
                enqueue(_by_value_reachable(value))
            continue
        if issubclass(kind, type):
            if _is_by_reference_class(value):
                module = sys.modules.get(_class_module(value))
                if module is not None:
                    pending.append(module)
            else:
                enqueue(_class_namespace(value).values())
                enqueue(type.__dict__["__bases__"].__get__(value, type(value)))
                enqueue((type(value),))
            continue
        if issubclass(kind, functools.partial):
            fields = functools.partial.__dict__
            enqueue((fields['func'].__get__(value, kind),))
            enqueue(fields['args'].__get__(value, kind))
            enqueue(dict.values(fields['keywords'].__get__(value, kind)))
            continue
        if issubclass(kind, dict):
            enqueue(dict.values(value))
            continue
        container = next((base for base in (list, tuple, set, frozenset)
                          if issubclass(kind, base)), None)
        if container is not None:
            enqueue(container.__iter__(value))
            continue
        cls = type(value)
        # cloudpickle serializes a by-value instance's class as well as its data.
        # Methods can carry by-name modules even when the instance dict is empty.
        # Re-enter the same BFS so cycles, function/value limits and source
        # digest/archive membership remain one authority.
        enqueue((cls,))
        state = _instance_namespace(value)
        if type(state) is dict:
            enqueue(state.values())
        enqueue(_instance_slots(value))
    return modules


def source_callable_roots(source):
    """Business callables a native source declaration carries, in input_path order.

    ``describe(source)`` binds a reducer's own source/bytecode/closure but never
    ``__globals__``, so an imported business helper escapes the code-pin exactly as
    a plan UDF's does (gap④). These roots seed the SAME module BFS in
    ``business_dependency_modules``; the dependency-traversal authority is not
    duplicated here.

    Only explicit native source types are walked, depth-first in structural order
    (a node's own callables, then ``left``/``right``/``inputs[i]``), so the root
    order is the stable input_path order and does not depend on dict iteration or
    object identity. Passive: no user property, ``__getattr__`` or callable is
    invoked. A nested ``PlanInput.plan``'s operations belong to that slice's own
    ``plan`` argument and are deliberately not re-walked. Shared substructures are
    visited per position (no implicit folding); a true cycle, an over-budget
    structure, or a callable that cannot be pinned fail closed.
    """
    import functools
    import inspect
    from ...data.plan import CallableSpec
    from ...data.sources import (
        FileSource, IterableSource, KeyedSource, PlanInput, SqlSource, UnionSource,
    )

    def pinnable(value):
        """Reduce a declared callable to the function whose code must be pinned."""
        if value is None or isinstance(value, (str, int, float, bool, bytes, bytearray)):
            return None
        if inspect.isfunction(value):
            return value
        if inspect.ismethod(value):
            return value.__func__
        if isinstance(value, CallableSpec):
            return pinnable(value.target)
        if isinstance(value, functools.partial):
            return pinnable(value.func)
        if callable(value):
            raise RecoveryContractError(
                "Source callable is not a pinnable function; code-pin refuses (fail-closed)")
        return None

    roots, pending = [], [(source, frozenset())]
    nodes = 0
    while pending:
        value, ancestors = pending.pop()
        if value is None:
            continue
        marker = id(value)
        if marker in ancestors:
            raise RecoveryContractError(
                "Source declaration is cyclic; code-pin refuses (fail-closed)")
        nodes += 1
        if nodes > _DEP_MAX_NODES:
            raise RecoveryContractError(
                "Source declaration exceeds value budget; code-pin refuses (fail-closed)")
        lineage = ancestors | {marker}
        children = []
        if type(value) is PlanInput:
            children.append(value.source)
        elif type(value) is KeyedSource:
            for name in ("reducer", "initial"):
                root = pinnable(getattr(value, name))
                if root is not None:
                    roots.append(root)
            kwargs = value.reducer_kwargs or {}
            for name in sorted(kwargs):
                root = pinnable(kwargs[name])
                if root is not None:
                    roots.append(root)
            children.extend((value.left, value.right))
        elif type(value) is UnionSource:
            children.extend(value.inputs)
        elif type(value) is SqlSource:
            root = pinnable(value.connection_factory)
            if root is not None:
                roots.append(root)
        elif type(value) is IterableSource:
            root = pinnable(value.factory)
            if root is not None:
                roots.append(root)
        elif type(value) is FileSource and value.format == 'csv':
            import pyarrow.csv as pacsv
            options = value.options.get('parse_options')
            if type(options) is pacsv.ParseOptions:
                callback = options.invalid_row_handler
                root = pinnable(callback)
                if root is not None:
                    # A native CSV partial carries its argument modules too;
                    # the existing bounded value walk owns those dependencies.
                    roots.append(callback if type(callback) is functools.partial else root)
        pending.extend((child, lineage) for child in reversed(children))
    return tuple(roots)


def _ast_import_dependencies(module_name: str, path: Path, *, discovery=PROJECT_IMPORTS):
    """Passively discover business module imports from a module's AST.

    Runtime object traversal misses two common valid patterns:
    1. Top-level constant/schema imports (`from ._schemas import SCHEMA, PROTOCOL`)
       where the bound values are primitives/PyArrow schemas with no defining module.
    2. Function-body lazy relative imports (`from . import _codex`) not yet executed
       at seal time.

    Resolve named Python files in the declaring module's import root without
    loading them. Legacy policies reproduce the two unversioned pin formats.
    """
    import ast
    try:
        tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
    except (OSError, UnicodeDecodeError, SyntaxError):
        return ()

    is_pkg_init = path.name == '__init__.py'
    pkg_parts = module_name.split('.') if is_pkg_init else module_name.split('.')[:-1]
    base_dir = path.parent

    # Derive the import root only when the module name actually maps to
    # this file. Synthetic modules need not have that directory structure.
    member = Path(*module_name.split('.'))
    member = member / '__init__.py' if is_pkg_init else member.with_suffix('.py')
    project_root = path.parents[len(member.parts) - 1] if path.parts[-len(member.parts):] == member.parts else None

    discovered = []
    seen = set()

    def add_rel(target_parts, target_dir, *, absolute=False):
        if not target_parts or not all(p.isidentifier() for p in target_parts):
            return
        cand_name = '.'.join(target_parts)
        if cand_name in seen:
            return
        py_file = target_dir.with_suffix('.py')
        init_file = target_dir / '__init__.py'
        choices = (init_file, py_file) if discovery in (MODULE_IMPORTS, PROJECT_IMPORTS, HISTORY_IMPORTS) else (py_file, init_file)
        chosen = next((file for file in choices if file.is_file()), None)
        if chosen is not None:
            if absolute:
                check_shadow(target_parts, chosen)
            seen.add(cand_name)
            discovered.append((cand_name, chosen))

    def add_loaded(cand_name):
        if not cand_name or cand_name in seen:
            return
        mod = sys.modules.get(cand_name)
        if mod is not None:
            seen.add(cand_name)
            discovered.append((cand_name, mod))

    deferred = set()
    if discovery != LOADED_IMPORTS:
        for scope in ast.walk(tree):
            if isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
                deferred.update(id(inner) for inner in ast.walk(scope)
                                if isinstance(inner, (ast.Import, ast.ImportFrom)))

    def check_shadow(parts, local):
        # Only inspect a concrete same-project import. Do not silently change
        # which source a thread/worker would use when import roots overlap.
        for entry in sys.path:
            if not isinstance(entry, str):
                continue
            root = Path(entry).absolute()
            if root == project_root:
                break
            top = root / parts[0]
            target = root.joinpath(*parts)
            alternatives = (target / '__init__.py', target.with_suffix('.py'))
            other = next((file for file in alternatives if file.is_file()), None)
            if other is not None:
                if other != local and SourceFile.capture(other).digest != SourceFile.capture(local).digest:
                    raise DataflowError('CODE_MISMATCH', 'Ambiguous business import: ' + '.'.join(parts))
                break
            if (top / '__init__.py').is_file() or top.with_suffix('.py').is_file():
                raise DataflowError('INVALID_CONTRACT', 'Project import is shadowed: ' + '.'.join(parts))

    def add_absolute(name, delayed, *, explicit=True):
        parts = name.split('.')
        if discovery in (MODULE_IMPORTS, PROJECT_IMPORTS, HISTORY_IMPORTS) and project_root is not None:
            if parts[0] == 'demiflow' or parts[0] in sys.stdlib_module_names:
                return
            for length in range(1, len(parts) + 1):
                prefix = parts[:length]
                add_rel(prefix, project_root.joinpath(*prefix), absolute=True)
            if name in seen:
                return
        if discovery == HISTORY_IMPORTS and explicit:
            roots = [Path(entry).absolute() for entry in sys.path if type(entry) is str]
            # A deleted optional helper can otherwise select a different
            # ImportError branch when continuing an old, incomplete seal.
            for candidate, file in _file_import_chain(name, roots, require_origin=True):
                if candidate not in seen:
                    seen.add(candidate)
                    discovered.append((candidate, file))
        if not delayed:
            add_loaded(name)

    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.level >= 1:
                up = node.level - 1
                if up > len(pkg_parts):
                    continue
                anchor_parts = pkg_parts[:len(pkg_parts) - up] if up else list(pkg_parts)
                anchor_dir = base_dir
                for _ in range(up):
                    anchor_dir = anchor_dir.parent
                if node.module:
                    mod_parts = node.module.split('.')
                    mod_dir = anchor_dir.joinpath(*mod_parts)
                    add_rel([*anchor_parts, *mod_parts], mod_dir)
                    for alias in node.names:
                        if alias.name != '*':
                            add_rel([*anchor_parts, *mod_parts, alias.name], mod_dir / alias.name)
                else:
                    for alias in node.names:
                        if alias.name != '*':
                            add_rel([*anchor_parts, alias.name], anchor_dir / alias.name)
            elif node.module:
                add_absolute(node.module, id(node) in deferred)
                for alias in node.names:
                    if alias.name != '*':
                        add_absolute(f'{node.module}.{alias.name}', id(node) in deferred, explicit=False)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                add_absolute(alias.name, id(node) in deferred)
    return tuple(discovered)


def business_dependency_modules(plan, *, source=None, discovery=PROJECT_IMPORTS, declaration_roots=()):
    """Transitive closure of business modules a plan's pure UDF maps import.

    ``describe`` binds a UDF's own source/bytecode/closure but never ``__globals__``,
    so an imported business helper escapes the code-pin (gap④). This walks each
    by-reference pure-UDF ``__globals__`` for business modules and recurses through
    their own namespaces, pinning every business module's source. A by-value front-end
    additionally reaches the business modules a closure/lambda/``__main__`` UDF
    CAPTURES (cells + instance/partial/container state, R2), seeding the same BFS.
    Platform (``demiflow.*``), stdlib and site-packages third-party modules are
    skipped — platform source is provenance, not business code; third-party env
    resolution is deferred (D5). Bounded (≤64 modules, plus
    function/value walk budgets), deterministic (sorted by name), cycle-safe (visited
    set) and passive (no code execution). Over-budget or an unresolvable business
    source fail-closes at seal. The worker recomputes this from its own actual imports,
    so an edited helper changes the manifest and the load gate refuses. Returns
    source file fingerprints sorted by module name.
    """
    import inspect
    import sys
    import types
    from collections import deque
    from demiflow.execution.seal.plan_facts import operation_facts

    def udfs():
        for operation in plan.operations:
            try:
                if operation_facts(operation).get("native") is not None:
                    continue
            except (RuntimeError, ValueError, TypeError):
                pass
            target = getattr(getattr(operation, "callable", None), "target", None)
            function = target.__self__ if type(target) is types.MethodType else target
            if type(function) is types.FunctionType and _is_by_reference_udf(function):
                yield function

    def candidates(namespace):
        for value in list(namespace.values()):
            if issubclass(type(value), types.ModuleType):
                yield value
            elif type(value) is types.FunctionType or issubclass(type(value), type):
                module_name = value.__module__ if type(value) is types.FunctionType else _class_module(value)
                module = sys.modules.get(module_name)
                if module is not None:
                    yield module

    def by_value_udfs():
        for operation in plan.operations:
            try:
                if operation_facts(operation).get("native") is not None:
                    continue
            except (RuntimeError, ValueError, TypeError):
                pass
            target = getattr(getattr(operation, "callable", None), "target", None)
            function = target.__self__ if type(target) is types.MethodType else target
            if type(function) is types.FunctionType and not _is_by_reference_udf(function):
                yield function
            elif function is not None and type(function) is not types.FunctionType:
                # A callable class/instance/partial is serialized too. Its
                # by-value class methods and capture slots use the same walk.
                yield function

    pending = deque()
    for function in udfs():
        pending.extend(candidates(function.__globals__))
    # By-value front-end (gap④ R2): a closure/lambda/__main__ UDF is excluded above,
    # yet cloudpickle carries its captured business modules by name. Reach them
    # through cells + composite state and seed the SAME module BFS (unchanged).
    for function in by_value_udfs():
        pending.extend(_by_value_business_modules(function, discovery=discovery))
    if type(declaration_roots) is not tuple or len(declaration_roots) > _DEP_MAX_NODES:
        raise RecoveryContractError('Program dependency roots exceed the original declaration budget')
    if declaration_roots:
        # One walk keeps the original aggregate function/value budget shared
        # by all declared members and handles instance/class cycles once.
        pending.extend(_by_value_business_modules(declaration_roots, discovery=discovery))
    # Source side of gap④: a native source's reducer/factory imports business
    # helpers through its own __globals__/captures, which describe(source) never
    # walks. Same roots, same by-reference split, same BFS and budgets.
    for function in source_callable_roots(source) if source is not None else ():
        if _is_by_reference_udf(function):
            pending.extend(candidates(function.__globals__))
        else:
            pending.extend(_by_value_business_modules(function, discovery=discovery))
    visited, found = set(), {}
    while pending:
        item = pending.popleft()
        if isinstance(item, tuple):
            name, raw_path = item
            if not name or name in visited:
                continue
            visited.add(name)
            loaded = sys.modules.get(name)
            if discovery in (MODULE_IMPORTS, PROJECT_IMPORTS, HISTORY_IMPORTS):
                # A static edge has the same transitive source closure in a
                # fresh worker and a driver that already imported the helper.
                path, module = raw_path, None
                if loaded is not None:
                    actual = _classify_dependency_module(loaded)
                    if actual != path and (actual is None or
                            SourceFile.capture(actual).digest != SourceFile.capture(path).digest):
                        raise DataflowError('CODE_MISMATCH', 'Loaded business source differs from the sealed pin: ' + name)
            elif loaded is not None:
                path = _classify_dependency_module(loaded)
                module = loaded
            else:
                path = raw_path if raw_path.suffix == '.py' and raw_path.is_file() else None
                module = None
        else:
            module = item
            name = getattr(module, "__name__", "")
            if not name or name in visited:
                continue
            visited.add(name)
            path = _classify_dependency_module(module)
        if path is None:
            continue
        if len(found) >= _DEP_MAX_MODULES:
            raise RecoveryContractError(
                "Business dependency manifest exceeds budget; code-pin refuses (fail-closed)")
        found[name] = SourceFile.capture(path)
        if module is not None:
            pending.extend(candidates(vars(module)))
        for dep_name, dep_target in _ast_import_dependencies(name, path, discovery=discovery):
            if dep_name in visited:
                continue
            if isinstance(dep_target, Path):
                pending.append((dep_name, dep_target))
            else:
                pending.append(dep_target)
    return {name: found[name] for name in sorted(found)}


def _business_dependency_manifest(plan, *, source=None, discovery=PROJECT_IMPORTS, sources=None):
    """Code-pin dependency digest: business module source identities, no paths.

    Paths are excluded so the driver-sealed and worker-recomputed manifests are
    identical for unedited code regardless of how each side resolved the module.
    """
    if sources is None:
        sources = business_dependency_modules(plan, source=source, discovery=discovery)
    return {name: {"sha256": file.digest, "bytes": file.size}
            for name, file in sorted(sources.items())}


def plan_code_pin(plan, *, source=None, discovery=PROJECT_IMPORTS, sources=None):
    """Code-sensitive identity of the plan's actually-executed operations.

    Mirrors ``plan_identity``'s operation identity: native domain facts for native
    actors (engine code expressed by native declarations), ``describe``
    for pure UDF maps so each business function's ``source_hash`` + ``code_record``
    is bound. Editing business code changes this pin even when cloudpickle carries
    an importable UDF by reference (pickle bytes unchanged). The ``dependencies``
    key pins the transitive business modules each UDF imports (``describe`` never
    walks ``__globals__``), so editing an imported helper also changes the pin.
    The worker recomputes it from the loaded plan alone, so it is the load-time
    code-pin authority. ``source`` adds the native source declaration's own
    callable dependencies (reducer/factory) to the same manifest; omitting it
    keeps the historical bytes exactly. A supplied ``sources`` capture binds
    its complete necessary collection without discovering or reading it again.
    """
    from demiflow.execution.seal.program_identity import operation_identity
    operations = [operation_identity(operation) for operation in plan.operations]
    return {"operations": stable_code_identity(operations),
            "dependencies": _business_dependency_manifest(plan, source=source, discovery=discovery, sources=sources)}
