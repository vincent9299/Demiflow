"""Authenticate program declarations and compose their sealed source identities."""
from __future__ import annotations

from dataclasses import fields, is_dataclass
import hashlib
import json
import math
from types import MappingProxyType
import inspect
from pathlib import Path
import types
import functools
from contextvars import ContextVar
from contextlib import contextmanager
from demiflow.execution.contracts.recovery_contract import code_record
from demiflow.execution.contracts.recovery_contract import identity, document, RecoveryContractError, MAX_DOCUMENT_BYTES

from demiflow.execution.operator_bindings.dataflow_model_factory import operator_owner_facts
from demiflow.execution.contracts.dataflow import shared_binding
from demiflow.execution.contracts.dataflow_errors import DataflowError

from demiflow.execution.contracts.artifact import digest


def file_record(path):
    path = Path(path).resolve()
    return {"path": str(path), "sha256": digest(path.read_bytes())}


def validate_shared_actor_binding(request, graph, *, bounds):
    """Compare current recipe aliases only for plans declaring this contract.

    This traverses declarations without compiling schemas, instantiating actors or opening sources.
    It never updates historical graph/program bytes or their identity algorithms.
    Use the original physical bounds, before starting any replay worker.
    """
    marked = [n for n in graph.nodes if 'actor_binding_version' in n.kernel.configuration]
    if not marked:
        return  # Old plans retain their original interpretation.
    def relation(nodes):
        result = {}
        for node in nodes:
            config = node.kernel.configuration
            if 'actor_binding_version' not in config:
                continue
            if type(config['actor_binding_version']) is not int or config['actor_binding_version'] != 1:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Unsupported actor ownership binding version')
            binding = shared_binding(config, node.occurrence_id)
            result[node.occurrence_id] = frozenset(binding['members']) if binding else frozenset((node.occurrence_id,))
        return result
    original = relation(graph.nodes)
    if _recipe_actor_relation(request, bounds=bounds) != original:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Actor instance sharing differs from the original sealed plan')

def _recipe_actor_relation(request, *, bounds):
    """Replay only the compiler's occurrence preorder, never its source facts.

    Leaf sources contribute one position without touching rows, schema hints,
    SQL connections, files, reader factories or serialized programs. Relational
    and extra inputs reuse the original public structural expansion functions.
    """
    from dataclasses import replace
    from demiflow.data.plan import CallableSpec
    from demiflow.data.sources import KeyedSource, UnionSource
    from demiflow.data.dataflow_operation import NativeOperation
    from demiflow.planning.dataflow_compile import expand_relational_inputs, _hash
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    if request.kind == 'take' and request.arguments.get('limit') == 0:
        from demiflow.planning.dataflow_compile import _lower_request
        request = _lower_request(request)
        if not request.plan.operations and type(request.source).__name__ == 'ItemsSource' and not request.source.items:
            return {}
    sources, operations, visiting, owners, retained = {}, {}, set(), {}, []
    next_index = 0
    def add(spec=None):
        nonlocal next_index
        if next_index >= bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Actor relation exceeds original node budget')
        occurrence = _hash(['dataflow-occurrence-v3', request.action.action_id, next_index])
        next_index += 1
        owner, _auxiliary = operator_owner_facts(spec)
        if owner is not None:
            # Keep declaration owners alive while using object identity as the
            # alias key; structural adapters may create temporary wrappers.
            retained.append(owner)
            owners.setdefault(id(owner), []).append(occurrence)
        return occurrence
    def source_node(source, path):
        key = id(source)
        if key in sources:
            return sources[key]
        if key in visiting:
            raise DataflowError('INVALID_CONTRACT', 'Cyclic source declaration during actor admission')
        visiting.add(key)
        reducer = None
        if isinstance(source, (KeyedSource, UnionSource)):
            for item in expand_relational_inputs(source, path=path, bounds=bounds):
                selected = item.source
                if isinstance(source, KeyedSource) and source.kind == 'exclude_keys' and item.port == 'left':
                    from demiflow.execution.sources.lance_key_source import LanceKeySource
                    selected = LanceKeySource(replace(item.source.query, columns=tuple(source.on)),
                                              request_policy=item.source.request_policy)
                    retained.append(selected)
                chain(selected, item.plan, item.path)
            if isinstance(source, KeyedSource) and source.kind == 'reduce':
                reducer = CallableSpec.create(source.reducer)
        occurrence = add(reducer)
        visiting.remove(key)
        sources[key] = occurrence
        return occurrence
    def chain(source, plan, path):
        if len(path) > bounds.max_depth:
            raise DataflowError('BUDGET_EXCEEDED', 'Actor relation exceeds original graph depth')
        occurrence = source_node(source, path)
        for operation in plan.operations:
            key = (id(source), id(operation))
            if key in operations:
                occurrence = operations[key]
                continue
            spec = getattr(operation, 'callable', None)
            native = native_model_declaration(operation)
            if native is not None:
                spec = native
            if isinstance(operation, NativeOperation):
                spec = operation.factory
            occurrence = add(spec)
            operations[key] = occurrence
        return occurrence
    chain(request.source, request.plan, ())
    return {occurrence: frozenset(members) for members in owners.values() for occurrence in members}


_SOURCE_WALK = ContextVar('demiflow_source_identity_walk', default=None)


_SOURCE_HASHES = ContextVar('demiflow_program_source_hashes', default=None)


@contextmanager
def _captured_source_identity(sources):
    # The caller's captured content is also the source_hash of each function
    # from those files. Keep only identities, never another whole-source copy.
    hashes = {str(source.path.absolute()): (source.digest, source.size)
              for source in sources.values()}
    token = _SOURCE_HASHES.set(hashes)
    try:
        yield
    finally:
        _SOURCE_HASHES.reset(token)


def _function_source_hash(filename):
    if not filename:
        return None
    path = Path(filename)
    key = str(path.absolute())
    captured = _SOURCE_HASHES.get()
    known = captured.get(key) if captured is not None else None
    if known is not None:
        digest, size = known
        if size > 8 * 1024**2:
            raise RecoveryContractError('Callable source exceeds identity byte budget')
        return digest
    if not path.is_file():
        return None
    if path.stat().st_size > 8 * 1024**2:
        raise RecoveryContractError('Callable source exceeds identity byte budget')
    source = path.read_bytes()
    if len(source) > 8 * 1024**2:
        raise RecoveryContractError('Callable source exceeds identity byte budget')
    return hashlib.sha256(source).hexdigest()


def _identity_fields(value):
    """Keep the original eight-field identity of an exact whole Lance target."""
    from demiflow.lance.model import LanceWriteSpec
    for field in fields(value):
        if field.name in {'runtime_contract', 'label'}:
            continue
        if field.name == '_execution_token' and type(value).__module__ == 'demiflow.data.plan':
            continue
        if (type(value) is LanceWriteSpec and field.name == 'commit_scope'
                and value.commit_scope == 'whole'):
            continue
        yield field


def describe(value, depth=0):
    if depth > 32:
        raise RecoveryContractError("Plan identity exceeds depth budget")
    if type(value) is str and len(value) > MAX_DOCUMENT_BYTES:
        raise RecoveryContractError('Plan declaration exceeds byte budget')
    if value is None or type(value) in (str, int, float, bool):
        return value
    from enum import Enum
    if isinstance(value, Enum):
        # Previously unsupported typed declaration; retain enum type as well as
        # its value. Existing native prompt JSON identities never enter here.
        return {'enum': type(value).__module__ + '.' + type(value).__qualname__,
                'value': describe(value.value, depth + 1)}
    if type(value) is bytes:
        return {"bytes_sha256": hashlib.sha256(value).hexdigest(), "bytes": len(value)}
    if type(value) in (tuple, list):
        if len(value) > 100000:
            raise RecoveryContractError("Plan declaration exceeds item budget")
        # Large literal inputs are reduced to bounded semantic identities.
        if len(value) > 1024:
            digest = hashlib.sha256()
            for item in value:
                digest.update(document(describe(item, depth + 1)))
                digest.update(b"\n")
            return {"items": len(value), "sha256": digest.hexdigest()}
        result, size = [], 2
        for item in value:
            described = describe(item, depth + 1)
            size += len(document(described)) + bool(result)
            if size > MAX_DOCUMENT_BYTES:
                raise RecoveryContractError('Plan declaration exceeds byte budget')
            result.append(described)
        return result
    if type(value) in (dict, types.MappingProxyType):
        if len(value) > 16384:
            raise RecoveryContractError('Plan declaration exceeds item budget')
        result, size = {}, 2
        for key, item in value.items():
            key = str(key)
            if len(key) > MAX_DOCUMENT_BYTES or key in result:
                raise RecoveryContractError('Plan declaration has an oversized or ambiguous key')
            described = describe(item, depth + 1)
            size += len(document(key)) + len(document(described)) + 1 + bool(result)
            if size > MAX_DOCUMENT_BYTES:
                raise RecoveryContractError('Plan declaration exceeds byte budget')
            result[key] = described
        return result
    if type(value) in (set, frozenset):
        # Canonicalize only unordered value identities, never Dataset rows.
        # Retain at most 16384 fixed-size hashes and one bounded descriptor.
        if len(value) > 16384:
            raise RecoveryContractError('Set identity exceeds item budget')
        parts, size = [], 0
        for item in value:
            encoded = document(describe(item, depth + 1))
            size += len(encoded)
            if size > MAX_DOCUMENT_BYTES:
                raise RecoveryContractError('Set identity exceeds byte budget')
            parts.append(hashlib.sha256(encoded).digest())
        parts.sort()
        digest = hashlib.sha256()
        for part in parts:
            digest.update(part)
        return {'collection_type': type(value).__name__, 'items': len(value),
                'sha256': digest.hexdigest()}
    # Only newly supported data-only scalar types enter this branch. Keep the
    # accepted JSON/set/enum and native model identity representations intact.
    from demiflow.execution.contracts.scalar_values import scalar_node
    try:
        scalar = scalar_node(value, max_bytes=MAX_DOCUMENT_BYTES)
    except (ValueError, OverflowError) as exc:
        raise RecoveryContractError('Unsupported scalar identity: ' + str(exc)) from exc
    if scalar is not None:
        return {'data_scalar': scalar}
    if isinstance(value, Path):
        return {"path": str(value.absolute())}
    if isinstance(value, types.ModuleType):
        return {"module": value.__name__}
    if type(value) is functools.partial:
        return {'partial': describe(value.func, depth + 1),
                'args': describe(value.args, depth + 1),
                'keywords': describe(value.keywords, depth + 1)}
    if inspect.ismethod(value):
        return {"method": value.__name__, "owner": describe(value.__self__, depth + 1)}
    if inspect.isfunction(value):
        closure = []
        for cell in value.__closure__ or ():
            try:
                item = cell.cell_contents
            except ValueError:
                item = None
            closure.append(describe(item, depth + 1))
        filename = inspect.getsourcefile(value)
        source_hash = _function_source_hash(filename)
        code = identity(code_record(value.__code__))
        return dict(module=value.__module__, name=value.__qualname__, source_hash=source_hash,
                    code=code,
                    defaults=describe(value.__defaults__, depth + 1),
                    kwdefaults=describe(value.__kwdefaults__, depth + 1), closure=closure)
    if inspect.isclass(value):
        methods = {}
        for name, method in vars(value).items():
            if inspect.isfunction(method):
                methods[name] = identity(code_record(method.__code__))
        return dict(module=value.__module__, name=value.__qualname__,
                    methods=methods)
    from demiflow.data.sources import PlanInput
    if isinstance(value, PlanInput):
        return plan_identity('input', value.source, value.plan)
    from demiflow.data.datasource import Datasource
    if isinstance(value, Datasource):
        return _datasource_identity(value, depth=depth)
    if type(value).__module__.startswith('numpy') and hasattr(value, 'dtype'):
        if getattr(value.dtype, 'hasobject', False):
            raise RecoveryContractError('Object arrays need a fixed source adapter')
        import numpy as np
        digest = hashlib.sha256()
        iterator = np.nditer(value, flags=['external_loop', 'buffered', 'zerosize_ok'],
                             order='C', buffersize=65536)
        for chunk in iterator:
            digest.update(chunk.tobytes())
        return {'array': str(value.dtype), 'shape': list(value.shape), 'sha256': digest.hexdigest()}
    if is_dataclass(value):
        # Runtime validators/observation coordinates are not semantic parameters.
        return {"type": type(value).__module__ + "." + type(value).__qualname__,
                "fields": {f.name: describe(getattr(value, f.name), depth + 1)
                           for f in _identity_fields(value)}}
    native = getattr(value, "recovery_identity", None)
    if callable(native):
        return {"native": describe(type(value), depth + 1), "declaration": native()}
    # Arrow schemas are declarations; Arrow buffers/data are never encoded here.
    if type(value).__module__.startswith("pyarrow") and type(value).__name__ == "Schema":
        return {"arrow_schema": value.serialize().to_pybytes().hex()}
    # Native CSV option objects are previously unsupported declarations. Bind
    # every native field, preserving the old identity path for all other types.
    if type(value).__module__ == "pyarrow._csv":
        import pyarrow as pa
        import pyarrow.csv as pacsv
        declarations = {
            pacsv.ReadOptions: ('use_threads', 'block_size', 'skip_rows',
                'skip_rows_after_names', 'column_names', 'autogenerate_column_names', 'encoding'),
            pacsv.ParseOptions: ('delimiter', 'quote_char', 'double_quote', 'escape_char',
                'newlines_in_values', 'ignore_empty_lines', 'invalid_row_handler'),
            pacsv.ConvertOptions: ('check_utf8', 'column_types', 'null_values',
                'true_values', 'false_values', 'decimal_point', 'timestamp_parsers',
                'strings_can_be_null', 'quoted_strings_can_be_null', 'auto_dict_encode',
                'auto_dict_max_cardinality', 'include_columns', 'include_missing_columns',
                *(('default_column_type',) if hasattr(pacsv.ConvertOptions, 'default_column_type') else ())),
        }
        names = declarations.get(type(value))
        if names is not None:
            # Fail closed if a future native library adds a data field we have
            # not included, instead of certifying an incomplete declaration.
            public = {n for n in dir(value) if not n.startswith('_')
                      and not callable(getattr(value, n))}
            if public - set(names):
                raise RecoveryContractError('Unbound native CSV option fields')
            state = {}
            for name in names:
                item = getattr(value, name)
                if name == 'column_types':
                    state[name] = {key: describe(pa.schema([('value', dtype)]), depth + 1)
                                   for key, dtype in item.items()}
                elif name == 'default_column_type' and item is not None:
                    state[name] = describe(pa.schema([('value', item)]), depth + 1)
                elif name == 'timestamp_parsers':
                    state[name] = [{'arrow_csv_timestamp_parser': 'ISO8601'}
                                   if parser is pacsv.ISO8601 else describe(parser, depth + 1)
                                   for parser in item]
                elif name == 'invalid_row_handler' and type(item) is functools.partial:
                    state[name] = {'partial': describe(item.func, depth + 1),
                        'args': describe(item.args, depth + 1),
                        'keywords': describe(item.keywords, depth + 1),
                        'attributes': describe(vars(item), depth + 1)}
                else:
                    state[name] = describe(item, depth + 1)
            return {'arrow_csv_options': type(value).__name__, 'fields': state}
    # Nested native prompts were previously unrepresentable (live runtime).
    # Reuse their guarded native facts; existing operation identities are unchanged.
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    native_identity = describe_operator(value, projection='value_identity', describe_value=describe)
    if native_identity is not None:
        return native_identity
    if callable(value):
        # C04 identity rule 1: a plain callable's config/constructor args/
        # initial_state must not disappear for lack of hooks. Instance data
        # initial values participate in semantic identity, matching the accepted
        # historical bytes; unadapted deps inside the state still fail closed.
        state = getattr(value, "__dict__", {})
        return {"actor": describe(type(value), depth + 1), "initial_state": describe(state, depth + 1)}
    import threading
    import contextvars
    if isinstance(value, contextvars.ContextVar):
        # C04 identity rule 2: a ContextVar carries a business value. Erasing it
        # to a type name would collide distinct configurations on resume.
        try:
            current = value.get()
        except LookupError:
            current = None
        return {"contextvar": value.name, "value": describe(current, depth + 1)}
    if isinstance(value, (threading.Event, threading.Barrier, threading.Condition,
                          threading.Semaphore, threading.BoundedSemaphore)) \
            or (type(value).__module__ == '_thread'
                and type(value).__qualname__ in ('lock', 'RLock')):
        # C04 identity rule 3: only synchronization primitives proven to carry no
        # business semantics get a stable, address-free, rebuildable declaration.
        # Thread / thread-local / opaque handles are NOT swallowed by type here.
        return {"runtime_resource": type(value).__module__ + "." + type(value).__qualname__}
    raise RecoveryContractError("No native semantic identity for " + type(value).__name__)

def _datasource_identity(datasource, *, depth=0):
    """The original passive source declaration, also valid inside ReadTasks.

    Configuration stays strict: capturing a live runtime or opaque handle does
    not become legal merely because its parent implements Datasource. Snapshot
    facts are the source's declared metadata, not permission to read its rows.
    """
    facts = datasource.snapshot_identity()
    document(facts)
    configuration = describe(vars(datasource), depth + 1)
    slots = {}
    for owner in type(datasource).__mro__:
        for name, descriptor in vars(owner).items():
            if not isinstance(descriptor, types.MemberDescriptorType):
                continue
            try:
                item = descriptor.__get__(datasource, type(datasource))
            except AttributeError:
                continue
            key = owner.__module__ + '.' + owner.__qualname__ + '.' + name
            slots[key] = describe(item, depth + 1)
            document(slots)
    if slots:
        configuration = {'attributes': configuration, 'slots': slots}
    return {'datasource': describe(type(datasource), depth + 1),
            'snapshot': facts, 'declaration': identity(configuration)}


def source_identity(source):
    prior = _SOURCE_WALK.get()
    stack, count = prior if prior is not None else ((), [0])
    count[0] += 1
    if id(source) in stack or len(stack) >= 32 or count[0] > 4096:
        raise RecoveryContractError('Source identity cycle or graph budget exceeded')
    token = _SOURCE_WALK.set((stack + (id(source),), count))
    try:
        return _source_identity(source)
    finally:
        _SOURCE_WALK.reset(token)

def _source_identity(source):
    from demiflow.execution.compiler_support.capabilities import validate_source_request_policy
    validate_source_request_policy(getattr(source, 'request_policy', None))
    from demiflow.data.sources import DatasourceSource, ItemsSource, KeyedSource, MaterializedSource, UnionSource
    # Composite plans bind child identities, never runtime handles/executors.
    # In particular a captured materialization is identified by its receipts,
    # not by serializing the lazy _CheckpointBlocks reader into a declaration.
    if isinstance(source, UnionSource):
        return {'union': [plan_identity('input', p.source, p.plan) for p in source.inputs]}
    if isinstance(source, KeyedSource):
        import dataclasses
        return {'keyed': {f.name: describe(getattr(source, f.name))
                          for f in dataclasses.fields(source) if f.name not in {'left', 'right'}},
                'left': plan_identity('input', source.left.source, source.left.plan),
                'right': (plan_identity('input', source.right.source, source.right.plan)
                          if source.right is not None else None)}
    if isinstance(source, ItemsSource):

        return {'literal_source': literal_source_digest(source), 'rows': len(source.items)}
    if isinstance(source, MaterializedSource):
        ref = getattr(source.handle, "recovery_reference", None)
        if ref is not None:
            return {"materialized": ref}

        return {'literal_materialization': literal_source_digest(source.handle.blocks),
                'rows': source.handle.row_count}
    if isinstance(source, DatasourceSource):
        return _datasource_identity(source.datasource)
    from demiflow.execution.sources.declarations import describe_source_program
    declaration = describe_source_program(source, describe=describe)
    return describe(source) if declaration is None else declaration


def operation_identity(operation):
    """One semantic projection for action identity and code pins.

    Newly supported stream specializations include their complete batch policy.
    Native domain JSON remains literal, including long prompt enumerations.
    Current stream options participate in current identities; historical
    carriers retain their original policy projection. Invalid native
    declarations must never fall back to describing a mutable actor.
    """
    from demiflow.data import plan as ops
    if type(operation) is ops.AggregateOp:
        methods = ("initial_state", "create_zero", "aggregate_partial", "aggregate_block",
                   "merge_states", "combine", "finalize_state", "finalize")
        return {"aggregate_node": [
            {"type": describe(type(a)), "configuration": describe(vars(a)),
             "methods": {name: describe(getattr(type(a), name)) for name in methods}}
            for a in operation.aggregates]}
    if type(operation) is ops.PredictOp:
        from demiflow.data.training import ModelSelection
        def fit_identity(decl, ancestors):
            if decl in ancestors or len(ancestors) >= 32:
                raise RecoveryContractError("training declaration cycle or excessive depth")
            parent = decl.parent
            if isinstance(parent, ModelSelection):
                parent = {"fit": fit_identity(parent.declaration, ancestors | {decl}), "step": parent.steps[0]}
            return {"inputs": {name: plan_identity("input", source, plan) for name, source, plan in decl.inputs},
                    "recipe": describe(decl.recipe), "retrain_id": decl.retrain_id, "parent": describe(parent)}
        prediction = {"fit": fit_identity(operation.fit, set()), "steps": list(operation.steps),
                               "inputs": describe(operation.inputs), "parameters": describe(operation.parameters),
                               "native_options": describe(operation.native_options),
                               "concurrency": operation.concurrency, "node_concurrency": operation.node_concurrency,
                               "concurrency_group": operation.concurrency_group,
                               "batch_semantics": operation.batch_semantics, "flush_interval": operation.flush_interval,
                               "queue_depth": operation.queue_depth, "catch": describe(operation.catch),
                               "hard_timeout": operation.hard_timeout, "request_policy": operation.request_policy}
        # The SDK owns normalization; the operator's passive facts use this
        # same descriptor. Include predicates as code, never invoke them.
        # Absence preserves the exact pre-cache action and program identity.
        cache = getattr(operation, 'cache', None)
        if cache is not None:
            prediction['cache'] = describe(cache)
        return {"prediction": prediction}
    from demiflow.execution.seal.plan_facts import operation_facts
    specialized = type(operation) in {ops.EmbeddingMapOp, ops.VectorSearchOp,
        ops.StreamGroupBatchesOp, ops.DeduplicateOp}
    try:
        fact = operation_facts(operation)
    except (RuntimeError, ValueError, TypeError):
        if specialized:
            raise
        return describe(operation)
    native = fact.get('native')
    if native is None:
        return describe(operation)
    names = ('concurrency', 'queue_depth', 'catch', 'hard_timeout', 'execution',
             'node_concurrency', 'concurrency_group')
    if specialized:
        names += ('max_batch', 'batch_size', 'batch_format', 'batch_semantics', 'flush_interval')
    # Native producers already own their canonical JSON declaration. Running it
    # through describe would hash long enums/lists and rewrite accepted history.
    # New domains must normalize their own non-JSON configuration at the producer.
    policy = {name: describe(getattr(operation, name)) for name in names if hasattr(operation, name)}
    if getattr(operation, 'request_policy', None) is not None:
        policy['request_policy'] = describe(operation.request_policy)
    if getattr(operation, 'stream_options', None) is not None:
        policy['stream_options'] = describe(operation.stream_options)
    return {'native': native, 'policy': policy}

def plan_identity(kind, source, plan, spec=None, arguments=None):
    operations = []
    for operation in plan.operations if plan is not None else ():
        # Use existing native domain facts for clients/resources, not their live
        # sockets, locks, caches or constructor object identities.
        operations.append(operation_identity(operation))
    return dict(kind=kind, source=source_identity(source) if source is not None else None,
                operations=operations, sink=describe(spec), arguments=describe(arguments))

def platform_identity():
    """Bounded source revision of the installed native execution implementation."""
    root = Path(__file__).resolve().parents[2]
    digest, count, size = hashlib.sha256(), 0, 0
    for path in sorted(root.rglob('*.py')):
        count += 1
        if count > 4096 or path.is_symlink():
            raise RecoveryContractError('Platform source inventory exceeds bounds')
        size += path.stat().st_size
        if size > 64 * 1024**2:
            raise RecoveryContractError('Platform source bytes exceed bounds')
        digest.update(str(path.relative_to(root)).encode())
        with path.open('rb') as stream:
            for chunk in iter(lambda: stream.read(65536), b''):
                digest.update(chunk)
    return digest.hexdigest()


def literal_source_digest(value, *, max_bytes=256 * 1024**2):
    if type(max_bytes) is not int or not 0 < max_bytes <= 256 * 1024**2:
        raise RecoveryContractError('Literal identity needs a bounded source byte budget')
    remaining, nodes = max_bytes, 0

    def emit(raw, sink):
        nonlocal remaining
        if len(raw) > remaining:
            raise RecoveryContractError('Literal source identity exceeds its content byte budget')
        remaining -= len(raw)
        sink.update(raw)

    def string(text, sink):
        emit(b'"', sink)
        for offset in range(0, len(text), 8192):
            # Escaping individual code-point slices is byte-identical to the
            # original ensure_ascii=False encoding of their concatenation.
            fragment = json.encoder.encode_basestring(text[offset:offset + 8192])[1:-1]
            emit(fragment.encode('utf-8'), sink)
        emit(b'"', sink)

    def visit(item, depth, sink, *, projected=False):
        nonlocal nodes
        nodes += 1
        if nodes > 1000000 or depth > 32:
            raise RecoveryContractError('Literal source identity exceeds its structural budget')
        kind = type(item)
        if kind is str:
            string(item, sink)
        elif item is None or kind in (int, float, bool):
            if kind is float and not math.isfinite(item):
                raise RecoveryContractError('Nonfinite execution metadata')
            emit(json.dumps(item, allow_nan=False, separators=(',', ':')).encode(), sink)
        elif kind in (tuple, list):
            if len(item) > (16384 if projected else 100000):
                raise RecoveryContractError('Plan declaration exceeds item budget')
            if not projected and len(item) > 1024:
                content = hashlib.sha256()
                for child in item:
                    visit(child, depth + 1, content)
                    emit(b'\n', content)
                visit({'items': len(item), 'sha256': content.hexdigest()}, depth, sink, projected=True)
                return
            emit(b'[', sink)
            for index, child in enumerate(item):
                if index:
                    emit(b',', sink)
                visit(child, depth + 1, sink, projected=projected)
            emit(b']', sink)
        elif kind in (dict, MappingProxyType):
            if len(item) > 16384:
                raise RecoveryContractError('Invalid execution metadata keys')
            # describe historically stringifies keys, with the final duplicate
            # string key winning. Preserve that projection, including sorting.
            members = {str(key): child for key, child in item.items()}
            emit(b'{', sink)
            for index, key in enumerate(sorted(members)):
                if index:
                    emit(b',', sink)
                string(key, sink)
                emit(b':', sink)
                visit(members[key], depth + 1, sink, projected=projected)
            emit(b'}', sink)
        elif not projected and is_dataclass(item):
            # The canonical wrapper has fields before type. Its wrapper is not
            # another semantic depth level in the existing describe function.
            emit(b'{"fields":{', sink)
            members = sorted(f.name for f in _identity_fields(item))
            for index, name in enumerate(members):
                if index:
                    emit(b',', sink)
                string(name, sink)
                emit(b':', sink)
                visit(getattr(item, name), depth + 1, sink)
            emit(b'},"type":', sink)
            string(kind.__module__ + '.' + kind.__qualname__, sink)
            emit(b'}', sink)
        elif not projected:

            # Typed scalar/bytes/array and declaration identities retain their
            # original authority; do not apply the list projection twice.
            visit(describe(item, depth), depth, sink, projected=True)
        else:
            raise RecoveryContractError('Execution metadata must be strict JSON')

    digest = hashlib.sha256()
    visit(value, 0, digest)
    return digest.hexdigest()
