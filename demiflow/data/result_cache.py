"""Result-only map cache with bounded cross-process local coordination."""
import asyncio
from contextlib import contextmanager
import fcntl
import hashlib
import inspect
import functools
import json
import math
from collections.abc import Mapping, Iterator
from pathlib import Path
import time
import uuid

from ..kv import SQLiteKV, encode
from demiflow.execution.compiler_support.operator_policy import callback_state_owner, callback_state_policy
from .plan import CallableSpec, normalize_bound_inputs, normalize_outputs, validate_bound_signature


_CACHE_DEFAULTS = dict(namespace='default', when=None, cache_when=None, wait_timeout_s=120.,
    max_input_bytes=8*1024**2, max_result_bytes=8*1024**2,
    max_entries=2_000_000, max_cache_bytes=8*1024**3)


def normalize_cache_configuration(value):
    """Validate a passive map cache declaration without opening storage or users."""
    if value is None:
        return None
    allowed = {'cache_dir', 'version', *_CACHE_DEFAULTS}
    if not isinstance(value, Mapping) or set(value) - allowed or not {'cache_dir', 'version'} <= set(value):
        raise TypeError('map cache requires cache_dir/version and only declared cache options')
    result = {**_CACHE_DEFAULTS, **value}
    directory, version = result['cache_dir'], result['version']
    if not isinstance(directory, (str, Path)) or not str(directory).strip() or '://' in str(directory):
        raise ValueError('map cache requires a local cache_dir')
    if type(version) is not str or not 1 <= len(version) <= 1024:
        raise ValueError('map cache requires a nonempty bounded version')
    timeout = result['wait_timeout_s']
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 3600:
        raise ValueError('Invalid cache wait_timeout_s')
    for key in ('max_input_bytes', 'max_result_bytes'):
        if type(result[key]) is not int or not 1 <= result[key] <= 64*1024**2:
            raise ValueError('Invalid cache ' + key)
    for key in ('max_entries', 'max_cache_bytes'):
        if type(result[key]) is not int or not 1 <= result[key] < 2**63:
            raise ValueError('Invalid cache ' + key)
    if result['max_cache_bytes'] < result['max_result_bytes']:
        raise ValueError('Invalid cache byte bounds')
    if type(result['namespace']) is not str or not 1 <= len(result['namespace']) <= 256:
        raise ValueError('Invalid cache namespace')
    for key in ('when', 'cache_when'):
        if result[key] is not None and not callable(result[key]):
            raise TypeError('cache ' + key + ' must be callable')
    result['cache_dir'] = str(Path(directory).expanduser().resolve())
    return result


def selected(predicate, value):
    if predicate is None:
        return True
    result = predicate(value)
    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            result.close()
        raise TypeError('cache_when must return a boolean synchronously')
    if type(result) is not bool:
        raise TypeError('cache_when must return a boolean synchronously')
    return result



def cache_state_restriction(fn, when=None, cache_when=None, *, call_args=(), call_kwargs=None, concurrency=1):
    """Inspect original callback owners and shared slots without constructing one."""
    values = dict(fn=fn, when=when, cache_when=cache_when)
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.compiler_support.operator_policy import _resident_slots
    restriction = None
    functions, mutable = set(), set()
    cells, owned_cells = {}, set()
    for name in ('fn', 'when', 'cache_when'):
        value = values[name]
        bindings_for_call = dict(call_args=call_args, call_kwargs=call_kwargs) if name == 'fn' else {}
        owner, mode, reason = callback_state_policy(value, **bindings_for_call)
        if mode == 'unsupported':
            raise RecoveryContractError('Cached callable requires snapshot_state/restore_state: ' + str(reason))
        if mode == 'auto_json' and vars(owner) and concurrency != 1:
            raise RecoveryContractError('auto_json state requires concurrency 1')
        if mode == 'nonrecoverable':
            restriction = reason
        if mode in ('none', 'function_slots_v1') and inspect.isfunction(owner) and id(value) not in functions:
            functions.add(id(value))
            for cell in owner.__closure__ or ():
                cells.setdefault(id(cell), set()).add(id(value))
            if mode == 'none':
                continue
            slots, bindings, _reason = _resident_slots(value, **bindings_for_call)
            owned_cells.update(id(binding[1]) for binding in bindings.values() if binding[0] == 'cell')
            pending = list(slots.values())
            while pending:
                item = pending.pop()
                if type(item) in (list, dict):
                    if id(item) in mutable:
                        restriction = 'Cached callbacks share mutable function state; declare one state adapter'
                    mutable.add(id(item))
                    pending.extend(item.values() if type(item) is dict else item)
    if any(len(cells[cell]) > 1 for cell in owned_cells):
        restriction = 'Cached callbacks share an owned closure cell; declare one state adapter'
    return restriction


class CacheCall:
    """Worker-owned raw result cache with the original callback state adapters.

    ``inputs`` binds row fields once, and only explicit ``output``/``outputs``
    patch the current row. Sealed program identity is required before any call.
    """
    def __init__(self, fn, directory, version, *, inputs=None, output=None, outputs=None,
                 when=None, namespace='default', cache_when=None, wait_timeout_s=120.,
                 max_input_bytes=8*1024**2, max_result_bytes=8*1024**2,
                 max_entries=2_000_000, max_cache_bytes=8*1024**3,
                 call_args=(), call_kwargs=None, runtime_contract=None):
        if not callable(fn):
            raise TypeError('map cache requires a callable')
        normalize_cache_configuration(dict(cache_dir=directory, version=version, namespace=namespace,
            when=when, cache_when=cache_when, wait_timeout_s=wait_timeout_s,
            max_input_bytes=max_input_bytes, max_result_bytes=max_result_bytes,
            max_entries=max_entries, max_cache_bytes=max_cache_bytes))
        self.call_args, self.call_kwargs = tuple(call_args), dict(call_kwargs or {})
        self.runtime_contract = runtime_contract
        from .runtime_contract import validator
        self._validation = validator(fn, runtime_contract)
        if inputs is None and (output is not None or outputs is not None):
            raise TypeError('map cache output(s) require inputs')
        if output is not None and (not isinstance(output, str) or not output or outputs is not None):
            raise TypeError('map cache requires one output or outputs')
        self.inputs = normalize_bound_inputs(inputs) if inputs is not None else None
        self.outputs = normalize_outputs(outputs)
        if self.inputs is not None:
            validate_bound_signature(CallableSpec.create(fn, fn_args=self.call_args,
                fn_kwargs=self.call_kwargs), self.inputs)
        self.fn, self.version, self.directory = fn, version, Path(directory).expanduser().resolve()
        self.output, self.when, self.cache_when = output, when, cache_when
        self.wait_timeout_s, self.max_input_bytes = wait_timeout_s, max_input_bytes
        self.store = SQLiteKV(self.directory/'results.sqlite', namespace, max_result_bytes,
                              max_entries, max_cache_bytes, missing='empty')
        self.resources = getattr(fn, 'resources', ())
        for name, default in (('label', 'map'), ('concurrency', 1), ('queue_depth', 1), ('catch', ())):
            setattr(self, name, getattr(fn, name, default))
        self.hard_timeout = getattr(fn, 'hard_timeout', None)

    def bind_checkpoint_cache(self, owner, *, snapshot_function, restore_function,
                              snapshot_instance, restore_instance, program_digest, model_identity=None):
        """Bind stable native state ownership, without changing result keys.

        A result's creator tag is only provenance. The authenticated operator
        image is the sole authority for whether this owner's state includes it.
        Other owners keep the original result-only sharing semantics.
        """
        if (type(program_digest) is not str or len(program_digest) != 64
                or any(c not in '0123456789abcdef' for c in program_digest)):
            raise ValueError('Cache requires an authenticated program digest')
        if model_identity is not None:
            if (not isinstance(model_identity, Mapping)
                    or set(model_identity) != {'manifest_digest', 'step', 'predictor_digest'}
                    or type(model_identity['step']) is not int or not 1 <= model_identity['step'] < 2**63
                    or any(type(model_identity[key]) is not str or len(model_identity[key]) != 64
                        or any(c not in '0123456789abcdef' for c in model_identity[key])
                        for key in ('manifest_digest', 'predictor_digest'))):
                raise ValueError('Cache model identity requires fixed manifest, step and predictor digests')
            # Keep an immutable closed projection. Runtime paths, assignment
            # epochs and mutable caller dictionaries cannot change a cache key.
            model_identity = ('fixed-model-v1', model_identity['manifest_digest'],
                              model_identity['step'], model_identity['predictor_digest'])
        identity = (program_digest, model_identity)
        if hasattr(self, '_program_identity') and self._program_identity != identity:
            raise ValueError('Cached callable program identity differs')
        self._program_identity = identity
        self._snapshot_function, self._restore_function = snapshot_function, restore_function
        self._snapshot_instance, self._restore_instance = snapshot_instance, restore_instance
        if (self.validate_runtime_state() is not None
                or not any(self._policy(name)[1] not in ('none', 'nonrecoverable')
                           for name in ('fn', 'when', 'cache_when'))):
            return
        if hasattr(self, '_cache_owner'):
            if self._cache_owner != owner:
                raise ValueError('Cached callable state ownership differs')
            return
        self._cache_owner = owner
        self._cache_incarnation = uuid.uuid4().hex
        self._cache_generation = 1
        self._cache_restored_generation = 0

    def _bindings(self, name):
        return dict(call_args=self.call_args, call_kwargs=self.call_kwargs) if name == 'fn' else {}

    def _policy(self, name):
        return callback_state_policy(getattr(self, name), **self._bindings(name))

    def _check_generation(self):
        if type(self._cache_generation) is not int or not 1 <= self._cache_generation < 2**63 - 1:
            from ..execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('BUDGET_EXCEEDED', 'Cache generation is exhausted')

    def _cache_origin(self, result, *, replayable=True):
        self._check_generation()
        return json.dumps({'owner': self._cache_owner, 'generation': self._cache_generation,
                           'incarnation': self._cache_incarnation, 'replayable': replayable,
                           'result_sha256': hashlib.sha256(encode(result, self.store.max_value_bytes)).hexdigest()},
                          separators=(',', ':'))

    def _requires_state_replay(self, origin, result):
        if origin is None:
            return False  # Historical result-only entries remain readable.
        from ..execution.contracts.dataflow_errors import DataflowError
        try:
            value = json.loads(origin)
            valid = (type(value) is dict and set(value) == {'owner', 'generation', 'incarnation', 'replayable', 'result_sha256'}
                     and type(value['owner']) is str and len(value['owner']) == 64
                     and all(c in '0123456789abcdef' for c in value['owner'])
                     and type(value['incarnation']) is str and len(value['incarnation']) == 32
                     and all(c in '0123456789abcdef' for c in value['incarnation'])
                     and type(value['generation']) is int and 1 <= value['generation'] < 2**63
                     and type(value['replayable']) is bool
                     and value['result_sha256'] == hashlib.sha256(encode(result, self.store.max_value_bytes)).hexdigest())
        except (ValueError, TypeError):
            valid = False
        if not valid:
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid cache creator provenance')
        replay = (value['owner'] == self._cache_owner
                  and value['incarnation'] != self._cache_incarnation
                  and value['generation'] > self._cache_restored_generation)
        if replay and not value['replayable']:
            raise DataflowError('INCOMPATIBLE_HISTORY',
                'Cache replacement discarded the rejected predicate input needed for state replay')
        return replay

    async def _hook(self, name):
        owner = callback_state_owner(self.fn)
        from demiflow.execution.compiler_support.operator_policy import operator_lifecycle_facts
        if not operator_lifecycle_facts(owner)['hooks'].get(name):
            return
        hook = getattr(owner, name, None)
        if hook is not None:
            result = hook()
            if inspect.isawaitable(result):
                await result

    async def astart(self):
        owner = callback_state_owner(self.fn)
        from demiflow.execution.compiler_support.operator_policy import operator_lifecycle_facts
        await self._hook('astart' if operator_lifecycle_facts(owner)['hooks']['astart'] else 'start')

    async def astop(self):
        await self._hook('astop')

    async def aclose(self):
        owner = callback_state_owner(self.fn)
        from demiflow.execution.compiler_support.operator_policy import operator_lifecycle_facts
        await self._hook('aclose' if operator_lifecycle_facts(owner)['hooks']['aclose'] else 'close')

    def validate_runtime_state(self, concurrency=1):
        return cache_state_restriction(self.fn, self.when, self.cache_when,
            call_args=self.call_args, call_kwargs=self.call_kwargs, concurrency=concurrency)

    async def snapshot_state(self):
        result = {}
        restriction = self.validate_runtime_state()
        if restriction is not None:
            return {'fn': {'mode': 'nonrecoverable', 'reason': restriction},
                    'when': None, 'cache_when': None}
        for name in ('fn', 'when', 'cache_when'):
            value = getattr(self, name)
            owner, mode, reason = self._policy(name)
            if mode == 'none':
                result[name] = None
            elif mode == 'function_slots_v1':
                result[name] = self._snapshot_function(value, max_bytes=self.max_input_bytes, **self._bindings(name))
            elif mode == 'nonrecoverable':
                result[name] = {'mode': mode, 'reason': reason}
            elif mode == 'hooks':
                state = owner.snapshot_state()
                if inspect.isawaitable(state):
                    state = await state
                result[name] = {'mode': 'hooks', 'value': state}
            elif mode == 'auto_json':
                result[name] = {'mode': 'auto_json', 'value': self._snapshot_instance(owner,
                    max_bytes=self.max_input_bytes)}
        if hasattr(self, '_cache_owner'):
            self._check_generation()
            result['cache_frontier'] = {'owner': self._cache_owner,
                                        'generation': self._cache_generation}
            # All callbacks have drained at the native cut. Work admitted while
            # that cut publishes belongs to the next generation even before ACK.
            self._cache_generation += 1
        return result

    async def restore_state(self, state):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        from ..execution.contracts.dataflow_errors import DataflowError
        if set(state) - {'cache_frontier'} != {'fn', 'when', 'cache_when'}:
            raise RecoveryContractError('Cached callable state ownership differs')
        for name in ('fn', 'when', 'cache_when'):
            _owner, mode, reason = self._policy(name)
            image = state[name]
            if mode == 'nonrecoverable' or isinstance(image, dict) and image.get('mode') == 'nonrecoverable':
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Cached callable is attempt_only: ' + str(reason or image['reason']))
            if (image is None and mode != 'none'
                    or image is not None and (type(image) is not dict or image.get('mode') != mode)):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Cached callable state adapter differs')
        frontier = state.get('cache_frontier')
        if hasattr(self, '_cache_owner'):
            if frontier is None:
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Stateful cache history has no authenticated cache frontier')
            if (type(frontier) is not dict or set(frontier) != {'owner', 'generation'}
                    or frontier['owner'] != self._cache_owner
                    or type(frontier['generation']) is not int
                    or not 1 <= frontier['generation'] < 2**63 - 1):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Cached callable frontier differs')
            self._cache_restored_generation = frontier['generation']
            self._cache_generation = frontier['generation'] + 1
        elif frontier is not None:
            raise RecoveryContractError('Cached callable state ownership differs')
        for name in ('fn', 'when', 'cache_when'):
            image = state[name]
            if image is None:
                continue
            value = getattr(self, name)
            owner = callback_state_owner(value)
            if image['mode'] == 'function_slots_v1':
                self._restore_function(value, image, max_bytes=self.max_input_bytes, **self._bindings(name))
            elif image['mode'] == 'auto_json':
                self._restore_instance(owner, image['value'], max_bytes=self.max_input_bytes)
            elif image['mode'] == 'hooks':
                restored = owner.restore_state(image['value'])
                if inspect.isawaitable(restored):
                    await restored
            else:
                raise RecoveryContractError('Unknown cached callable state mode')

    def prepare(self, row):
        if not hasattr(self, '_program_identity'):
            from ..execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('FENCED', 'Cache has no authenticated program identity')
        if not isinstance(row, Mapping):
            raise TypeError('map cache requires a mapping input row')
        value = row if self.inputs is None else {arg: row[field] for arg, field in self.inputs.items()}
        args, kwargs = ((value, *self.call_args), self.call_kwargs) if self.inputs is None else (
            self.call_args, {**value, **self.call_kwargs})
        if self._validation is not None:
            self._validation.inputs(args, kwargs)
        identity = {'domain': 'map-result-cache-v2', 'version': self.version,
                    'namespace': self.store.namespace, 'program_digest': self._program_identity[0],
                    'model_identity': self._program_identity[1], 'input': value,
                    'call_args': list(self.call_args), 'call_kwargs': self.call_kwargs}
        config = getattr(self.fn, 'cache_identity', None)
        if config is not None:
            identity['config'] = config
        payload = encode(identity, self.max_input_bytes)
        return value, hashlib.sha256(payload).hexdigest()

    def attach(self, row, result):
        if self._validation is not None:
            result = self._validation.output(result)
        if self.output is not None:
            return {**row, self.output: result}
        if not isinstance(result, Mapping):
            raise TypeError('map cache without output requires a mapping result')
        if self.outputs is not None:
            return {**row, **{field: result[key] for key, field in self.outputs.items()}}
        return dict(result)

    def call(self, value):
        if self.inputs is None:
            return self.fn(value, *self.call_args, **self.call_kwargs)
        return self.fn(*self.call_args, **{**value, **self.call_kwargs})

    @contextmanager
    def lock(self, key):
        if self.directory.exists() and not (self.directory/'results.sqlite').exists():
            if any((self.directory/f'{number:02x}').is_dir() for number in range(256)):
                raise ValueError('Legacy map_cached layout requires an explicit cache migration or a new cache_dir')
        directory = self.directory/'locks'
        directory.mkdir(parents=True, exist_ok=True)
        # Fixed 4096 inodes. Collisions serialize calls but never mix results.
        with (directory/key[:3]).open('a+b') as handle:
            yield handle

    def cached(self, key):
        result = self.store.get(key, _with_origin=True)
        if result['hit'] and hasattr(self, '_cache_owner') and self._requires_state_replay(result.get('origin'), result['value']):
            return {'hit': False, 'value': result['value'], 'state_replay': True}
        if result['hit'] and selected(self.cache_when, result['value']):
            return result
        if result['hit'] and result.get('origin') is not None:
            # Refuse before invoking the business callable: replacing another
            # owner's evidence would make that owner's later resume unsafe.
            origin = json.loads(result['origin'])
            if type(origin) is not dict or origin.get('owner') != getattr(self, '_cache_owner', None):
                from ..execution.contracts.dataflow_errors import DataflowError
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Replacing another state owner cache result requires a new version or namespace')
        return {'hit': False, 'value': None, 'rejected_hit': result['hit']}

    def save(self, key, result, prior):
        admitted = selected(self.cache_when, result)
        replay = prior.get('state_replay', False)
        if replay:
            from ..execution.contracts.dataflow_errors import DataflowError
            if not admitted or encode(result, self.store.max_value_bytes) != encode(prior['value'], self.store.max_value_bytes):
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'State replay differs from the completed shared cache result')
        if admitted:
            origin = self._cache_origin(result, replayable=not prior.get('rejected_hit', False)) if hasattr(self, '_cache_owner') else None
            self.store.put_many([(key, result)], _origin=origin, _origin_only=replay)

class CachedSyncMap(CacheCall):
    def __init__(self, fn, *args, **kwargs):
        if inspect.iscoroutinefunction(fn) or inspect.iscoroutinefunction(getattr(fn, '__call__', None)):
            raise TypeError('synchronous map_cached rejects async callables')
        super().__init__(fn, *args, **kwargs)

    def __call__(self, row):
        if not selected(self.when, row):
            return row
        value, key = self.prepare(row)
        with self.lock(key) as handle:
            deadline = time.monotonic() + self.wait_timeout_s
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError('map cache lock wait exceeded')
                    time.sleep(.02)
            cached = self.cached(key)
            if cached['hit']:
                return self.attach(row, cached['value'])
            result = self.call(value)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise TypeError('synchronous map_cached rejects async callables')
            projected = self.attach(row, result)
            self.save(key, result, cached)
            return projected


class CachedMap(CacheCall):
    async def _io(self, fn, *args):
        task = asyncio.create_task(asyncio.to_thread(fn, *args))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError as cancelled:
            # Repeated cancellation must not release the enclosing cache lock
            # while the original thread still reads or commits its result.
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue
                except BaseException:
                    break
            if not task.cancelled():
                task.exception()
            raise cancelled

    async def __call__(self, row):
        if not selected(self.when, row):
            return row
        value, key = self.prepare(row)
        with self.lock(key) as handle:
            deadline = time.monotonic() + self.wait_timeout_s
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError('map cache lock wait exceeded')
                    await asyncio.sleep(.02)
            cached = await self._io(self.cached, key)
            if cached['hit']:
                return self.attach(row, cached['value'])
            result = self.call(value)
            if inspect.isawaitable(result):
                result = await result
            projected = self.attach(row, result)
            await self._io(self.save, key, result, cached)
            return projected


def cache_constructor_options(actor):
    options = {name: getattr(actor, name) for name in ('inputs', 'output', 'outputs',
        'when', 'cache_when', 'wait_timeout_s', 'max_input_bytes')}
    options.update(namespace=actor.store.namespace, max_result_bytes=actor.store.max_value_bytes,
                   max_entries=actor.store.max_entries, max_cache_bytes=actor.store.max_bytes)
    return options


class _FixedBatchChunks:
    def __init__(self, chunks):
        self.chunks = tuple(chunks)

    def __iter__(self):
        # Raw-result predicates may traverse the original lazy batch result;
        # their inspection must not consume the later business projection.
        return iter(self.chunks)


class CachedFixedBatch(CachedMap):
    """One cache entry for the original ordered predictor batch, including tails.

    The predictor is constructed once before this adapter. Its raw complete
    result is cached before the kernel's existing output projection. Never
    split a batch into misses or run preparation/attachment on individual rows.
    """
    def __init__(self, fn, directory, version, *, batch_format, parameters, inputs,
                 expected_rows, output_schema, **options):
        super().__init__(fn, directory, version, **options)
        self.batch_format = batch_format
        self.prediction_parameters = parameters
        self.prediction_inputs = inputs
        self.expected_rows = expected_rows
        self.prediction_output_schema = output_schema
        from contextvars import ContextVar
        self._input_holding = ContextVar('fixed_cache_input_holding', default=0)
        self._window = None

    def bind_runtime_window(self, bounds, resident_bytes):
        """Borrow the current work's original codec admission, never a grant."""
        self._window = bounds, resident_bytes

    def _admit(self, size):
        if self._window is not None:
            from demiflow.execution.contracts.record_codec import admit_workspace
            bounds, resident = self._window
            admit_workspace(size, bounds, resident_bytes=resident, retained=self._input_holding.get())

    def _holding(self, value, maximum):
        from demiflow.execution.contracts.record_codec import payload_memory_shape
        import pyarrow as pa
        if type(value) is _FixedBatchChunks:
            return value.chunks.__sizeof__() + sum(self._holding(chunk, maximum) for chunk in value.chunks)
        if isinstance(value, (pa.Table, pa.RecordBatch)):
            return value.get_total_buffer_size() + value.schema.__sizeof__()
        if hasattr(value, 'iloc'):
            return int(value.memory_usage(index=True, deep=True).sum())
        return payload_memory_shape({'value': value}, maximum)[1]

    def _pack(self, value, maximum):
        token = self._input_holding.set(self._input_holding.get() + self._holding(value, maximum))
        try:
            return self._pack_value(value, maximum)
        finally:
            self._input_holding.reset(token)

    def _pack_value(self, value, maximum):
        """Use original typed row/Arrow formats; SQLite holds only bounded JSON."""
        from demiflow.execution.contracts.record_codec import dumps_row
        import base64
        import pyarrow as pa
        if type(value) is _FixedBatchChunks:
            from demiflow.execution.contracts.record_codec import json_copy_workspace
            packed = []
            total = len(encode({'kind': 'batches', 'body': []}, maximum))
            # Charge each encoded chunk once. Re-measuring the retained
            # prefix for every chunk makes a valid small-chunk result quadratic.
            packed_holding = 0
            for chunk in value.chunks:
                token = self._input_holding.set(self._input_holding.get() + packed.__sizeof__() + packed_holding)
                try:
                    item = self._pack(chunk, maximum)
                    total += len(encode(item, maximum)) + bool(packed)
                    if total > maximum:
                        raise ValueError('Fixed batch cache exceeds its original byte bound')
                    packed_holding += json_copy_workspace(item)
                    packed.append(item)
                finally:
                    self._input_holding.reset(token)
            payload = {'kind': 'batches', 'body': packed}
        elif isinstance(value, (pa.Table, pa.RecordBatch)) or hasattr(value, 'iloc'):
            pandas = hasattr(value, 'iloc')
            holding = self._holding(value, maximum)
            # Pandas-to-Arrow can retain both original and converted columns.
            # Measure each closed row's conversion grammar before that copy.
            if pandas:
                from demiflow.operators.arrow_batches import batch_to_rows
                from demiflow.execution.contracts.record_codec import payload_memory_shape
                converted = 0
                for row in batch_to_rows(value, 'pandas'):
                    size, native, tree = payload_memory_shape(row, maximum)
                    converted += size + native + tree
                    self._admit(holding + converted)
            else:
                converted = 0
            self._admit(holding + converted)
            table = pa.Table.from_pandas(value, preserve_index=True) if pandas else (
                pa.Table.from_batches([value]) if isinstance(value, pa.RecordBatch) else value)
            # Measure IPC bytes before allocating the retained serialized copy.
            def write(sink):
                with pa.ipc.new_stream(sink, table.schema) as writer:
                    writer.write_table(table)
            counter = pa.MockOutputStream()
            write(counter)
            size = counter.size()
            if 4 * ((size + 2) // 3) + 128 > maximum:
                raise ValueError('Fixed batch cache exceeds its original byte bound')
            # IPC buffer, base64 bytes/string and the final JSON text/bytes
            # coexist with the original and converted native columns.
            encoded = 4 * ((size + 2) // 3) + 128
            self._admit(holding + converted + size + 4 * encoded)
            stream = pa.BufferOutputStream()
            write(stream)
            payload = {'kind': 'pandas' if pandas else 'arrow_batch' if isinstance(value, pa.RecordBatch) else 'arrow',
                       'body': base64.b64encode(stream.getvalue()).decode('ascii')}
        else:
            from demiflow.execution.contracts.record_codec import payload_memory_shape
            size, native, tree = payload_memory_shape({'value': value}, maximum)
            self._admit(native + tree + 4 * size)
            payload = {'kind': 'record', 'body': dumps_row({'value': value}, max_bytes=maximum).decode('utf-8')}
        from demiflow.execution.contracts.record_codec import json_copy_workspace
        self._admit(json_copy_workspace(payload))
        encode(payload, maximum)
        return payload

    def _unpack(self, payload):
        from demiflow.execution.contracts.record_codec import json_copy_workspace
        token = self._input_holding.set(self._input_holding.get() + json_copy_workspace(payload))
        try:
            return self._unpack_value(payload)
        finally:
            self._input_holding.reset(token)

    def _unpack_value(self, payload):
        from demiflow.execution.contracts.record_codec import loads_row
        from demiflow.execution.contracts.record_codec import json_copy_workspace, frozen_payload_memory_bound
        self._admit(json_copy_workspace(payload))
        if (type(payload) is not dict or set(payload) != {'kind', 'body'}
                or payload['kind'] not in {'batches', 'record', 'pandas', 'arrow_batch', 'arrow'}):
            raise ValueError('Invalid fixed batch cache encoding')
        if payload['kind'] == 'batches':
            if (type(payload['body']) is not list or len(payload['body']) > self.store.max_value_bytes
                    or any(type(chunk) is not dict or chunk.get('kind') == 'batches' for chunk in payload['body'])):
                raise ValueError('Invalid fixed batch cache chunks')
            restored = []
            held = 0
            for chunk in payload['body']:
                token = self._input_holding.set(self._input_holding.get() + held)
                try:
                    value = self._unpack(chunk)
                    held += self._holding(value, self.store.max_value_bytes)
                    self._admit(held)
                    restored.append(value)
                finally:
                    self._input_holding.reset(token)
            return _FixedBatchChunks(restored)
        if type(payload['body']) is not str:
            raise ValueError('Invalid fixed batch cache payload')
        native, tree = frozen_payload_memory_bound(len(payload['body']))
        self._admit(native + tree + 4 * len(payload['body']))
        if payload['kind'] == 'record':
            return loads_row(payload['body'].encode('utf-8'))['value']
        import base64
        import pyarrow as pa
        with pa.ipc.open_stream(base64.b64decode(payload['body'], validate=True)) as reader:
            table = reader.read_all()
        if payload['kind'] == 'pandas':
            return table.to_pandas()
        if payload['kind'] == 'arrow_batch':
            return pa.RecordBatch.from_arrays(
                [column.combine_chunks() for column in table.columns], schema=table.schema)
        if payload['kind'] != 'arrow':
            raise ValueError('Unknown fixed batch cache encoding')
        return table

    def prepare(self, batch):
        if not hasattr(self, '_program_identity') or self._program_identity[1] is None:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('FENCED', 'Fixed batch cache lacks the original model binding')
        packed = self._pack(batch, self.max_input_bytes)
        identity = {'domain': 'fixed-batch-raw-cache-v1', 'version': self.version,
            'namespace': self.store.namespace, 'program_digest': self._program_identity[0],
            'model_identity': self._program_identity[1], 'parameters': self.prediction_parameters,
            'inputs': self.prediction_inputs, 'batch_format': self.batch_format, 'input': packed}
        return batch, hashlib.sha256(encode(identity, self.max_input_bytes)).hexdigest()

    def attach(self, batch, result):
        return iter(result.chunks) if type(result) is _FixedBatchChunks else result

    def cached(self, key):
        cached = self.store.get(key, _with_origin=True)
        if not cached['hit']:
            return cached
        packed = cached['value']
        result = self._unpack(packed)
        if hasattr(self, '_cache_owner') and self._requires_state_replay(cached.get('origin'), packed):
            return {'hit': False, 'value': result, 'packed': packed, 'state_replay': True}
        if selected(self.cache_when, result):
            return {**cached, 'value': result}
        if cached.get('origin') is not None:
            origin = json.loads(cached['origin'])
            if origin.get('owner') != getattr(self, '_cache_owner', None):
                from demiflow.execution.contracts.dataflow_errors import DataflowError
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Cannot replace another cache state owner')
        return {'hit': False, 'value': None, 'rejected_hit': True}

    def save(self, key, result, prior):
        packed = self._pack(result, self.store.max_value_bytes)
        admitted = selected(self.cache_when, result)
        replay = prior.get('state_replay', False)
        if replay and (not admitted or packed != prior['packed']):
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Fixed batch state replay differs from original result')
        if admitted:
            origin = self._cache_origin(packed, replayable=not prior.get('rejected_hit', False)) if hasattr(self, '_cache_owner') else None
            self.store.put_many([(key, packed)], _origin=origin, _origin_only=replay)

    async def __call__(self, batch):
        token = self._input_holding.set(self._holding(batch, self.max_input_bytes))
        try:
            return await self._call_fixed(batch)
        finally:
            self._input_holding.reset(token)

    async def _call_fixed(self, batch):
        # Validate complete output before saving: a rejected cardinality/schema
        # is an unconfirmed failure and must not become a future cache hit.
        from demiflow.operators.arrow_batches import (batch_to_rows, validate_prediction_row_schema,
            prediction_output_schema, validate_prediction_row)
        from demiflow.data.training_schema import PREDICTION_ROW_ID
        import sys
        prediction_ids = []
        identity_holding = 128
        keyed = False
        def count_rows(value, *, output=False, start=0):
            nonlocal identity_holding
            count = 0
            native_schema = False
            def schema(value):
                nonlocal native_schema
                native_schema = value is not None
                if output and native_schema:
                    prediction_output_schema(value, self.prediction_output_schema, keyed=keyed)
            iterator = batch_to_rows(value, self.batch_format, on_schema=schema)
            try:
                for row in iterator:
                    count += 1
                    if count > self.expected_rows:
                        raise ValueError('Fixed batch exceeds its original membership')
                    if output:
                        if keyed:
                            # batch_to_rows returns fresh row mappings. Consume
                            # only their correlation column, never the raw cache
                            # value that the original kernel still validates.
                            validate_prediction_row(row, start + count - 1, len(prediction_ids),
                                                    identities=prediction_ids)
                        if not native_schema:
                            validate_prediction_row_schema(row, self.prediction_output_schema)
                    else:
                        identity = row.get(PREDICTION_ROW_ID)
                        identity_holding += 16 + sys.getsizeof(identity)
                        self._admit(identity_holding)
                        prediction_ids.append(identity)
            finally:
                iterator.close()
            return count
        if not selected(self.when, batch):
            return batch
        count = count_rows(batch)
        if not count:
            raise ValueError('Fixed batch cache requires a nonempty original batch')
        keyed = any(value is not None for value in prediction_ids)
        if keyed and any(type(value) is not str or not 0 < len(value) <= 128 for value in prediction_ids):
            raise ValueError('Fixed batch cache has incomplete original prediction identities')
        self._input_holding.set(self._input_holding.get() + identity_holding)
        value, key = self.prepare(batch)
        with self.lock(key) as handle:
            deadline = time.monotonic() + self.wait_timeout_s
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError('fixed batch cache lock wait exceeded')
                    await asyncio.sleep(.02)
            cached = await self._io(self.cached, key)
            if cached['hit']:
                raw = cached['value']
                if count_rows(iter(raw.chunks) if type(raw) is _FixedBatchChunks else raw, output=True) != count:
                    raise ValueError('Fixed batch cache changes its original cardinality')
                return self.attach(batch, cached['value'])
            if cached.get('state_replay'):
                # The prior raw value and authenticated encoded frontier stay
                # alive while replay executes. Admit them beside the new result.
                from demiflow.execution.contracts.record_codec import json_copy_workspace
                retained = self._holding(cached['value'], self.store.max_value_bytes) + json_copy_workspace(cached['packed'])
                self._admit(retained)
                self._input_holding.set(self._input_holding.get() + retained)
            result = self.call(value)
            if inspect.isawaitable(result):
                result = await result
            if isinstance(result, Iterator):
                # Exhaust once under the original row scope. Keep each raw
                # batch and its schema; a row-list reconstruction would erase
                # Arrow/pandas types and change attachment after a cache hit.
                chunks, seen, held = [], 0, 0
                encoded_bytes = len(encode({'kind': 'batches', 'body': []}, self.store.max_value_bytes))
                iterator = result
                try:
                    for chunk in iterator:
                        if self.batch_format == 'rows':
                            # The original rows iterator yields rows, whereas
                            # native formats yield batches. Keep that public
                            # distinction through both cache miss and hit.
                            size = count_rows([chunk], output=True, start=seen)
                        else:
                            size = count_rows(chunk, output=True, start=seen)
                        if seen + size > count:
                            raise ValueError('Fixed batch result changes its original cardinality')
                        seen += size
                        token = self._input_holding.set(self._input_holding.get() + held)
                        try:
                            packed = self._pack(chunk, self.store.max_value_bytes)
                            encoded_bytes += len(encode(packed, self.store.max_value_bytes)) + bool(chunks)
                            if encoded_bytes > self.store.max_value_bytes:
                                raise ValueError('Fixed batch cache exceeds its original byte bound')
                            del packed
                            held += self._holding(chunk, self.store.max_value_bytes)
                            self._admit(held)
                            chunks.append(chunk)
                        finally:
                            self._input_holding.reset(token)
                finally:
                    close = getattr(iterator, 'close', None)
                    if close is not None:
                        close()
                result = chunks if self.batch_format == 'rows' else _FixedBatchChunks(chunks)
            if count_rows(iter(result.chunks) if type(result) is _FixedBatchChunks else result, output=True) != count:
                raise ValueError('Fixed batch result changes its original cardinality')
            projected = self.attach(batch, result)
            await self._io(self.save, key, result, cached)
            return projected
