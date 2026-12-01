"""Result-only map cache with bounded cross-process local coordination."""
import asyncio
from contextlib import contextmanager
import fcntl
import hashlib
import inspect
import functools
import json
import math
from collections.abc import Mapping
from pathlib import Path
import time
import uuid

from ..kv import SQLiteKV, encode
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


def _state_owner(value):
    while isinstance(value, functools.partial):
        if vars(value):
            raise TypeError('Cached partial with mutable wrapper attributes needs an explicit adapter')
        value = value.func
    return value.__self__ if inspect.ismethod(value) else value


def _state_policy(value, *, call_args=(), call_kwargs=None):
    """Retain function bindings at the existing native function-state boundary."""
    from demiflow.execution.compiler_support.operator_policy import classify_operator_state
    from demiflow.execution.compiler_support.operator_policy import function_residency_kind
    from demiflow.execution.compiler_support.operator_policy import _resident_slots
    owner = _state_owner(value)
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
    while isinstance(partial, functools.partial):
        if function_residency_kind(lambda: None, call_args=partial.args,
                                   call_kwargs=partial.keywords) != 'none':
            return owner, 'nonrecoverable', 'Cached partial actor has unadapted bound argument state'
        partial = partial.func
    if function_residency_kind(lambda: None, call_args=call_args, call_kwargs=call_kwargs) != 'none':
        return owner, 'nonrecoverable', 'Cached actor hooks do not own mutable call arguments'
    return owner, policy.mode, policy.reason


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
        owner, mode, reason = _state_policy(value, **bindings_for_call)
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
            # Managed models get an explicit closed identity in their adapter;
            # unproven arbitrary service dictionaries never authorize cache reuse.
            raise ValueError('Managed model result caching requires a proven model identity adapter')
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
        return _state_policy(getattr(self, name), **self._bindings(name))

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
        hook = getattr(_state_owner(self.fn), name, None)
        if hook is not None:
            result = hook()
            if inspect.isawaitable(result):
                await result

    async def astart(self):
        await self._hook('astart')

    async def astop(self):
        await self._hook('astop')

    async def aclose(self):
        await self._hook('aclose')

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
            owner = _state_owner(value)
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

    def error(self, key, error):
        # One last error per lock shard, not an unbounded exception history.
        path = self.directory/(key[:3]+'.error.json')
        payload = json.dumps({'type': type(error).__name__, 'error': str(error)[:2048]})
        try:
            path.write_text(payload)
        except OSError as exc:
            error.add_note('Cache error diagnostic could not be written: '+type(exc).__name__)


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
            try:
                result = self.call(value)
                if inspect.isawaitable(result):
                    if inspect.iscoroutine(result):
                        result.close()
                    raise TypeError('synchronous map_cached rejects async callables')
                projected = self.attach(row, result)
                self.save(key, result, cached)
                return projected
            except Exception as exc:
                if not cached.get('state_replay'):
                    self.error(key, exc)
                raise


class CachedMap(CacheCall):
    async def _io(self, fn, *args):
        task = asyncio.create_task(asyncio.to_thread(fn, *args))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await asyncio.gather(task, return_exceptions=True)
            raise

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
            try:
                result = self.call(value)
                if inspect.isawaitable(result):
                    result = await result
                projected = self.attach(row, result)
                await self._io(self.save, key, result, cached)
                return projected
            except Exception as exc:
                if not cached.get('state_replay'):
                    await self._io(self.error, key, exc)
                raise


def cache_constructor_options(actor):
    options = {name: getattr(actor, name) for name in ('inputs', 'output', 'outputs',
        'when', 'cache_when', 'wait_timeout_s', 'max_input_bytes',
        'call_args', 'call_kwargs', 'runtime_contract')}
    options.update(namespace=actor.store.namespace, max_result_bytes=actor.store.max_value_bytes,
                   max_entries=actor.store.max_entries, max_cache_bytes=actor.store.max_bytes)
    return options
