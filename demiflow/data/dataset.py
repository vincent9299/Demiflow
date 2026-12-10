"""Lazy, backend-neutral Dataset API for DemiFlow's unified dataflow runtime.

Local and Ray Core share execution semantics. Standard row map/filter APIs
coexist with the first-class field-bound map extension.
"""

from __future__ import annotations

from pathlib import Path
from copy import deepcopy
from ..operator_llm.model import PromptPack
from ..operator_llm.declaration import PromptCallSpec
from ..operator_llm.parser import load_prompt_pack

from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

from .aggregate import AggregateFnV2
from .flow_contract import flow_api as _flow_api
from ..collect.fetch_flow import declare_fetch_api as _fetch_api
from .training import analyze_fit as _analyze_fit, ModelSelection
from . import flow_grouping as _flow_grouping
from ..embeddings import authoring as _embedding_authoring
from ..operator_llm.flow_contract import normalize_prompt as _normalize_prompt, prompt_resources as _prompt_resources, analyze_prompt as _analyze_prompt
from ..operators.lookup_contract import normalize_lookup as _normalize_lookup, lookup_resources as _lookup_resources, analyze_lookup as _analyze_lookup
from ..lance.flow_contract import normalize_vector_search as _normalize_vector_search, vector_search_resources as _vector_search_resources, analyze_vector_search as _analyze_vector_search
from .datasink import Datasink
from .plan import (
    AggregateOp,
    BoundMapOp,
    CallableSpec,
    DropColumnsOp,
    FilterOp,
    FlatMapOp,
    LimitOp,
    LogicalPlan,
    MapOp,
    MapStreamOptions,
    MapBatchesOp,
    RandomSampleOp,
    RandomShuffleOp,
    RandomizeBlockOrderOp,
    RepartitionOp,
    RenameColumnsOp,
    SelectColumnsOp,
    SortOp,
    normalize_bound_inputs,
    normalize_outputs,
    validate_bound_signature,
    is_stream_operation,
)
from .sources import LanceSource, MaterializedSource, RangeSource, SourcePlan
from .native_options import parse_native_options
from . import execution_contract as _actions
from .execution_contract import normalize_batch_format as _batch_format


def _columns(value: str | Sequence[str], label: str) -> tuple[str, ...]:
    columns = (value,) if isinstance(value, str) else tuple(value)
    if not columns or any(
        not isinstance(column, str) or not column for column in columns
    ):
        raise ValueError(f"{label} requires non-empty column names")
    if len(columns) != len(set(columns)):
        raise ValueError(f"{label} columns must be unique")
    return columns


def _optional_seed(value: Optional[int], label: str) -> Optional[int]:
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, int)
    ):
        raise TypeError(f"{label} seed must be an integer or None")
    return value


class Dataset:
    """A lazy source and immutable transformation plan.

    Source and transform methods build a plan; terminal actions such as
    ``take``, ``take_all``, ``iter_rows``, ``iter_batches``, ``materialize``, and ``run`` execute
    it. Multiple actions on the same non-materialized Dataset may execute the
    full upstream plan repeatedly, including external reads, Python callables,
    and Operator LLM requests. Use ``materialize()`` when computed rows must be
    reused by more than one action.

    Keep row-level processing and detail writes in Dataset plans. Use Driver
    collection only for genuinely bounded inspection or aggregation; do not
    collect rows and recreate them with ``ctx.data.from_items`` solely to write
    the same detail rows. Distributed execution has no stable global row order
    without an explicit supported sort.
    """

    def __init__(
        self, source: SourcePlan, plan: LogicalPlan, executor: _actions.ExecutionPort,
        stages: tuple = (),
    ) -> None:
        self._source = source
        self._plan = plan
        self._executor = executor
        # map_stage 挂载的规范算子实例（run_stream 退出期收尾 aclose 用；
        # 惰性路径不带 stages，终结动作收尾为空操作）
        self._stages = tuple(stages)

    def __getattr__(self, name):
        if name == 'collect_summary':
            raise AttributeError(
                'Dataset.collect_summary was retired. Collect a bounded aggregate with '
                'dataset.take_all(max_rows=..., max_bytes=...); both limits are required '
                'and exceeding either raises instead of truncating the result.')
        if name == 'take_batch':
            raise AttributeError(
                "Dataset.take_batch was retired. Use dataset.take(n, format='pyarrow') "
                "or format='pandas' to collect at most n rows.")
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")

    def _replace_plan(self, source: SourcePlan, plan: LogicalPlan) -> "Dataset":
        """Replace a checked plan view without starting execution or copying rows."""
        return Dataset(source, plan, self._executor, self._stages)

    @_flow_api("fit", datasets=("self",), role="value", analyze=_analyze_fit)
    def fit(self, *, recipe, monitors=None, retrain_id=None, resume_from=None):
        """Declare a managed training job on this Dataset and return a FitRef.

        A downstream Dataset action (for example
        ``dataset.map_prompt(..., model=fit_ref.select(steps=...)).run()``) submits the
        captured training job and binds its sealed model checkpoints.

        Args:
            recipe: ``TrainingRecipe`` defining the synchronous trainer callable,
                ``train_schema``, ``base_model_digest`` / ``environment_digest`` (64-hex SHA-256),
                ``budget`` (with ``optimizer_updates >= max(save_steps)``), strictly increasing
                ``save_steps``, ``model_format``, ``responder`` (``ResponderSpec``), and ``topology``.
            monitors: Optional mapping of ``{monitor_name: Dataset}`` whose keys must exactly
                match ``recipe.monitor_schemas`` and share the same execution port.
            retrain_id: Optional stable operation identifier matching ``[A-Za-z0-9_.-]{1,128}``.
            resume_from: Optional single-step ``ModelSelection`` on the same execution port.

        Returns:
            A ``FitRef`` handle whose ``.select(steps=...)`` returns a ``ModelSelection``.
        """
        from .training import declare_fit
        return declare_fit(self, recipe, monitors, retrain_id, resume_from)

    @_flow_api("join", datasets=("self", "other"))
    def join(self, other, *, on, right_on=None, how="inner", suffix="_right", chunk_bytes=32*1024*1024):
        """Native equijoin on either host. Checkpoint async inputs first; null keys do not match.

        left joins preserve unmatched rows with right fields absent. semi/anti
        joins preserve left cardinality; inner/left emit all matching pairs.
        The platform plans spillable native relations and Python boundaries;
        callers use Dataset operations without selecting an engine. Join output
        order is unspecified; no final global sort is added. ``chunk_bytes`` remains accepted for
        compatibility; it does not set the native process memory budget.
        """
        from ..data.sources import PlanInput
        from .relational_declaration import compose_keyed_source
        if not isinstance(other, Dataset):
            raise TypeError('join requires another Dataset')
        source = compose_keyed_source(
            PlanInput(self._source, self._plan, self._executor), 'join', on,
            right=PlanInput(other._source, other._plan, other._executor) if other is not None else None,
            right_on=right_on,
            how=how, suffix=suffix, chunk_bytes=chunk_bytes,
        )
        return Dataset(source, LogicalPlan(), self._executor, self._stages + other._stages)

    @_flow_api('reduce', datasets=('self',), callable='reducer', version=2)
    def reduce_by_key(self, on, reducer, *, initial=None, chunk_bytes=32*1024*1024, fn_kwargs=None):
        """Group by key with platform-managed spillable native ordering.

        The Python reducer runs in stable group order and owns its accumulator
        size; it is not assumed to be associative. Sorting runs in the native
        engine, while arbitrary reducers retain Python semantics and are not
        rewritten as parallel partial aggregates.
        ``fn_kwargs`` binds explicit fixed parameters to the same row reducer.
        Each non-None final accumulator is emitted unchanged within the typed
        data codec's supported values; later column operations still require
        mapping rows. False, zero and empty containers are valid outputs.
        """
        from ..data.sources import PlanInput
        from .relational_declaration import compose_keyed_source
        source = compose_keyed_source(
            PlanInput(self._source, self._plan, self._executor), 'reduce', on,
            reducer=reducer, initial=initial, chunk_bytes=chunk_bytes, reducer_kwargs=fn_kwargs,
        )
        return Dataset(source, LogicalPlan(), self._executor, self._stages)

    def exclude_keys(self, other, *, on):
        """Return left rows with no matching key in the other Dataset.

        Duplicate left rows survive independently; null keys do not match.
        The planner may use fixed key positions when the source proves that
        capability. Other inputs use the bounded native anti join. Output order
        is unspecified; neither path collects an unbounded Python key set.
        """
        from .relational_declaration import keys, compose_keyed_source
        from ..data.sources import PlanInput
        if not isinstance(other, Dataset):
            raise TypeError('exclude_keys requires another Dataset')
        fields=keys(on)
        if not fields or len(set(fields))!=len(fields) or any(not isinstance(k,str) or not k or k=='_rowid' for k in fields):
            raise ValueError('exclude_keys requires distinct nonempty key names excluding _rowid')
        right = other.select_columns(fields)
        source = compose_keyed_source(
            PlanInput(self._source, self._plan, self._executor), 'exclude_keys', fields,
            right=PlanInput(right._source, right._plan, right._executor), how='anti',
        )
        return Dataset(source, LogicalPlan(), self._executor, self._stages + other._stages)

    @_flow_api('group_batches', datasets=('self',),
               normalize=_flow_grouping.normalize_grouping, analyze=_flow_grouping.analyze_grouping)
    def group_batches(self, on, *, max_rows=32, output="items", chunk_bytes=32*1024*1024,
                      flush_interval=None, max_groups=64, buffer_bytes=64*1024**2):
        """Group rows, optionally using timed streaming microbatches.

        A positive flush_interval selects an online node without a sort/barrier.
        It emits {key fields, output: rows}, at most max_rows per key, on timeout,
        EOF, or bounded-buffer pressure. It cannot claim group_last. chunk_bytes
        and buffer_bytes bound retained Python-object estimates, not process RSS.
        Without flush_interval the existing complete-group semantics are retained.
        """
        arguments = _flow_grouping.normalize_grouping(dict(on=on, max_rows=max_rows,
            output=output, chunk_bytes=chunk_bytes, flush_interval=flush_interval,
            max_groups=max_groups, buffer_bytes=buffer_bytes))
        on = arguments['on']
        if flush_interval is not None:
            from functools import partial
            from .plan import StreamGroupBatchesOp
            from demiflow.operators.grouping import pack_group
            keys = tuple(on)
            declared = self.map_batches(partial(pack_group, on=keys, output=output),
                batch_size=max_rows, batch_format='rows',
                flush_interval=flush_interval, concurrency=1, queue_depth=1, label='group_batches')
            operation = declared._plan.operations[-1]
            return Dataset(self._source, self._plan.append(StreamGroupBatchesOp(**vars(operation),
                on=keys, output=output, chunk_bytes=chunk_bytes, max_groups=max_groups, buffer_bytes=buffer_bytes)),
                self._executor, self._stages)
        from ..data.sources import PlanInput
        from .relational_declaration import compose_keyed_source
        source = compose_keyed_source(
            PlanInput(self._source, self._plan, self._executor), 'groups', on,
            max_rows=max_rows, output=output, chunk_bytes=chunk_bytes,
        )
        return Dataset(source, LogicalPlan(), self._executor, self._stages)

    @_flow_api('lookup', datasets=('self',), execution='stream', effects=('read_table',),
               normalize=_normalize_lookup, resource_references=_lookup_resources, analyze=_analyze_lookup,
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},))
    def map_lookup(self, source, *, on: str | Sequence[str], output: str = 'matches',
                   columns: Sequence[str] | None = None, max_matches: int = 1,
                   max_bytes: int = 1024**2, when=None, concurrency: int = 1,
                   queue_depth: int = 1, node_concurrency: int | None = None,
                   concurrency_group: str | None = None, request_policy: str | None = None) -> Dataset:
        """Preserve each row and attach a bounded list of exact-key matches.

        A fixed Lance ``{uri, version}`` declaration supports scalar or composite
        ``on`` keys; a KV connector retains its original get(key) semantics.
        SQLiteKV uses one original string key. A hit is one KV value or matching
        Lance records; a miss is an empty list. Backend/shape/capacity failures
        propagate, and ``when=False`` leaves the original row unchanged.
        Columns project mapping values. No connector is opened at declaration;
        a named request policy is rejected when its actual sends cannot be controlled.
        """
        from ..operators.lookup_contract import lookup_backend
        arguments = _normalize_lookup(dict(source=source, on=on, output=output, columns=columns,
            max_matches=max_matches, max_bytes=max_bytes, when=when, request_policy=request_policy))
        from ..planning.dataflow_declaration import validate_native_operation
        validate_native_operation('lookup', configuration={
            'on': arguments['on'], 'output': output, 'columns': arguments['columns'],
            'max_matches': max_matches, 'max_bytes': max_bytes}, bindings={'output': output})
        if lookup_backend(source) == 'lance':
            from ..operators.lookup import LanceLookup
            actor = LanceLookup(source, arguments['on'], arguments['columns'], output,
                                max_matches, max_bytes, when)
            execution = 'inline'
        else:
            from ..kv import Lookup
            actor = Lookup(source, arguments['on'], output, when, arguments['columns'], max_matches, max_bytes)
            execution = 'thread'
        return self.map(actor, execution=execution, concurrency=concurrency, queue_depth=queue_depth,
                        label='lookup_' + output, node_concurrency=node_concurrency,
                        concurrency_group=concurrency_group)

    @_flow_api("union", datasets=("self", "others"))
    def union(self, *others: Dataset, ordered: bool = False) -> Dataset:
        """Combine rows without deduplication or schema coercion.

        All inputs must share this Dataset's execution scope. ``ordered=False``
        permits interleaving; ``ordered=True`` emits each complete input before
        the next, in declaration order. Original source and callable owners are
        retained. Declaration creates no reader, callable instance or action.
        """
        if not all(isinstance(ds, Dataset) for ds in others):
            raise TypeError('union requires Datasets')
        if type(ordered) is not bool:
            raise TypeError('union ordered must be a bool')
        inputs = (self, *others)
        if any(not _actions.same_declaration_scope(self._executor, ds._executor) for ds in inputs):
            raise ValueError('union requires Datasets from the same execution scope')
        from ..data.sources import PlanInput
        from .relational_declaration import compose_union_sources
        source = compose_union_sources(tuple(
            PlanInput(ds._source, ds._plan, ds._executor) for ds in inputs
        ), ordered=ordered)
        owners = tuple({id(owner): owner for ds in inputs for owner in ds._stages}.values())
        return Dataset(source, LogicalPlan(), self._executor, owners)


    @_flow_api("map", datasets=("self",), callable_ports=(
        {'name': 'fn', 'role': 'transform', 'optional': False},
        {'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': True},
        {'name': 'cache', 'path': ('cache', 'cache_when'), 'role': 'predicate', 'optional': True},
    ))
    def map(
        self,
        fn: Callable[..., Any],
        *,
        inputs: Optional[Mapping[str, str] | Sequence[str]] = None,
        output: Optional[str] = None,
        outputs: Optional[Mapping[str, str]] = None,
        fn_args: Optional[Sequence[Any]] = None,
        fn_kwargs: Optional[Mapping[str, Any]] = None,
        fn_constructor_args: Optional[Sequence[Any]] = None,
        fn_constructor_kwargs: Optional[Mapping[str, Any]] = None,
        backend_options=None,
        concurrency: Optional[int] = None,
        queue_depth: Optional[int] = None,
        execution: Optional[str] = None,
        catch: Optional[tuple] = None,
        label: Optional[str] = None,
        callable_scope: Optional[str] = None,
        cache: Mapping[str, Any] | None = None,
        hard_timeout: Optional[float] = None,
        node_concurrency: int | None = None,
        concurrency_group: str | None = None,
        request_policy: str | None = None,
    ) -> "Dataset":
        """Append a synchronous or asynchronous one-row transformation.

        Without ``inputs``, ``fn`` receives the complete row mapping and its
        returned mapping becomes the complete output row. With ``inputs``, the
        mapping direction is callable argument name to Dataset row field name.
        The returned mapping is the complete row unless a field projection is
        declared. ``output`` stores the complete callable
        return value in one row field. ``outputs`` maps callable return keys to
        destination row fields. Use at most one of ``output`` and ``outputs``.
        ``cache`` declares a bounded result cache with required ``cache_dir``
        and ``version``. It stores the raw callable result; both a cache hit and
        a new result use the same input validation and output projection.
        A fitted model answers rows through ``map_prompt(..., model=...)``, not
        through this method.
        Demiflow plans worker resources and parallelism at action time.

        Local and Ray Core use the same dataflow runtime for lazy iteration and
        materialization. Explicit stream
        options belong to the operator and are checked against the action's
        capabilities and budgets. Worker placement and bounded handoff are
        chosen from the complete plan. Resource-only backend options remain
        supported; retired Ray Data compute/pool controls are rejected.

        execution is 'inline' (the default) or 'thread', nothing else:
        execution='thread' moves synchronous calls to a stage-owned bounded
        thread pool. callable_scope is 'stage' (the default) or 'worker'. With
        callable_scope='stage' the node shares one callable and its explicit
        arguments, which must be thread-safe under execution='thread'. With
        callable_scope='worker', fn must be a callable class: each logical
        worker lazily constructs its own instance using fn_constructor_args/
        kwargs. concurrency defaults to 1, queue_depth to concurrency and catch
        to (). Constructors and astart/astop/aclose hooks run on the event loop;
        thread affinity is not guaranteed. Hooks must be nonblocking, and thread
        calls must have their own I/O deadlines. Cancellation drains calls
        before cleanup; threads cannot be killed.

        Concurrent output is unordered. catch only accepts Exception subclasses;
        listed row errors are dropped and counted, other errors stop the stream.
        An asynchronous inline callable may use ``hard_timeout``.
        Queues bound row counts, not payload bytes or arbitrary callback memory.
        See docs/streaming-map.md for lifecycle, resource and replay contracts.
        ``node_concurrency`` caps this declaration across its replicas in the
        run; ``concurrency_group`` shares the run's named execution cap.
        ``request_policy`` names the run's actual request policy. Ordinary
        callbacks must explicitly receive a matching controlled RequestClient.
        """
        if isinstance(fn, ModelSelection):
            from .training import RETIRED_MODEL_CALL
            raise TypeError(RETIRED_MODEL_CALL)
        from .result_cache import normalize_cache_configuration
        cache = normalize_cache_configuration(cache)
        spec = CallableSpec.create(
            fn,
            fn_args=fn_args,
            fn_kwargs=fn_kwargs,
            fn_constructor_args=fn_constructor_args,
            fn_constructor_kwargs=fn_constructor_kwargs,
        )
        native_options = parse_native_options(backend_options, family="row_transform")
        values = dict(concurrency=concurrency, queue_depth=queue_depth, execution=execution,
                      catch=catch, label=label, callable_scope=callable_scope, hard_timeout=hard_timeout,
                      node_concurrency=node_concurrency, concurrency_group=concurrency_group,
                      request_policy=request_policy)
        # Read passive actor policy only. Descriptors must never execute during
        # plan construction; explicit map arguments always take precedence.
        import inspect
        owner = fn.__self__ if inspect.ismethod(fn) else fn
        is_actor = not (inspect.isclass(owner) or inspect.isroutine(owner))
        for name in ('concurrency', 'queue_depth', 'catch', 'label', 'hard_timeout'):
            if values[name] is None:
                declared = inspect.getattr_static(owner, name, None)
                if declared is not None:
                    if hasattr(type(declared), '__get__'):
                        raise TypeError('map actor policy must be passive: ' + name)
                    values[name] = declared
        # One row contract applies whether the declaration is sync, async or
        # returns an awaitable dynamically. Optional policy does not select a
        # different owner lifecycle or a second result/cardinality protocol.
        stream_options = MapStreamOptions(row_result='mapping',
            **{key: value for key, value in values.items() if value is not None})
        stream_options.validate_callable(spec)
        from .native_options import validate_stream_native_options
        validate_stream_native_options(native_options)
        if inputs is None:
            if output is not None or outputs is not None:
                raise TypeError("Dataset.map output(s) require inputs")
            operation = MapOp(spec, native_options, stream_options, cache=cache)
        else:
            if output is not None and outputs is not None:
                raise TypeError("Dataset.map accepts either output or outputs, not both")
            normalized_inputs = normalize_bound_inputs(inputs)
            normalized_outputs = normalize_outputs(outputs)
            normalized_output = output
            if normalized_output is not None and (type(normalized_output) is not str or not normalized_output):
                raise TypeError("Dataset.map output must be non-empty")
            validate_bound_signature(spec, normalized_inputs)
            operation = BoundMapOp(
                spec,
                normalized_inputs,
                normalized_output,
                normalized_outputs,
                native_options,
                stream_options,
                cache=cache,
            )
        return Dataset(
            self._source, self._plan.append(operation), self._executor, self._stages + (owner,) if is_actor else self._stages,
        )

    @_flow_api("flat_map", datasets=("self",), callable="fn")
    def flat_map(
        self, fn: Callable[..., Iterable[Mapping[str, Any]]], *,
        fn_args: Optional[Sequence[Any]] = None,
        fn_kwargs: Optional[Mapping[str, Any]] = None,
        fn_constructor_args: Optional[Sequence[Any]] = None,
        fn_constructor_kwargs: Optional[Mapping[str, Any]] = None,
        backend_options=None,
        concurrency: int = 1,
        node_concurrency: int | None = None,
        concurrency_group: str | None = None,
        request_policy: str | None = None,
    ) -> "Dataset":
        """Append a lazy transform emitting zero or more mappings per input.

        ``concurrency`` caps one replica; ``node_concurrency`` and the named
        ``concurrency_group`` also constrain calls across the run. A generator
        keeps its execution slot until it is exhausted or actually closed.
        ``request_policy`` requires an explicitly supplied matching RequestClient.
        """
        operation = FlatMapOp(
            CallableSpec.create(
                fn, fn_args=fn_args, fn_kwargs=fn_kwargs,
                fn_constructor_args=fn_constructor_args,
                fn_constructor_kwargs=fn_constructor_kwargs,
            ),
            parse_native_options(backend_options, family="row_transform"),
            concurrency=concurrency, node_concurrency=node_concurrency, concurrency_group=concurrency_group,
            request_policy=request_policy,
        )
        return Dataset(
            self._source, self._plan.append(operation), self._executor, self._stages,
        )

    def _native_web_node(self, actor, node_type, fields, concurrency, queue_depth, label, node_concurrency=None, concurrency_group=None):
        declared = self.map(actor, concurrency=concurrency, queue_depth=queue_depth, label=label, node_concurrency=node_concurrency, concurrency_group=concurrency_group)
        operation = declared._plan.operations[-1]
        return Dataset(self._source, self._plan.append(node_type(**vars(operation), **fields)),
                       self._executor, declared._stages)

    def map_search_web(self, *, requests: str, output: str, session, max_candidates: int=5,
                       query_concurrency: int=2, concurrency: int=8, queue_depth: int | None=None,
                       when=None, label: str='map_search_web', node_concurrency: int | None=None,
                       concurrency_group: str | None=None, request_policy: str | None=None) -> Dataset:
        """Append bounded search candidates and technical receipts to each input row.

        Queries discover links and snippets; downstream operators decide what
        to download, accept and write. Query concurrency is internal to a row;
        request_policy names the run's shared actual HTTP request limits.
        """
        from ..collect.operators import SearchWeb
        from .plan import SearchWebOp
        self._validate_web_node(requests, output, when, query_concurrency, max_candidates)
        import inspect
        for name in ('search', 'aclose'):
            method = inspect.getattr_static(session, name, None)
            if type(method) in (staticmethod, classmethod):
                method = method.__func__
            if not callable(method):
                raise TypeError('map_search_web session must provide passive search and aclose methods')
        if request_policy is not None and (type(request_policy) is not str or not request_policy):
            raise ValueError('map_search_web request_policy must be a nonempty reference')
        actor = SearchWeb(requests, output, session, when, max_candidates, query_concurrency,
                          request_policy_ref=request_policy)
        from ..planning.dataflow_declaration import validate_native_operation
        validate_native_operation('map_search_web',
            configuration={'requests': requests, 'output': output, 'max_candidates': max_candidates,
                           'query_concurrency': query_concurrency, 'concurrency': concurrency, 'label': label},
            bindings={'requests': requests})
        return self._native_web_node(actor, SearchWebOp,
            dict(requests=requests, output=output, request_policy=request_policy),
            concurrency, queue_depth, label, node_concurrency=node_concurrency, concurrency_group=concurrency_group)

    @_fetch_api
    def map_fetch(self, *, request='request', output='result', policy=None,
                  layout='reference', max_bytes=8 * 1024**2, concurrency=4, queue_depth=None,
                  label='map_fetch', node_concurrency=None, concurrency_group=None, request_policy=None):
        """Fetch a URL or verified content reference into an ordinary result row.

        Output is a bounded status record with raw_ref (reference layout) or
        body (explicit bytes layout). Null requests propagate null without I/O.
        Input material references reuse their authenticated dependency. External
        local URI/SHA256 references require policy.local=LocalSource(...), whose
        root, relocations and path_layout are sealed; no directory is searched.
        Local bytes are verified and copied to the same run artifact store before
        output, with no HTTP attempt or separate acquisition ledger. File errors
        return status='error'; callers can filter them or raise in an ordinary map.
        Local thread/process workers share the source namespace. Remote providers
        without a verified filesystem access capability reject before execution.
        """
        from demiflow.collect.fetch_declaration import FetchFactory, declare_fetch

        plan, depth = declare_fetch(request=request, output=output, policy=policy, layout=layout,
                                   max_bytes=max_bytes, concurrency=concurrency, queue_depth=queue_depth,
                                   label=label, node_concurrency=node_concurrency, concurrency_group=concurrency_group,
                                   request_policy=request_policy)
        return self.map(FetchFactory, fn_constructor_args=(plan,), concurrency=concurrency,
                        queue_depth=depth, label=label, node_concurrency=node_concurrency,
                        concurrency_group=concurrency_group)


    @staticmethod
    def _validate_web_node(request, output, when, *limits):
        if any(not isinstance(v,str) or not v for v in (request,output)) or request == output:
            raise ValueError('Request and output must be distinct nonempty column names')
        if when is not None and not callable(when): raise TypeError('when must be a row predicate')
        if any(type(v) is not int or v < 1 for v in limits): raise ValueError('Concurrency/size limits must be positive integers')


    def admit_rows(self, *, path, key, unique_on=(), quotas=(), output='admission', when=None,
                   max_entries=100000, max_key_bytes=16384, max_disk_bytes=256*1024**2,
                   queue_depth=1):
        """Online durable deduplication and first-arrival quotas, without a group barrier.

        Each quota is {'on': [fields], 'limit': N}; an empty on means global.
        Output retains every row with status admitted/duplicate/limited/skipped.
        Filter admitted explicitly before an external action. Reservations commit
        before delivery and are not refunded after failure. Same-policy replay
        admits the original owners once, regardless of replay order. Only keys
        and accepted counters persist, never row payloads. Bounds fail explicitly;
        SQLite main pages are capped (rollback journal may use the same size).
        The action owns one writer and a bounded set of delivered key digests.
        """
        from demiflow.operators.admission import StreamAdmission
        actor = StreamAdmission(path=path, key=key, unique_on=unique_on, quotas=quotas,
            output=output, when=when, max_entries=max_entries, max_key_bytes=max_key_bytes,
            max_disk_bytes=max_disk_bytes)
        from ..planning.dataflow_declaration import validate_native_operation
        validate_native_operation("admit",
            configuration={"path": str(path), "key": key, "output": output,
                           "unique_on": list(unique_on), "max_entries": max_entries},
            bindings={"key": key})
        return self.map(actor.__call__, concurrency=1, queue_depth=queue_depth, label='admit_'+output)

    def deduplicate(self, on, *, path, key, output='deduplication', when=None,
                    keep_duplicates=False, max_entries=100000, max_key_bytes=16384,
                    max_disk_bytes=256*1024**2, queue_depth=1):
        """Online first-arrival uniqueness by configured scalar fields; no quotas.

        key identifies each input row durably. Same-policy replay restores the
        original winning identities once per action, independent of row order;
        external effects still require their own request journal. Rows outside
        when pass through with a skipped receipt. By default duplicate rows are
        filtered; keep_duplicates=True retains them with a duplicate receipt.
        Only key digests persist. max_entries/disk/key bounds fail explicitly,
        rather than changing business eligibility or buffering entire groups.
        """
        from .plan import DeduplicateOp
        if not isinstance(on, (str, list, tuple)) or not 1 <= (1 if isinstance(on, str) else len(on)) <= 32:
            raise ValueError('deduplicate requires 1..32 declared field names')
        fields = (on,) if isinstance(on, str) else tuple(on)
        if any(not isinstance(name, str) or not 1 <= len(name) <= 256 for name in fields):
            raise ValueError('deduplicate field names must contain 1..256 characters')
        if type(keep_duplicates) is not bool:
            raise TypeError('keep_duplicates must be boolean')
        declared = self.admit_rows(path=path, key=key, unique_on=fields, quotas=(),
            output=output, when=when, max_entries=max_entries, max_key_bytes=max_key_bytes,
            max_disk_bytes=max_disk_bytes, queue_depth=queue_depth)
        operation = declared._plan.operations[-1]
        from dataclasses import replace
        typed = DeduplicateOp(**{**vars(operation), 'stream_options': replace(
            operation.stream_options, label='deduplicate_'+output)}, on=fields, key=key, output=output)
        from demiflow.operators.admission import seal_deduplicate_declaration
        actor = operation.callable.target.__self__
        seal_deduplicate_declaration(actor)
        from ..planning.dataflow_declaration import validate_native_operation
        validate_native_operation("deduplicate",
            configuration={"on": list(fields), "key": key, "output": output,
                           "keep_duplicates": keep_duplicates, "max_entries": max_entries},
            bindings={"key": key})
        result = Dataset(self._source, self._plan.append(typed), self._executor, declared._stages)
        return result if keep_duplicates else result.filter(lambda r: r[output]['status'] != 'duplicate')

    @_flow_api("run", datasets=("self",), execution="action")
    def run(self, *, on_progress=None, on_drain=None, log_every: int = 0,
            cancellation=None, stall_timeout: float | None = None, stop_file=None,
            execution=None, directory=None, resume=None):
        """Consume this Dataset and return its confirmed RunResult.

        Callbacks observe StreamStats on the driver; they do not supply commit
        facts. Cancellation requests a safe prefix stop, and stall_timeout is an
        optional finite positive number of seconds without observed progress.
        The result identifies this run/action and each write node's last ACK.

        ``execution`` is an ExecutionConfig. ``directory`` selects a new run's
        durable directory; omit it for an automatically allocated directory.
        ``resume`` explicitly continues a prior standalone Dataset.run using
        its RunResult, RunRef, or directory. It preserves the original run ID,
        settings and total budgets and creates a new attempt. Rebuild the same
        Dataset declaration; changed code or inputs are rejected. A completed
        run cannot resume. Directory and resume are mutually exclusive.

        If a worker connection is lost, a standalone run may automatically
        continue once after the original recovery checks succeed. Cancellation,
        business errors and unknown external results do not request this retry.
        If the calling process itself exits, restart it and explicitly resume.

        Inside managed execution, the action reuses its existing run. Run
        selection belongs to that host. Outside it, failures after admission
        retain their original exception type and expose ``error.run_ref``.
        """
        # The selected executor compiles with the owning run/capture's actual
        # configuration. A second preflight with default local bounds would
        # reject valid explicit budgets before that owner can inspect them.
        return self._executor.execute(_actions.Run(
            self._source, self._plan, on_progress, on_drain, log_every,
            cancellation, stall_timeout, stop_file, execution, directory, resume))


    @_flow_api("map_batches", datasets=("self",), callable="fn")
    def map_batches(
        self, fn: Callable[..., Any], *, batch_size: Optional[int] = None,
        batch_format: Optional[str] = "default", zero_copy_batch: bool = False,
        batch_semantics: str = 'batch_dependent', flush_interval: float | None = None,
        queue_depth: int | None = None, catch: tuple = (), label: str | None = None,
        hard_timeout: float | None = None, request_policy: str | None = None,
        fn_args: Optional[Sequence[Any]] = None,
        fn_kwargs: Optional[Mapping[str, Any]] = None,
        fn_constructor_args: Optional[Sequence[Any]] = None,
        fn_constructor_kwargs: Optional[Mapping[str, Any]] = None,
        backend_options=None,
        concurrency: int = 1,
        node_concurrency: int | None = None,
        concurrency_group: str | None = None,
    ) -> "Dataset":
        """Append a lazy fixed-batch transform in the requested batch format.

        ``fn`` is the project's own batch function. A fitted model answers rows
        through ``map_prompt(..., model=...)``, not through this method.
        ``batch_format='rows'`` supplies a row list; default/numpy supply column
        arrays, with pandas and pyarrow also supported. Sync and awaitable calls
        share the same instance and cancellation lifecycle. Empty input does not
        invoke the callback; empty/None results emit no rows. Output columns must
        have equal lengths, independently of input length. Explicit ``catch``
        drops only matching business errors; control failures and cancellation propagate.
        ``batch_dependent`` fixes original members and order before invocation;
        the whole batch must fit. ``row_independent`` also permits bounded
        regrouping. ``flush_interval`` starts with the first pending row and its
        remaining wait is part of the original checkpoint. queue_depth and
        concurrency bound pending calls; request_policy names a run policy and
        requires a connector with controlled actual sends.
        Each actual batch call counts once against ``concurrency`` per replica,
        optional ``node_concurrency`` and the run's named ``concurrency_group``.
        """
        from .batch_options import batch_options
        policy = batch_options(dict(batch_size=batch_size, batch_format=batch_format,
            zero_copy_batch=zero_copy_batch, batch_semantics=batch_semantics,
            flush_interval=flush_interval, queue_depth=queue_depth, catch=catch, label=label,
            hard_timeout=hard_timeout, request_policy=request_policy, concurrency=concurrency,
            node_concurrency=node_concurrency, concurrency_group=concurrency_group))
        if isinstance(fn, ModelSelection):
            from .training import RETIRED_MODEL_CALL
            raise TypeError(RETIRED_MODEL_CALL)
        operation = MapBatchesOp(
            CallableSpec.create(
                fn, fn_args=fn_args, fn_kwargs=fn_kwargs,
                fn_constructor_args=fn_constructor_args,
                fn_constructor_kwargs=fn_constructor_kwargs,
            ),
            None if batch_size is None else int(batch_size),
            policy['batch_format'], zero_copy_batch, parse_native_options(backend_options, family="batch_transform"),
            concurrency=concurrency, node_concurrency=node_concurrency, concurrency_group=concurrency_group,
            batch_semantics=batch_semantics, flush_interval=flush_interval, queue_depth=queue_depth,
            catch=catch, label=label, hard_timeout=hard_timeout, request_policy=request_policy,
        )
        if hard_timeout is not None:
            from .plan import is_async_callable
            if not is_async_callable(operation.callable.target):
                raise ValueError('map_batches hard_timeout requires an asynchronous callable')
        import inspect
        owner = fn.__self__ if inspect.ismethod(fn) else fn
        is_actor = not inspect.isclass(owner) and not inspect.isroutine(owner)
        return Dataset(self._source, self._plan.append(operation), self._executor,
                       self._stages + (owner,) if is_actor else self._stages)

    def _prompt_operation(
        self,
        prompt: str,
        *,
        config: str | Path | PromptPack,
        inputs: Mapping[str, str] | Sequence[str],
        output: Optional[str] = None,
        outputs: Optional[Mapping[str, str]] = None,
        options: Mapping[str, Any] | None = None,
        temperature: float | None = None,
        max_requests: int | None = None,
        backend_options=None,
    ) -> PromptCallSpec:
        """Validate the original passive prompt value, without starting a client."""
        name = str(prompt or "").strip()
        if not name:
            raise TypeError("Dataset.map_prompt requires a non-empty prompt name")
        if max_requests is not None and (type(max_requests) is not int or max_requests < 0):
            raise ValueError("max_requests must be a nonnegative integer or None")
        if options is not None and not isinstance(options, Mapping):
            raise TypeError("options must be a mapping or None")
        from ..operator_llm.http_options import merge_temperature_option, validate_prompt_options
        merged_options = merge_temperature_option(options, temperature)
        if isinstance(config, PromptPack):
            pack = config
        elif isinstance(config, (str, Path)) and str(config).strip():
            pack = load_prompt_pack(Path(getattr(self._executor, 'resource_root', Path.cwd())) / config)
        else:
            raise TypeError("config must be a PromptPack or YAML path")
        if output is not None and outputs is not None:
            raise TypeError("Dataset.map_prompt accepts either output or outputs, not both")
        if output is None and outputs is None:
            raise TypeError("Dataset.map_prompt requires output or outputs")
        normalized_output = str(output) if output is not None else None
        if normalized_output == "":
            raise TypeError("Dataset.map_prompt output must be non-empty")
        operation = PromptCallSpec(
            name,
            pack,
            normalize_bound_inputs(inputs),
            normalized_output,
            normalize_outputs(outputs),
            parse_native_options(backend_options, family="row_transform"),
            options=deepcopy(dict(merged_options)) if merged_options is not None else None,
            max_requests=max_requests,
        )
        validate_prompt_options(merged_options)
        from ..operator_llm.runtime import validate_prompt_binding
        validate_prompt_binding(operation, pack)
        from ..planning.dataflow_declaration import validate_native_operation
        validate_native_operation("prompt",
            configuration={"prompt_name": operation.prompt_name,
                           "inputs": dict(operation.inputs), "output": operation.output,
                           "outputs": dict(operation.outputs) if operation.outputs else None,
                           "max_requests": operation.max_requests},
            bindings=dict(operation.inputs))
        return operation

    @_flow_api('vector_search', datasets=('self',), execution='stream', effects=('read_table',),
               normalize=_normalize_vector_search, resource_references=_vector_search_resources,
               analyze=_analyze_vector_search)
    def map_search_vectors(
        self, source, *, query: str, output: str, top_k: int = 20,
        metric: str | None = None, filter: str | None = None,
        filter_column: str | None = None, concurrency: int = 4,
        queue_depth: int | None = None, options: Mapping[str, Any] | None = None,
        label: str = 'map_search_vectors', node_concurrency: int | None = None,
        concurrency_group: str | None = None, request_policy: str | None = None,
    ) -> "Dataset":
        """Preserve each query row and attach bounded nearest-neighbor candidates.

        ``source`` is a passive LanceVectorSource. Candidate mappings retain its
        selected columns plus Lance's ``_distance``, sorted by ascending distance
        (ties unspecified). Source uri/version/vector_column remain in the sealed
        node's search_spec; no user candidate field is overwritten with metadata.
        A missing match is []; malformed queries and backend errors fail normally.

        An explicit version fixes the table. None pins the head lazily on first
        query and keeps that pin in the original kernel checkpoint. Columns=None
        projects all source fields. top_k, ANN options and Arrow/Python result
        bounds retain their original meanings; no index is created automatically.
        One ordinary map owns callbacks, concurrency and actual cancellation drain.
        A single query is one input row; flattening candidates is an explicit flat_map.
        """
        from ..lance.search import VectorSearch
        from ..lance.flow_contract import vector_search_parameters
        from ..planning.dataflow_declaration import validate_native_operation
        from .plan import VectorSearchOp
        parameters = vector_search_parameters(dict(source=source, query=query, output=output,
            top_k=top_k, metric=metric, filter=filter, filter_column=filter_column,
            concurrency=concurrency, queue_depth=queue_depth, options=options, label=label,
            request_policy=request_policy))
        actor = VectorSearch(**parameters)
        declared = self.map(actor, concurrency=concurrency, queue_depth=queue_depth,
            label=label, execution='thread', node_concurrency=node_concurrency,
            concurrency_group=concurrency_group)
        operation = declared._plan.operations[-1]
        typed = VectorSearchOp(**vars(operation), query=query, output=output,
                               search_spec=deepcopy(actor.spec))
        validate_native_operation('search_vectors',
            configuration={'query': query, 'output': output, 'search_spec': typed.search_spec,
                           'concurrency': concurrency, 'queue_depth': queue_depth, 'label': label},
            bindings={'query': query})
        return Dataset(self._source, self._plan.append(typed), self._executor, declared._stages)

    @_flow_api("embeddings", datasets=("self",), effects=("network",), execution="stream",
               normalize=_embedding_authoring.normalize_embedding,
               resource_references=_embedding_authoring.embedding_resources,
               analyze=_embedding_authoring.analyze_embedding)
    def map_embeddings(
        self, *, model, inputs, output='embedding', batch_size=16,
        concurrency=1, queue_depth=None, flush_interval=None, prefetch_batches=0,
        call_output=None, error_output=None, options=None, max_requests=None,
        service=None, request_policy: str | None=None, label='map_embeddings',
        node_concurrency: int | None = None, concurrency_group: str | None = None,
    ) -> "Dataset":
        """Encode images or text through a native, bounded async embedding node.

        ``model`` is demiflow.embeddings.EmbeddingModel. ``inputs`` maps one of
        image/text/document to a row column. Images are SHA256 ObjectRefs, optionally a
        list of alternate locations for the same bytes. Existing columns survive;
        output holds a validated float32 vector. error_output retains input
        failures; provider, service, protocol and journal failures stop the action.

        batch_size bounds inputs per HTTP request, concurrency bounds requests,
        queue_depth bounds upstream buffering. prefetch_batches adds bounded batch
        workers for CPU preparation while HTTP is occupied; it does not increase
        request concurrency. options.prepare_workers bounds image preparation;
        options.object_read declares a local root, optional relocations and
        layout for verified object inputs. Managed image/document flows require
        this root to match a registered workspace location; no arbitrary URI
        fallback occurs when it is declared.
        inputs={'document': column} accepts verified normalized-document spans:
        document_ref, block_id/start/end Unicode offsets, prefix and exact
        text_sha256. Preparation preserves those original text correspondences
        and bounded block-cache semantics without adding body text to rows.

        options.io_workers bounds journal work; options.response_workers separately
        bounds response parsing/validation. options.batch_request_bytes enables byte packing within each
        row batch; an oversized individual input still obeys max_request_bytes.
        options.batch_decode_pixels additionally splits by aggregate image pixels;
        larger single images still obey max_decode_pixels without being resized.
        Groups run sequentially within a worker and retain independent journal
        identities. request_policy names the run's shared request policy. Its
        adaptive settings control the original local HTTP gate; they never
        replace the shared account, egress and target limits. GPU placement remains explicit in service=VLLMService(...) or
        ManagedHTTPService(...); None uses an external endpoint. Managed services
        start only on a journal miss and close at action exit. SQLite request
        journals preserve exact batches; uncertain calls require explicit recovery.

        Trigger execution with run(), materialize() or the other consumption actions.
        Planned by the unified engine on either host. See docs/vectors.md for options and examples.
        """
        from ..embeddings.runtime import EmbeddingActor
        from ..embeddings import embedding_execution_config
        from ..planning.dataflow_declaration import validate_native_operation
        from .plan import EmbeddingMapOp
        execution = embedding_execution_config(batch_size=batch_size, concurrency=concurrency,
            queue_depth=queue_depth, flush_interval=flush_interval, prefetch_batches=prefetch_batches,
            max_requests=max_requests, request_policy=request_policy, options=options)
        actor = EmbeddingActor(model=model, inputs=inputs, output=output,
            call_output=call_output, error_output=error_output, concurrency=concurrency,
            label=label, options=execution['options'], max_requests=max_requests,
            service=service, request_gate=None)
        from ..embeddings.flow_contract import freeze_declaration
        actor._request_policy = execution['request_policy']
        freeze_declaration(actor)
        # Callback slots can prepare bounded future batches while the single
        # original actor's request gate still caps actual HTTP concurrency.
        workers = concurrency + prefetch_batches
        declared = self.map_batches(actor.__call__, batch_size=batch_size, batch_format='rows',
            concurrency=workers, queue_depth=queue_depth,
            flush_interval=flush_interval, label=actor.label, node_concurrency=node_concurrency, concurrency_group=concurrency_group)
        operation = declared._plan.operations[-1]
        typed = EmbeddingMapOp(**vars(operation), model_contract=actor.model.contract(),
                               inputs=actor.inputs, output=output)
        validate_native_operation("embeddings",
            configuration={"model_contract": typed.model_contract, "inputs": dict(typed.inputs),
                           "output": output, "max_batch": batch_size, "concurrency": workers,
                           "queue_depth": queue_depth, "label": actor.label},
            bindings=dict(typed.inputs))
        return Dataset(self._source, self._plan.append(typed), self._executor,
                       self._stages + (actor,))

    @_flow_api('prompt', datasets=('self',), execution='stream', effects=('network',),
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},),
               normalize=_normalize_prompt, resource_references=_prompt_resources, analyze=_analyze_prompt, version=2)
    def map_prompt(
        self, prompt: str, *, config: str | Path | PromptPack,
        inputs: Mapping[str, str] | Sequence[str],
        output: Optional[str] = None, outputs: Optional[Mapping[str, str]] = None,
        concurrency: int = 1, queue_depth: Optional[int] = None,
        catch: tuple = (), label: Optional[str] = None,
        when=None, call_output: Optional[str] = None, error_output: Optional[str] = None,
        options: Mapping[str, Any] | None = None, temperature: float | None = None,
        max_requests: int | None = None,
        service=None, request_policy: str | None=None, token_budget=None,
        routes=None, route=None, isolate_route_failures=False, backend_options=None,
        node_concurrency: int | None = None, concurrency_group: str | None = None,
        model: ModelSelection | None = None, model_output: Optional[str] = None,
    ) -> "Dataset":
        """Declare one prompt computation per row using the common worker contract.

        ``config`` is a PromptPack or YAML path relative to the execution resource
        directory. ``inputs`` binds template arguments to row fields. Choose
        ``output`` for a single response property or ``outputs`` for named
        properties; existing fields pass through. ``when`` skips the request
        while preserving the row. call_output/error_output add the configured
        delivery/error values without replacing model output fields.

        Text, structured JSON and image responses retain their original model
        protocol. Image output requires bounded object_store options, output,
        call_output, error_output and finite max_requests; its existing route,
        transport and concurrency restrictions remain. CLI/offline transports
        retain their explicit options and validation. ``temperature`` is sent
        only when specified and must agree with request_options.

        concurrency/queue_depth bound callback work; node_concurrency and a named
        concurrency_group constrain the same callbacks across replicas. Routes
        use the input route column, bounded per-route capacities and the original
        whole-node request ceiling; they never choose fallback models. A managed
        service starts lazily through its original lifecycle. backend_options
        carries resource declarations, never a separate execution backend.

        max_requests is the original cumulative request budget, shared across
        rows and retries. Checkpoint/recovery belongs to RunContext; this actor
        does not establish another result or request ledger. Repeating an action
        may repeat work; use materialize for in-run reuse. token_budget validates
        rendered messages. request_policy names an ExecutionConfig request policy;
        adaptive settings belong to that declaration, not to an operator-local
        dictionary. Only the actual controlled HTTP transport consumes shares.

        ``model`` chooses who answers. None uses the model the prompt declares.
        A ``ModelSelection`` (``fit_ref.select(steps=[...])``) lets the selected
        fitted model answer instead, through the recipe's ``ResponderSpec``; a
        prompt without a ``model`` block requires it. The prompt version, input
        binding, response validation, error rows, request budget, receipts,
        image storage and recovery are unchanged; training is submitted with
        this action. Every row is answered once by every selected step, and
        ``max_requests`` bounds each step separately. ``model_output`` names a
        column that receives the answering step; it is required when several
        steps are selected. A fitted model answers one request at a time
        (``concurrency`` stays 1) and takes no route, service, request policy,
        token budget or private request cache. ``backend_options`` overrides the
        responder's declared resources.
        """
        if 'journal_dir' in (options or {}):
            raise ValueError('map_prompt recovery is execution-owned; remove journal options')
        from demiflow.operator_llm.flow_contract import private_prompt_declaration
        private_prompt_declaration(options)
        from ..operator_llm.parser import resolve_prompt
        if isinstance(config, (str, Path)):
            config = load_prompt_pack(Path(getattr(self._executor, 'resource_root', Path.cwd())) / config)
        if not isinstance(config, PromptPack):
            raise TypeError('config must be a PromptPack or YAML path')
        responder = None
        if model is None:
            if model_output is not None:
                raise ValueError('model_output requires model')
        else:
            from .training import prompt_model
            from ..operator_llm.managed_model import managed_prompt_pack
            if (routes is not None or route is not None or isolate_route_failures or service is not None
                    or request_policy is not None or token_budget is not None):
                raise ValueError('map_prompt(model=...) is answered by the selected model; '
                                 'remove routes, service, request_policy and token_budget')
            if type(concurrency) is not int or concurrency != 1:
                raise ValueError('map_prompt(model=...) concurrency must be 1: a fitted model answers one request at a time')
            if any(key in (options or {}) for key in ('offline_dir', 'offline_store', 'codex_exec', 'codex_agent', 'cli')):
                raise ValueError('map_prompt(model=...) is answered by the selected model; remove CLI/offline transports')
            if 'sqlite_journal' in (options or {}):
                # A private cache makes the node's state unrecoverable, which a model value edge cannot carry.
                raise ValueError('map_prompt(model=...) does not take a private request cache; remove options.sqlite_journal')
            responder, parameters, backend_options = prompt_model(
                self, model, model_output=model_output, backend_options=backend_options)
            config = managed_prompt_pack(config, str(prompt or '').strip(),
                                         'fitted:' + model.declaration.recipe.model_format)
        definition = resolve_prompt(config, str(prompt or '').strip())
        if definition.response_format == 'image':
            from ..operator_llm.media import execution_options
            if (routes is not None or route is not None or isolate_route_failures
                    or token_budget is not None):
                raise ValueError('Image prompts do not support routing or token budgets')
            if type(concurrency) is not int or not 1 <= concurrency <= 8:
                raise ValueError('Image prompt concurrency must be in 1..8')
            if queue_depth is None:
                queue_depth = 1
            if type(queue_depth) is not int or not 1 <= queue_depth <= 8:
                raise ValueError('Image prompt queue_depth must be in 1..8')
            if definition.model.transport == 'diffusers' and concurrency != 1:
                raise ValueError('Diffusers prompt concurrency must be 1')
            if not call_output or not error_output:
                raise ValueError('Image prompts require call_output and error_output')
            options = execution_options(definition, options, max_requests)
            from ..objects import _local_path
            value=str(options['object_store'])
            location=_local_path(value) if value.startswith('file:') else Path(value)
            if not location.is_absolute():
                location=Path(getattr(self._executor,'resource_root',Path.cwd()))/location
            options['object_store']=str(location.absolute())
        if routes is not None:
            from ..operator_llm.routed import RoutedPromptActor
            if (not isinstance(routes, dict) or not 1 <= len(routes) <= 32
                    or not isinstance(route, str) or not route):
                raise ValueError('Prompt routes require 1..32 declarations and a route column')
            if type(isolate_route_failures) is not bool:
                raise ValueError('isolate_route_failures must be boolean')
            actors, limits = {}, {}
            allowed = {'config', 'options', 'temperature', 'concurrency', 'max_requests', 'service',
                       'request_policy', 'token_budget'}
            for name, spec in routes.items():
                if not isinstance(name, str) or not name or not isinstance(spec, dict) or set(spec)-allowed:
                    raise ValueError('Invalid prompt route declaration')
                capacity = spec.get('concurrency', concurrency)
                if type(capacity) is not int or not 1 <= capacity <= 256:
                    raise ValueError('Prompt route concurrency must be 1..256')
                params = dict(config=config, options=options, temperature=temperature, concurrency=concurrency,
                    max_requests=max_requests, service=service,
                    request_policy=request_policy, token_budget=token_budget)
                params.update(spec)
                declared = self.map_prompt(prompt, **params, inputs=inputs, output=output,
                    outputs=outputs, when=when, call_output=call_output, error_output=error_output,
                    queue_depth=1, label=(label or prompt)+':'+name, backend_options=backend_options)
                actors[name] = declared._stages[-1]
                if actors[name]._prompt.response_format == 'image':
                    raise ValueError('Image prompts cannot be used as prompt routes')
                actors[name].label = (label or prompt)+':'+name
                limits[name] = capacity
            if type(concurrency) is not int or not 1 <= concurrency <= 512:
                raise ValueError('Routed prompt total concurrency must be 1..512')
            actor = RoutedPromptActor(actors, limits, route, isolate_failures=isolate_route_failures,
                                      max_requests=max_requests)
            declared = self.map(actor, concurrency=concurrency, queue_depth=queue_depth,
                catch=catch, label=label, node_concurrency=node_concurrency, concurrency_group=concurrency_group)
            from dataclasses import replace
            native_options = parse_native_options(backend_options, family='row_transform')
            operation = replace(declared._plan.operations[-1], native_options=native_options)
            return Dataset(self._source, self._plan.append(operation), self._executor,
                           declared._stages+tuple(actors.values()))
        if route is not None or isolate_route_failures:
            raise ValueError('route/isolate_route_failures require routes')
        from demiflow.inference import request_policy_reference
        declared_request_policy = request_policy_reference(request_policy)
        if isinstance(token_budget, Mapping):
            from ..operator_llm.tokens import input_budget
            token_budget = input_budget(token_budget, resource_root=getattr(self._executor, 'resource_root', Path.cwd()))
        if token_budget is not None and not callable(getattr(token_budget, 'validate', None)):
            raise TypeError('token_budget must validate actual OperatorLLMRequest messages')
        if service is not None:
            from ..services.contracts import validate_service
            validate_service(service)
            if any(key in (options or {}) for key in ('offline_dir', 'offline_store', 'codex_exec', 'codex_agent', 'cli')):
                raise ValueError('Managed service requires online HTTP prompt execution')
        from ..operator_llm.http_options import merge_temperature_option
        from demiflow.inference import named_http_options
        merged_options = named_http_options(merge_temperature_option(options, temperature),
            declared_request_policy, transport=definition.model.transport)
        operation = self._prompt_operation(prompt, config=config, inputs=inputs,
            output=output, outputs=outputs, options=merged_options, max_requests=max_requests,
            backend_options=backend_options)
        from ..planning.dataflow_declaration import validate_native_operation
        # This is a passive declaration on either host. The unified compiler
        # seals its factory; the worker constructs the execution-owned actor.
        from ..operator_llm.runtime import PromptActor, InProcessOperatorLLMCoordinator
        if when is not None and not callable(when):raise TypeError('when must be a row predicate')
        if any(v is not None and (not isinstance(v,str) or not v) for v in (call_output,error_output)):
            raise TypeError('call_output/error_output must be nonempty column names')
        destinations=set((outputs or {}).values()) | ({output} if output else set())
        extra=[v for v in (call_output,error_output) if v]
        if len(set(extra))!=len(extra) or destinations.intersection(extra):raise ValueError('Prompt output columns must be distinct')
        if token_budget is not None and callable(getattr(token_budget,'validate_model',None)):
            token_budget.validate_model(operation.config.prompt_definitions[operation.prompt_name].model.name)
        if service is not None:
            from demiflow.services.declaration import managed_service_declaration
            service = managed_service_declaration(service, definition.model)
        actor = PromptActor(operation, operation.config,
            InProcessOperatorLLMCoordinator(operation.max_requests), operation.options, service=service)
        if service is not None:
            from demiflow.services.http import managed_http_digest
            actor._sealed_service_declaration = managed_http_digest(service)
        if not any(key in (merged_options or {}) for key in ('offline_dir', 'offline_store', 'codex_exec', 'codex_agent', 'cli')):
            from ..operator_llm.http_options import validate_http_options
            validate_http_options({**(merged_options or {}),
                'max_connections': (merged_options or {}).get('max_connections', concurrency)})
        if declared_request_policy is not None:
            actor._request_policy = declared_request_policy
        actor._runtime.token_budget = token_budget
        actor._runtime.concurrency = concurrency
        actor.when=when;actor.call_output=call_output;actor.error_output=error_output
        if model is not None:
            if model_output is not None and (model_output in destinations or model_output in extra):
                raise ValueError('Prompt output columns must be distinct')
            # The selection stays a passive training value: capture adds its fit job and one branch per step.
            actor.model_selection, actor.model_responder = model, responder
            actor.model_parameters, actor.model_output = parameters, model_output
        validate_native_operation("prompt",
            configuration={"prompt_name": operation.prompt_name,
                           "inputs": dict(operation.inputs), "output": operation.output,
                           "outputs": dict(operation.outputs) if operation.outputs else None,
                           "concurrency": concurrency, "queue_depth": queue_depth, "label": label},
            bindings=dict(operation.inputs))
        declared = self.map(actor, concurrency=concurrency, queue_depth=queue_depth,
            catch=catch, label=label, node_concurrency=node_concurrency, concurrency_group=concurrency_group)
        from dataclasses import replace
        bound = replace(declared._plan.operations[-1], native_options=operation.native_options)
        return Dataset(self._source, self._plan.append(bound), self._executor, declared._stages)

    def map_agent(self, prompt: str, *, config, concurrency: int = 1,
                  node_concurrency: int | None = None, concurrency_group: str | None = None,
                  request_policy: str | None = None, **kwargs) -> "Dataset":
        """One row -> model/operator interactions -> one final business result.

        config is one demiflow_agent_v2 YAML path or resolved AgentConfig.
        It owns tasks, model, runtime, tools and budgets. The node supplies row
        mappings, scheduling and journal/replay storage; max_requests may only
        tighten the configured ceiling. No separate environment is accepted.
        map_prompt_* retains its separate demiflow_prompt_pack_v2 entry.

        For runtime=demiflow, set options.stream=true in the agent config to
        receive HTTP SSE on every model turn, including tool continuations and
        schema repairs. This reuses map_prompt's transport, timeouts,
        bounded assembly and journal; one complete business result is emitted
        per row. Omitted/false keeps JSON HTTP. Node options are storage-only;
        do not put stream in node options or request_options. Codex owns its
        own transport and does not accept these HTTP options.
        """
        from ..agent import AgentConfig, load_agent_config
        kwargs.update(concurrency=concurrency, request_policy=request_policy)
        if 'environment' in kwargs:
            raise TypeError('map_agent accepts one agent config; move environment into config')
        if isinstance(config, (str, Path)):
            config = load_agent_config(Path(getattr(self._executor, 'resource_root', Path.cwd())) / config)
        if not isinstance(config, AgentConfig):
            raise TypeError('map_agent config must be AgentConfig or demiflow_agent_v2 YAML')
        environment = config.environment
        limit = kwargs.get('max_requests')
        if limit is not None and (type(limit) is not int or limit < 0):
            raise ValueError('max_requests must be a nonnegative integer')
        kwargs['max_requests'] = config.max_requests if limit is None else min(limit, config.max_requests)
        kwargs['config'] = config.prompt_pack
        kwargs['options'] = config.node_options(kwargs.get('options'))
        options = kwargs['options']
        if environment.runtime == 'codex':
            if kwargs.get('max_requests') is None:
                raise ValueError('Codex agent requires a finite max_requests session budget')
            options.setdefault('codex_agent', {})
            from ..operator_llm.codex_agent import validate_options
            validate_options(options)
            if kwargs.get('service') is not None:
                raise ValueError('Codex runtime cannot use a managed HTTP service')
            kwargs['options'] = options
        elif 'codex_agent' in options:
            raise ValueError('options.codex_agent requires environment.runtime=codex')
        # Declaration only: reuse the same node/client/coordinator/lifecycle.
        # The newly-created actor is private to this returned immutable plan.
        declared = self.map_prompt(prompt, node_concurrency=node_concurrency,
                                        concurrency_group=concurrency_group, **kwargs)
        actor = declared._stages[-1]
        environment.prompt(actor._prompt)  # validate generated schema before execution
        actor.environment = environment
        actor.label = kwargs.get('label') or 'agent:' + prompt
        from .plan import AgentMapOp
        operation = declared._plan.operations[-1]
        from dataclasses import replace
        agent_op = AgentMapOp(**{**vars(operation), 'stream_options':
            replace(operation.stream_options, label=actor.label)}, environment=environment)
        from ..planning.dataflow_declaration import validate_native_operation
        validate_native_operation("agent",
            configuration={"concurrency": kwargs.get('concurrency', 1),
                           "queue_depth": kwargs.get('queue_depth'),
                           "label": actor.label, "runtime": environment.runtime},
            bindings={"prompt": prompt})
        return Dataset(self._source, self._plan.append(agent_op), self._executor, declared._stages)

    @_flow_api("filter", datasets=("self",), callable="fn")
    def filter(
        self,
        fn: Callable[..., bool],
        *,
        fn_args: Optional[Sequence[Any]] = None,
        fn_kwargs: Optional[Mapping[str, Any]] = None,
        fn_constructor_args: Optional[Sequence[Any]] = None,
        fn_constructor_kwargs: Optional[Mapping[str, Any]] = None,
        backend_options=None,
        concurrency: int = 1,
        node_concurrency: int | None = None,
        concurrency_group: str | None = None,
        request_policy: str | None = None,
    ) -> "Dataset":
        """Append a lazy predicate with bounded callback parallelism.

        ``concurrency`` caps one replica; optional ``node_concurrency`` and
        ``concurrency_group`` also constrain actual calls across the run.
        ``request_policy`` requires an explicitly supplied matching RequestClient.
        """
        spec = CallableSpec.create(
            fn,
            fn_args=fn_args,
            fn_kwargs=fn_kwargs,
            fn_constructor_args=fn_constructor_args,
            fn_constructor_kwargs=fn_constructor_kwargs,
        )
        operation = FilterOp(
            spec,
            parse_native_options(backend_options, family="row_transform"),
            concurrency=concurrency, node_concurrency=node_concurrency, concurrency_group=concurrency_group,
            request_policy=request_policy,
        )
        return Dataset(
            self._source, self._plan.append(operation), self._executor, self._stages,
        )

    @_flow_api("limit", datasets=("self",))
    def limit(self, limit: int) -> "Dataset":
        """Append an early-stop limit; Local stops upstream iteration promptly."""
        value = limit
        if type(value) is not int or value < 0:
            raise ValueError("Dataset.limit requires a non-negative limit")
        return Dataset(
            self._source, self._plan.append(LimitOp(value)), self._executor, self._stages,
        )

    @_flow_api("project", datasets=("self",))
    def select_columns(
        self, cols: str | list[str],
    ) -> "Dataset":
        """Select columns lazily using Ray Data-compatible arguments."""
        columns = _columns(cols, "Dataset.select_columns")
        operation = SelectColumnsOp(
            columns,
        )
        return Dataset(self._source, self._plan.append(operation), self._executor, self._stages)

    @_flow_api("drop", datasets=("self",))
    def drop_columns(
        self, cols: str | Sequence[str],
    ) -> "Dataset":
        """Append a lazy transform that removes present named columns."""
        columns = (cols,) if isinstance(cols, str) else tuple(cols)
        if any(not isinstance(column, str) or not column for column in columns):
            raise ValueError("Dataset.drop_columns requires non-empty column names")
        if len(columns) != len(set(columns)):
            raise ValueError("Dataset.drop_columns columns must be unique")
        operation = DropColumnsOp(columns)
        return Dataset(self._source, self._plan.append(operation), self._executor, self._stages)

    @_flow_api("rename", datasets=("self",))
    def rename_columns(
        self, names: Sequence[str] | Mapping[str, str],
    ) -> "Dataset":
        """Append a lazy transform that renames columns using a mapping or aligned name sequence."""
        if isinstance(names, Mapping):
            normalized: tuple[str, ...] | Mapping[str, str] = dict(names)
            if not normalized or any(
                type(old) is not str or type(new) is not str or not old or not new
                for old, new in normalized.items()
            ):
                raise ValueError(
                    "Dataset.rename_columns requires non-empty names"
                )
            if len(set(normalized.values())) != len(normalized):
                raise ValueError(
                    "Dataset.rename_columns target names must be unique"
                )
        else:
            if isinstance(names, (str, bytes)):
                raise TypeError('Dataset.rename_columns requires a mapping or name sequence')
            normalized = _columns(tuple(names), "Dataset.rename_columns")
        schema = self.schema()
        if schema is not None:
            fields = tuple(schema.names)
            if isinstance(normalized, Mapping):
                if set(normalized) - set(fields):
                    raise ValueError('Dataset.rename_columns names an unknown input column')
                result = tuple(normalized.get(name, name) for name in fields)
            else:
                if len(normalized) != len(fields):
                    raise ValueError('Dataset.rename_columns needs one name per input column')
                result = normalized
            if len(set(result)) != len(result):
                raise ValueError('Dataset.rename_columns collides with an input column')
        operation = RenameColumnsOp(normalized)
        return Dataset(self._source, self._plan.append(operation), self._executor, self._stages)


    @_flow_api("sample", datasets=("self",))
    def random_sample(
        self, fraction: float, *, seed: Optional[int] = None,
    ) -> "Dataset":
        """Append a lazy Bernoulli row sample; the output size is not exact."""
        value = float(fraction)
        if not 0.0 <= value <= 1.0:
            raise ValueError(
                "Dataset.random_sample fraction must be in [0, 1]"
            )
        seed = _optional_seed(seed, "Dataset.random_sample")
        return Dataset(
            self._source,
            self._plan.append(RandomSampleOp(value, seed)),
            self._executor, self._stages,
        )

    @_flow_api("sort", datasets=("self",))
    def sort(
        self, key: str | Sequence[str],
        descending: bool | Sequence[bool] = False,
        boundaries: Optional[Sequence[int | float]] = None,
    ) -> "Dataset":
        """Append a global sort planned by the unified engine on either host."""
        keys = _columns(key, "Dataset.sort")
        if isinstance(descending, bool):
            normalized_descending: tuple[bool, ...] = (descending,) * len(keys)
        else:
            normalized_descending = tuple(descending)
        if (
            len(normalized_descending) != len(keys)
            or any(not isinstance(item, bool) for item in normalized_descending)
        ):
            raise ValueError(
                "Dataset.sort descending must be a bool or one bool per key"
            )
        normalized_boundaries = None
        if boundaries is not None:
            import math
            normalized_boundaries = tuple(boundaries)
            if any(
                isinstance(item, bool) or not isinstance(item, (int, float)) or not math.isfinite(item)
                for item in normalized_boundaries
            ):
                raise TypeError("Dataset.sort boundaries must be numeric")
        return Dataset(
            self._source,
            self._plan.append(SortOp(
                keys, normalized_descending, normalized_boundaries,
            )),
            self._executor, self._stages,
        )

    @_flow_api("repartition", datasets=("self",))
    def repartition(
        self, num_blocks: Optional[int] = None,
        target_num_rows_per_block: Optional[int] = None, *,
        shuffle: bool = False, keys: Optional[Sequence[str]] = None,
        sort: bool = False,
    ) -> "Dataset":
        """Append a repartition transform using exactly one supported block-count argument."""
        if (num_blocks is None) == (target_num_rows_per_block is None):
            raise ValueError(
                "Dataset.repartition requires exactly one of num_blocks or "
                "target_num_rows_per_block"
            )
        if num_blocks is not None and (type(num_blocks) is not int or num_blocks <= 0):
            raise ValueError("Dataset.repartition num_blocks must be positive")
        if (
            target_num_rows_per_block is not None
            and (type(target_num_rows_per_block) is not int or target_num_rows_per_block <= 0)
        ):
            raise ValueError(
                "Dataset.repartition target_num_rows_per_block must be positive"
            )
        if type(shuffle) is not bool or type(sort) is not bool:
            raise TypeError('Dataset.repartition shuffle and sort must be bools')
        normalized_keys = None if keys is None else _columns(
            tuple(keys), "Dataset.repartition keys",
        )
        return Dataset(
            self._source,
            self._plan.append(RepartitionOp(
                None if num_blocks is None else int(num_blocks),
                None if target_num_rows_per_block is None
                else int(target_num_rows_per_block),
                bool(shuffle), normalized_keys, bool(sort),
            )),
            self._executor, self._stages,
        )

    @_flow_api("shuffle", datasets=("self",))
    def random_shuffle(
        self, *, seed: Optional[int] = None,
        num_blocks: Optional[int] = None,
    ) -> "Dataset":
        """Append a global random shuffle planned by the unified engine."""
        normalized_seed = _optional_seed(seed, "Dataset.random_shuffle")
        if num_blocks is not None and (type(num_blocks) is not int or num_blocks <= 0):
            raise ValueError("Dataset.random_shuffle num_blocks must be positive")
        return Dataset(
            self._source,
            self._plan.append(RandomShuffleOp(
                normalized_seed,
                None if num_blocks is None else int(num_blocks),
            )),
            self._executor, self._stages,
        )

    @_flow_api("block_order", datasets=("self",))
    def randomize_block_order(
        self, *, seed: Optional[int] = None,
    ) -> "Dataset":
        """Append a randomization of block order without shuffling rows inside blocks."""
        return Dataset(
            self._source,
            self._plan.append(RandomizeBlockOrderOp(
                _optional_seed(seed, "Dataset.randomize_block_order"),
            )),
            self._executor, self._stages,
        )

    @_flow_api("materialize", datasets=("self",), effects=("materialize",), execution="bridge")
    def materialize(self) -> "MaterializedDataset":
        """Execute and pin this Dataset for reuse in the current run.

        Returns a new ``MaterializedDataset`` and does not mutate the original.
        Use it before multiple actions to avoid repeating external reads,
        callables, or Operator LLM requests. Local async chains use run_stream
        with the same bounded queues, error handling and actor cleanup. The
        synchronous action must run outside an active event loop (or in a thread).
        The handle is current-run only and
        must not be returned from ``PipelineProgram.run``.
        """
        handle = self._executor.execute(_actions.Materialize(self._source, self._plan))
        known_row_count = getattr(handle, "row_count", None)
        return MaterializedDataset(
            MaterializedSource(
                handle, None if known_row_count is None else int(known_row_count),
            ),
            LogicalPlan(), self._executor,
        )

    @_flow_api("take", datasets=("self",), role="query", execution="action")
    def take(self, n: int = 20, *, format: str = "rows") -> Any:
        """Return at most n rows as Python values or one formatted batch."""
        return self._executor.execute(_actions.Take(self._source, self._plan, n, format))

    @_flow_api('take_all', datasets=('self',), role='query', execution='action')
    def take_all(self, *, max_rows: int, max_bytes: int) -> list[object]:
        """Collect a complete bounded result, or raise if either limit is exceeded.

        Both max_rows and max_bytes are required. max_bytes includes retained
        rows and read/conversion workspace. The former limit argument and
        collect_summary method are retired; use these explicit bounds instead.
        Use take(n) when a truncated sample is intended.
        """
        return self._executor.execute(_actions.TakeAll(self._source, self._plan, max_rows, max_bytes))


    @_flow_api('count', datasets=('self',), version=2)
    def count(self) -> Dataset:
        """Declare an aggregate with one row and a single integer ``count`` field."""
        from .aggregate import Count

        return self.aggregate(Count(alias_name="count"))

    def aggregate(self, *aggs: AggregateFnV2) -> Dataset:
        """Declare one result row with a field for each aggregation."""
        return Dataset(self._source, self._plan.append(AggregateOp(aggs)), self._executor, self._stages)

    def _static_columns(self) -> tuple[str, ...] | None:
        names = None
        if type(self._source) is RangeSource:
            names = ("id",)
        elif type(self._source) is LanceSource:
            query = self._source.query
            if query.projection:
                names = tuple(name for name, _ in query.projection)
            elif query.columns:
                names = tuple(query.columns)
        for operation in self._plan.operations:
            kind = type(operation)
            if kind is AggregateOp:
                names = operation.names
            elif kind is SelectColumnsOp:
                names = tuple(operation.columns)
            elif kind is DropColumnsOp and names is not None:
                names = tuple(name for name in names if name not in operation.columns)
            elif kind is RenameColumnsOp and names is not None:
                mapping = operation.names
                names = tuple(mapping.get(name, name) for name in names) if isinstance(mapping, Mapping) else tuple(mapping)
            elif kind not in (FilterOp, LimitOp, RandomSampleOp, SortOp,
                              RepartitionOp, RandomShuffleOp, RandomizeBlockOrderOp):
                names = None
        return names

    def _aggregate_columns(
        self, aggregate_type: type[AggregateFnV2], on: str | Sequence[str] | None,
        **kwargs: Any,
    ) -> Dataset:
        if on is None:
            schema = self.schema()
            # Declared column names do not require complete Arrow field types.
            # Preserve the original name-only inference for range/projection
            # and aggregate outputs when the common schema is still unknown.
            on = tuple(schema.names) if schema is not None else self._static_columns()
            if on is None:
                raise ValueError("Aggregate input columns are unknown. Pass explicit column names in on.")
        columns = _columns(on, "Dataset aggregation")
        return self.aggregate(*(aggregate_type(column, **kwargs) for column in columns))

    def sum(
        self, on: str | Sequence[str] | None = None,
        ignore_nulls: bool = True,
    ) -> Dataset:
        """Declare a sum over one or more columns."""
        from .aggregate import Sum
        return self._aggregate_columns(Sum, on, ignore_nulls=ignore_nulls)

    def min(
        self, on: str | Sequence[str] | None = None,
        ignore_nulls: bool = True,
    ) -> Dataset:
        """Declare a minimum over one or more columns."""
        from .aggregate import Min
        return self._aggregate_columns(Min, on, ignore_nulls=ignore_nulls)

    def max(
        self, on: str | Sequence[str] | None = None,
        ignore_nulls: bool = True,
    ) -> Dataset:
        """Declare a maximum over one or more columns."""
        from .aggregate import Max
        return self._aggregate_columns(Max, on, ignore_nulls=ignore_nulls)

    def mean(
        self, on: str | Sequence[str] | None = None,
        ignore_nulls: bool = True,
    ) -> Dataset:
        """Declare an arithmetic mean over one or more columns."""
        from .aggregate import Mean
        return self._aggregate_columns(Mean, on, ignore_nulls=ignore_nulls)

    def std(
        self, on: str | Sequence[str] | None = None, ddof: int = 1,
        ignore_nulls: bool = True,
    ) -> Dataset:
        """Declare a standard deviation with the requested delta degrees of freedom."""
        from .aggregate import Std

        if type(ddof) is not int or ddof < 0:
            raise ValueError("ddof must be a non-negative integer")
        return self._aggregate_columns(
            Std, on, ddof=ddof, ignore_nulls=ignore_nulls,
        )

    @_flow_api("iter_rows", datasets=("self",), execution="action")
    def iter_rows(self) -> Iterable[object]:
        """Execute and consume rows incrementally without building a driver list."""
        return self._executor.execute(_actions.IterRows(self._source, self._plan))

    @_flow_api("iter_batches", datasets=("self",), execution="action")
    def iter_batches(
        self,
        *,
        prefetch_batches: int = 1,
        batch_size: Optional[int] = 256,
        batch_format: Optional[str] = "default",
        drop_last: bool = False,
    ) -> Iterable[Any]:
        """Execute and consume bounded blocks with executor-native batch formats."""
        size = batch_size
        if size is not None and (type(size) is not int or size <= 0):
            raise ValueError("Dataset.iter_batches batch_size must be positive or None")
        normalized_format = _batch_format(batch_format)
        return self._executor.execute(_actions.IterBatches(
            self._source, self._plan, prefetch_batches, size, batch_format, normalized_format, drop_last,
        ))

    def schema(self) -> Any | None:
        """Return known Arrow structure, or None when declarations are insufficient.

        This query never scans a source, invokes a user function, starts a worker
        or creates a run. It cannot infer missing types by sampling business rows.
        """
        return self._executor.schema(self._source, self._plan)


    @_flow_api("write", datasets=("self",), effects=("write_table",),
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},))
    def write_lance(
        self, uri: str, *, expected_version: int | None = None,
        storage_options: Mapping[str, str] | None = None,
        mode: str = "append", schema=None, on=None, update_columns=None,
        when_not_matched=None, commit_scope: str = "whole", backend_options=None,
        when=None, output_ref: str | None = None,
    ) -> Dataset:
        """Declare a Lance write and return a lazy Dataset of the original rows.

        Nothing is published until a consumption action such as ``run()``.
        Create requires an absent table; append creates or appends; overwrite
        replaces the current contents. ``expected_version`` checks the original
        target version at publication. ``schema`` supplies explicit types and
        permits empty create/overwrite. Storage options configure the connector.

        Merge uses distinct, non-null ``on`` keys and optional ``update_columns``;
        unmatched rows use error (default), ignore or insert. Merge requires
        whole scope. Other modes support whole (default) or batch publication;
        recovery preserves already confirmed batches and their original receipts.
        ``when`` selects rows to write while all input rows continue downstream.
        ``output_ref`` adds the confirmed Lance reference to selected rows only.
        ``backend_options`` declares existing sink execution resources.
        Read receipts from ``run().write_receipts``; this is not a write action
        and does not accept the former immediate ``return_receipt`` option.
        """
        from ..lance.model import LanceWriteSpec

        target = LanceWriteSpec(uri=uri, expected_version=expected_version,
            storage_options=storage_options, mode=mode, schema=schema,
            on=on if on is not None else (), update_columns=update_columns,
            when_not_matched=when_not_matched, commit_scope=commit_scope)
        return self.write(target, mode=mode, on=target.on if mode == 'merge' else None,
            when_not_matched=target.when_not_matched or 'error',
            backend_options=backend_options, when=when, output_ref=output_ref)

    @_flow_api("write", datasets=("self",), effects=("write_table",),
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},))
    def write_parquet(self, path: str, *, mode: str = "overwrite", filesystem=None,
                      backend_options=None, when=None, **options: Any) -> Dataset:
        """Declare one whole Parquet file write; return the lazy original rows.

        ``mode`` is overwrite (default) or create, which requires an absent
        target. Only the existing local filesystem sink is supported; leave
        ``filesystem`` unset. Writer options such as compression are passed to
        that sink. ``when`` selects target rows, and ``backend_options`` declares
        sink execution resources. Consume with ``run()`` or another Dataset
        action; publication and recovery use the original whole-file receipt.
        """
        from .datasink import FileWriteTarget
        target = FileWriteTarget('parquet', path, tuple(dict(options, filesystem=filesystem).items()))
        return self.write(target, mode=mode, backend_options=backend_options, when=when)

    @_flow_api("write", datasets=("self",), effects=("write_table",),
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},))
    def write_json(self, path: str, *, mode: str = "overwrite", filesystem=None,
                   backend_options=None, when=None, **options: Any) -> Dataset:
        """Declare a whole JSON Lines file write and return lazy original rows.

        Use overwrite (default) or create for an absent target. Rows are written
        as top-level JSON objects; lines=False is unsupported by the bounded
        sink. Only the local filesystem is supported; leave ``filesystem`` unset.
        ``when`` selects target rows without filtering downstream rows, and
        ``backend_options`` declares sink resources. Consume the returned Dataset
        to publish; recovery checks the original whole-file receipt.
        """
        from .datasink import FileWriteTarget
        target = FileWriteTarget('json', path, tuple(dict(options, filesystem=filesystem).items()))
        return self.write(target, mode=mode, backend_options=backend_options, when=when)

    @_flow_api("write", datasets=("self",), effects=("write_table",),
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},))
    def write_csv(self, path: str, *, mode: str = "overwrite", filesystem=None,
                  backend_options=None, when=None, **options: Any) -> Dataset:
        """Declare one whole CSV file write and return a lazy Dataset.

        ``mode`` is overwrite (default) or create for an absent target. The
        existing sink supports local files and its default CSV encoding; custom
        filesystems and unsupported writer options are rejected. ``when`` selects
        target rows while every original row continues. ``backend_options``
        declares sink resources. Publication starts only at consumption and uses
        the same whole-file commit and recovery checks as a generic write.
        """
        from .datasink import FileWriteTarget
        target = FileWriteTarget('csv', path, tuple(dict(options, filesystem=filesystem).items()))
        return self.write(target, mode=mode, backend_options=backend_options, when=when)

    @_flow_api("write", datasets=("self",), effects=("write_table",),
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},))
    def write_datasink(self, datasink: Datasink, *, backend_options=None,
                       when=None, output_ref: str | None = None) -> Dataset:
        """Declare a Datasink write; return the original rows as a lazy Dataset.

        The sink declares its immutable recovery identity and destination
        semantics. Ordinary custom sinks use append/whole scope; a native sink
        retains its own supported publication scope. ``when`` selects written
        rows. ``output_ref`` requires an existing native target reference
        capability; it is not supported by arbitrary custom sinks.
        ``backend_options`` declares sink resources. Consume the returned Dataset
        to run the sink. A plain write callback gains no safe retry or commit
        lookup; uncertain effects still require the original inspect contract.
        """
        if not isinstance(datasink, Datasink):
            raise TypeError('write_datasink requires a Datasink')
        return self.write(datasink, mode='append', backend_options=backend_options,
            when=when, output_ref=output_ref)

    @_flow_api("write", datasets=("self",), effects=("write_table",),
               callable_ports=({'name': 'when', 'role': 'predicate', 'optional': True},))
    def write(self, target, *, mode: str, request_policy: str | None = None,
              on: str | Sequence[str] | None = None, when_not_matched: str | None = None,
              backend_options=None, when=None, output_ref: str | None = None) -> Dataset:
        """Declare a write barrier and continue with its original Dataset rows.

        Native targets expose their actual create/append/overwrite/merge modes.
        A custom Datasink uses mode='append' and whole scope: its callback owns
        destination semantics and does not gain CAS or safe retry by adaptation.
        The target declares its commit scope. ``merge`` requires distinct ``on``
        columns; ``when_not_matched`` selects the unmatched-row policy. Omitted
        matching options use the Lance target declaration; explicit values must
        agree with it. Other targets default to error for unmatched rows.
        Backend options describe execution resources.
        ``when`` selects target rows while every original row continues downstream.
        ``output_ref`` adds the confirmed target reference to selected rows; it
        must not collide with an input field or belong to the target schema.
        DocumentLibraryTarget supports fixed batch scope; its batch_rows is not
        regrouped by runtime batching. Material references retain the original
        run's lifetime and selected-member ordinal for ReadDocumentReceipt.
        """
        from .datasink import _require_graph_write_target
        from .plan import WriteOp

        _require_graph_write_target(target)
        from demiflow.lance.model import LanceWriteSpec
        if mode == 'merge' and type(target) is LanceWriteSpec:
            if on is None:
                on = target.on
            if when_not_matched is None:
                when_not_matched = target.when_not_matched
        if when_not_matched is None:
            when_not_matched = 'error'
        if on is not None:
            if mode != 'merge':
                raise ValueError('Dataset.write matching options require mode=merge')
            if not isinstance(on, (str, Sequence)) or isinstance(on, (bytes, bytearray)):
                raise TypeError('Dataset.write on must be a column name or sequence of names')
        operation = WriteOp(target=target, mode=mode,
            on=(on,) if isinstance(on, str) else tuple(on) if on is not None else (),
            when_not_matched=when_not_matched,
            native_options=parse_native_options(backend_options, family='sink'),
            request_policy=request_policy, when=when, output_ref=output_ref)
        from demiflow.execution.outputs.sinks import check_write_declaration
        check_write_declaration(target, mode=operation.mode, on=operation.on,
                                when_not_matched=operation.when_not_matched)
        if (output_ref is not None and type(target) is LanceWriteSpec
                and output_ref in getattr(target.schema, 'names', ())):
            raise ValueError('Dataset.write output_ref must be outside the target schema')
        return Dataset(self._source, self._plan.append(operation), self._executor, self._stages)


class MaterializedDataset(Dataset):
    """A Dataset whose source blocks are pinned in its executor materialized store."""

    def release(self):
        """Release cached rows/spills after the last consumer finishes.

        Derived plans share this cache and cannot be executed after release.
        Releasing does not rerun inputs or affect unrelated materializations.
        """
        handle = self._source.handle
        release = getattr(handle, 'release', None)
        if release is None:
            raise NotImplementedError('This materialized handle does not support explicit release')
        release()

    def __enter__(self):
        handle = self._source.handle
        check = getattr(handle, 'check_open', None) or getattr(handle, '_check_open', None)
        if check is None:
            raise NotImplementedError('This materialized handle cannot prove it is open')
        check()
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            self.release()
        except BaseException as cleanup:
            if exc is None:
                raise
            if cleanup is not exc:
                exc.add_note('Materialized result release also failed: ' + str(cleanup))
