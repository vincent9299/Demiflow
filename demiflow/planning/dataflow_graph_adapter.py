"""Internal graph_spec adapter: real v3 occurrences, partitions and observations.

No scheduling, journal, source reader or commit implementation lives here. The
compiler hooks specialize a normal captured UnionSource before its only seal.
"""
from dataclasses import dataclass, replace
import inspect
import re

from ..data.plan import CallableSpec, LogicalPlan, MapOp, MapStreamOptions
from ..data.sources import PlanInput, UnionSource
from ..execution.contracts.dataflow_errors import DataflowError
from ..execution.contracts.errors import ReservationError


@dataclass(frozen=True)
class RoutedGraphSource(UnionSource):
    declaration: dict
    shared_source: object
    ancestor: LogicalPlan
    router: MapOp
    target_ends: tuple


def _identity(row):
    return row


def _unwrap(row):
    return row['graph_payload']


def _tag(row, *, reader):
    return {'reader_id': reader, 'row': row}


class _ClassTarget:
    """Declared class aliases use the original kernel snapshot authority."""
    def __init__(self, field, classes):
        self._field, self._classes, self._ordinal = field, classes, 0

    def __call__(self, row):
        value = row[self._field]
        if type(value) is not str or value not in self._classes:
            raise DataflowError('INVALID_CONTRACT', 'undeclared graph target class')
        readers = self._classes[value]
        selected = readers[self._ordinal % len(readers)]
        self._ordinal += 1
        return {'graph_reader': selected, 'graph_payload': row}

    def snapshot_state(self):
        return {'ordinal': self._ordinal}

    def restore_state(self, state):
        if type(state) is not dict or set(state) != {'ordinal'} or type(state['ordinal']) is not int or state['ordinal'] < 0:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'invalid graph target ordinal')
        self._ordinal = state['ordinal']


def _map(target, **options):
    return MapOp(CallableSpec.create(target, **options),
                 stream_options=MapStreamOptions(concurrency=1))


def _synchronous_target(operation):
    """No user construction/call: admit only a plain synchronous map function."""
    if type(operation) is not MapOp:
        return False
    spec = operation.callable
    fn = spec.target
    if (not inspect.isfunction(fn) or inspect.iscoroutinefunction(fn)
            or inspect.isasyncgenfunction(fn) or inspect.isgeneratorfunction(fn)
            or vars(fn) or spec.constructor_args or spec.constructor_kwargs):
        return False
    options = operation.stream_options
    return options is None or (options.concurrency == 1 and options.execution == 'inline'
                               and options.callable_scope == 'stage')


def translate_graph(graph_spec):
    """Build ordinary real branches without invoking any user declaration."""
    if type(graph_spec) is not dict:
        raise DataflowError('INVALID_CONTRACT', 'graph_spec must be an object')
    source, ancestor, targets = graph_spec['source'], graph_spec['ancestor']['plan'], graph_spec['targets']
    if type(ancestor) is not LogicalPlan or type(targets) not in (list, tuple) or not 1 <= len(targets) <= 4096:
        raise DataflowError('INVALID_CONTRACT', 'graph needs a bounded target list and an ancestor plan')
    readers = tuple(target['reader_id'] for target in targets)
    if (any(type(reader) is not str or re.fullmatch(r'[A-Za-z0-9_.-]{1,128}', reader) is None for reader in readers)
            or len(set(readers)) != len(readers)):
        raise DataflowError('INVALID_CONTRACT', 'graph reader IDs must be unique native identifiers')
    route = {'fan_out': 'rebalance', 'fan_in': 'forward'}.get(graph_spec.get('routing'), graph_spec.get('routing', 'broadcast'))
    if route not in {'broadcast', 'rebalance', 'hash', 'target', 'forward'}:
        raise DataflowError('INVALID_CONTRACT', 'unknown graph routing')
    if route == 'forward' and len(readers) != 1:
        raise DataflowError('INVALID_CONTRACT', 'forward graph routing requires one target')
    mode = graph_spec.get('exchange_mode', 'memory_incremental')
    if mode not in {'memory_incremental', 'durable_incremental', 'finite_sealed'}:
        raise DataflowError('INVALID_CONTRACT', 'unknown graph exchange mode')
    keys = graph_spec.get('key_fields') or ()
    if route == 'hash' and (type(keys) not in (list, tuple) or not keys or any(type(key) is not str or not key for key in keys)):
        raise DataflowError('INVALID_CONTRACT', 'hash graph requires declared key fields')
    declaration = {key: graph_spec[key] for key in ('source_id', 'credit_budget', 'prefetch_slots', 'cut_rows', 'queue_depth', 'storage_bytes') if key in graph_spec}
    if 'storage_bytes' in declaration and (type(declaration['storage_bytes']) is not int
                                          or declaration['storage_bytes'] <= 0):
        raise DataflowError('INVALID_CONTRACT', 'graph storage_bytes must be a positive integer')
    declaration.update(routing=route, exchange_mode=mode, reader_ids=list(readers), key_fields=list(keys))
    prefix = tuple(ancestor.operations)
    if route == 'target':
        classes, field = graph_spec.get('target_classes'), graph_spec.get('target_field')
        if type(field) is not str or not field or type(classes) is not dict or not classes:
            raise DataflowError('INVALID_CONTRACT', 'target graph requires a field and declared classes')
        covered = []
        for name, members in classes.items():
            if type(name) is not str or not name or type(members) not in (list, tuple) or not members:
                raise DataflowError('INVALID_CONTRACT', 'invalid graph target class')
            covered.extend(members)
        if len(covered) != len(readers) or set(covered) != set(readers):
            raise DataflowError('INVALID_CONTRACT', 'each graph target must belong to one class')
        classes = {name: list(members) for name, members in classes.items()}
        prefix += (_map(_ClassTarget, fn_constructor_args=(field, classes)),)
        declaration.update(target_field=field, target_classes=classes)
    # This platform-only identity/unwrap has no async work or lifecycle. Keep
    # its real reader partitions and routing, without a per-record call future.
    router = MapOp(CallableSpec.create(_unwrap if route == 'target' else _identity))
    prefix += (router,)
    branches, ends = [], []
    for reader, target in zip(readers, targets):
        plan = target['plan']
        if type(plan) is not LogicalPlan:
            raise DataflowError('INVALID_CONTRACT', 'graph target must be a LogicalPlan')
        # One reused plan object still declares independent target actors. Only
        # the ancestor and routing operations intentionally share construction.
        operations = tuple(replace(operation) for operation in plan.operations)
        # The platform tag is one synchronous dictionary operation; it does not
        # need a streaming actor, pending-call queue or background lifecycle.
        tag = MapOp(CallableSpec.create(_tag, fn_kwargs={'reader': reader}))
        branches.append(PlanInput(source, LogicalPlan(prefix + operations + (tag,))))
        ends.append((reader, operations[0] if operations else tag, operations[-1] if operations else router))
    return RoutedGraphSource(tuple(branches), declaration, source, ancestor, router, tuple(ends))


def decorate_graph_capture(capture, request, *, terminal):
    """Bind routing and branch identity into the single graph before dag_id."""
    source = request.source
    if type(source) is not RoutedGraphSource:
        return terminal
    from demiflow.execution.contracts.recovery_contract import identity
    from .dataflow_compile import _plain
    def chain_indices(plan):
        index = capture.alias_source[id(source.shared_source)]
        result = []
        for op in plan.operations:
            index = capture.alias_op[(index, id(op))]
            result.append(index)
        return result
    ancestor_indices = chain_indices(source.ancestor)
    first_branch = source.inputs[0]
    router = next(index for op, index in zip(first_branch.plan.operations, chain_indices(first_branch.plan))
                  if op is source.router)
    ancestor = (ancestor_indices[-1] if ancestor_indices
                else capture.alias_source[id(source.shared_source)])
    targets = {}
    def mark(index, marker):
        node = capture.nodes[index]
        configuration = {**_plain(node.kernel.configuration), **marker}
        capture.nodes[index] = replace(node,
            semantic_id=identity(['graph-adapter-v3', node.semantic_id, marker]),
            kernel=replace(node.kernel, configuration=configuration, mergeable=False))
    ancestor_marker = {'graph_observe': True}
    # Only literal in-memory readers may share the business pump with this
    # explicitly inspected synchronous prefix. Opaque/file readers can block;
    # actor, async and native-resource declarations retain separate owners.
    from ..data.sources import ItemsSource, RangeSource
    operations = source.ancestor.operations
    if (type(source.shared_source) in (ItemsSource, RangeSource) and operations
            and getattr(source.shared_source, 'native_options', None) is None
            and all(_synchronous_target(op) and op.native_options is None for op in operations)):
        ancestor_marker['graph_literal_prefix'] = [
            capture.nodes[capture.alias_source[id(source.shared_source)]].occurrence_id,
            *(capture.nodes[index].occurrence_id for index in ancestor_indices)]
    mark(ancestor, ancestor_marker)
    for (reader, first, last), branch in zip(source.target_ends, source.inputs):
        indices = {id(op): index for op, index in zip(branch.plan.operations, chain_indices(branch.plan))}
        def node_index(op):
            return indices[id(op)]
        first_index, end_index = node_index(first), node_index(last)
        mark(first_index, {'graph_reader': reader})
        mark(end_index, {'graph_observe': True})
        targets[reader] = {'occurrence_id': capture.nodes[end_index].occurrence_id,
                           'partition_id': reader if last is source.router else None}
        # This tag was created above by this adapter, not inferred from an
        # arbitrary user map's field names. Retain its original occurrence and
        # program; only the newly compiled physical owner may be co-located.
        tag = branch.plan.operations[-1]
        if type(tag) is not MapOp or tag.callable.target is not _tag:
            raise DataflowError('INVALID_CONTRACT', 'graph branch lacks its platform tag')
        mark(node_index(tag), {'graph_private_tag': {
            'reader': reader, 'producer': capture.nodes[end_index].occurrence_id,
            'synchronous_target': last is not source.router and _synchronous_target(last)}})
    mark(router, {'graph_route': source.declaration})
    terminal = next(i for i, node in enumerate(capture.nodes) if node.kind == 'terminal')
    mark(terminal, {'graph_result': {'ancestor': capture.nodes[ancestor].occurrence_id,
                                   'targets': targets, 'router': capture.nodes[router].occurrence_id}})
    # The internal UnionSource only captures branch structure. Materialize can
    # consume its existing named input ports directly; no extra union process,
    # intermediate publication or second terminal is needed.
    merge = capture.alias_source[id(source)]
    if terminal != len(capture.nodes) - 1 or merge != terminal - 1:
        raise DataflowError('INVALID_CONTRACT', 'graph terminal must directly consume the captured union')
    union, output = capture.nodes[merge], capture.nodes[terminal]
    config = _plain(output.kernel.configuration)
    config['occurrence_id'] = union.occurrence_id
    capture.nodes[merge] = replace(output, occurrence_id=union.occurrence_id,
        shared_token=union.shared_token,
        kernel=replace(output.kernel, inputs=union.kernel.inputs, configuration=config))
    capture.nodes.pop()
    capture.edges = [edge for edge in capture.edges if edge[2] != terminal]
    return merge


def specialize_graph_stages(graph, stages, *, policy, bounds, hosts=None, source_domains=None):
    routers = {node.occurrence_id: node.kernel.configuration['graph_route']
               for node in graph.nodes if 'graph_route' in node.kernel.configuration}
    if not routers:
        return stages
    result = []
    for stage in stages:
        names = [occ for occ in stage.occurrences if occ in routers]
        if not names:
            result.append(stage)
            continue
        if len(stage.occurrences) != 1:
            raise DataflowError('INVALID_CONTRACT', 'graph router may not be fused')
        readers = tuple(routers[names[0]]['reader_ids'])
        if len(readers) > bounds.max_partitions:
            raise DataflowError('BUDGET_EXCEEDED', 'graph readers exceed the logical partition bound')
        # Replica concurrency is distinct from immutable reader membership.
        # A singleton resident stage may cycle these original partitions under
        # its admitted worker ceiling; memory-connected groups remain strict.
        concurrency = min(len(readers), policy.max_replicas,
                          policy.max_active_workers or policy.max_replicas)
        result.append(replace(stage, partitions=readers, replica_min=1,
                              replica_target=concurrency, replica_max=concurrency))
    result = _colocate_literal_prefix(graph, tuple(result), policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
    return _colocate_private_tags(graph, result, policy=policy, bounds=bounds, source_domains=source_domains, hosts=hosts)



def _colocate_literal_prefix(graph, stages, *, policy, bounds, hosts, source_domains=None):
    """A literal pull and plain maps share one original bounded worker.

    Keep every kernel/cursor and its full input/output/state window. This only
    removes an unnecessary source-to-prefix transport, never a reader partition
    or branch boundary. Old sealed layouts do not call this compilation hook.
    """
    if not policy.fusion or not hosts:
        return stages
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    candidates = [tuple(node.kernel.configuration['graph_literal_prefix'])
                  for node in graph.nodes if 'graph_literal_prefix' in node.kernel.configuration]
    if len(candidates) != 1:
        return stages
    chain = candidates[0]
    if len(chain) < 2 or len(set(chain)) != len(chain) or any(o not in nodes for o in chain):
        return stages
    incoming, outgoing = {}, {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge)
        outgoing.setdefault(edge.producer, []).append(edge)
    for i, occurrence in enumerate(chain):
        node, kernel = nodes[occurrence], nodes[occurrence].kernel
        if kernel.state != 'none' or kernel.effect != 'pure':
            return stages
        if i == 0:
            if node.kind != 'source' or kernel.kind not in {'items', 'range'} or incoming.get(occurrence):
                return stages
        elif (node.kind != 'transform' or kernel.kind != 'MapOp'
                or kernel.resource_role != 'cpu' or len(kernel.inputs) != 1
                or kernel.inputs[0].requirement != 'incremental'
                or kernel.configuration.get('concurrency', 1) != 1
                or kernel.configuration.get('execution', 'inline') != 'inline'
                or 'graph_route' in kernel.configuration):
            return stages
        if i:
            links = incoming.get(occurrence, ())
            if len(links) != 1 or links[0].producer != chain[i - 1]:
                return stages
        links = outgoing.get(occurrence, ())
        expected = chain[i + 1] if i + 1 < len(chain) else None
        if len(links) != 1 or (expected is not None and links[0].consumer != expected):
            return stages
        if expected is None and 'graph_route' not in nodes[links[0].consumer].kernel.configuration:
            return stages
    members = tuple(stage for stage in stages if set(chain).intersection(stage.occurrences))
    if (len(members) < 2 or any(not set(stage.occurrences).issubset(chain)
            or len(stage.partitions) != 1 or stage.replica_min != 1
            or stage.profile.limits or stage.profile.requirements
            or set(stage.profile.requests) != {'cpu_millis', 'memory_bytes'} for stage in members)):
        return stages
    resident = sum(max(stage.resident_bytes, stage.profile.requests['memory_bytes']) for stage in members)
    # Streaming MapOp retains its original bounded call executor even at
    # concurrency one. Reader and callback can overlap, so keep the full
    # original CPU requests instead of claiming sequential CPU deduplication.
    cpu = sum(stage.profile.requests['cpu_millis'] for stage in members)
    control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
    from .dataflow_place import _source_hosts
    if resident + control > bounds.max_resident_bytes or not any(
            resident <= host.logical_resources.get('memory_bytes', 0)
            and cpu <= host.logical_resources.get('cpu_millis', host.logical_resources.get('cpu', 0) * 1000)
            for host in _source_hosts(hosts, chain, source_domains)):
        return stages
    from ..resources.contracts import ResourceProfile
    first = owners[chain[0]]
    merged = replace(first, occurrences=chain,
        profile=ResourceProfile(requests={'cpu_millis': cpu, 'memory_bytes': resident}),
        replica_min=1, replica_target=1, replica_max=1, resident_bytes=resident,
        output_bytes=sum(stage.output_bytes for stage in members),
        state_bytes=sum(stage.state_bytes for stage in members),
        kernel_refs=tuple(dict.fromkeys(ref for stage in members for ref in stage.kernel_refs)))
    removed = {stage.stage_id for stage in members}
    return tuple(merged if stage.stage_id == first.stage_id else stage
                 for stage in stages if stage.stage_id == first.stage_id or stage.stage_id not in removed)


def _colocate_private_tags(graph, stages, *, policy, bounds, hosts=None, source_domains=None):
    """Run each private tag after its own plain target in the same worker.

    This does not merge reader branches, router partitions, or explicit graph
    exchanges. Both kernels and their full live memory/output/state windows
    remain in the sealed stage. One CPU executes the two synchronous functions
    sequentially; actor/async/concurrent or resource-constrained targets retain
    their original independent owner.
    """
    if not policy.fusion:
        return stages
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    incoming, outgoing = {}, {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge)
        outgoing.setdefault(edge.producer, []).append(edge)
    merged, removed = {}, set()
    for node in graph.nodes:
        marker = node.kernel.configuration.get('graph_private_tag')
        if marker is None or not marker['synchronous_target']:
            continue
        if node.kernel.configuration.get('streaming_map'):
            continue
        producer = marker['producer']
        head, tail = owners[producer], owners[node.occurrence_id]
        links = incoming.get(node.occurrence_id, ())
        if (head.stage_id == tail.stage_id or head.stage_id in merged
                or len(links) != 1 or links[0].producer != producer
                or len(outgoing.get(producer, ())) != 1
                or head.occurrences != (producer,) or tail.occurrences != (node.occurrence_id,)
                or len(head.partitions) != 1 or len(tail.partitions) != 1):
            continue
        kernels = (nodes[producer].kernel, node.kernel)
        if any(k.kind != 'MapOp' or k.state != 'none' or k.effect != 'pure'
               or len(k.inputs) != 1 or k.inputs[0].requirement != 'incremental'
               or k.configuration.get('concurrency', 1) != 1
               or k.configuration.get('execution', 'inline') != 'inline'
               or 'graph_route' in k.configuration for k in kernels):
            continue
        if any(s.profile.limits or s.profile.requirements
               or set(s.profile.requests) != {'cpu_millis', 'memory_bytes'} for s in (head, tail)):
            continue
        resident = sum(max(s.resident_bytes, s.profile.requests['memory_bytes']) for s in (head, tail))
        control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
        if resident + control > bounds.max_resident_bytes:
            continue
        from ..resources.contracts import ResourceProfile
        profile = ResourceProfile(requests={
            'cpu_millis': max(s.profile.requests['cpu_millis'] for s in (head, tail)),
            'memory_bytes': resident})
        from .dataflow_place import _source_hosts
        if hosts is not None and not any(
                profile.requests['cpu_millis'] <= host.logical_resources.get('cpu_millis',
                    host.logical_resources.get('cpu', 0) * 1000)
                and resident <= host.logical_resources.get('memory_bytes', 0)
                for host in _source_hosts(hosts, head.occurrences + tail.occurrences, source_domains)):
            continue
        merged[head.stage_id] = replace(head,
            occurrences=head.occurrences + tail.occurrences, profile=profile,
            resident_bytes=resident, output_bytes=head.output_bytes + tail.output_bytes,
            state_bytes=head.state_bytes + tail.state_bytes,
            kernel_refs=tuple(dict.fromkeys(head.kernel_refs + tail.kernel_refs)))
        removed.add(tail.stage_id)
    return tuple(merged.get(stage.stage_id, stage) for stage in stages if stage.stage_id not in removed)


# Legacy prefetch constants (U3). None budget keeps them exactly; an admitted
# inflight-slot budget tightens each bound to what the admission can hold.
LEGACY_PREFETCH = {"append_slots": 64, "source_batch_size": 256, "queue_depth": 4096, "max_pending": 1024}


def derive_prefetch(inflight_slots=None, *, max_pending_floor=1):
    """Derive prefetch bounds from the admitted inflight budget.

    ``None`` (default/unified-seam-off path) returns the exact legacy constants,
    so the old default path is behavior-identical. A positive admitted slot
    budget caps every bound at that budget (never above the legacy ceiling).
    ``max_pending_floor`` is the InputGate protocol minimum: the alignment buffer
    must hold a full credit grant of envelopes (worst case one row each = credit
    rows). When the floor exceeds the admitted ceiling the layout is infeasible
    and rejected here (fail-closed); the floor never expands the admitted budget.
    The caller must jointly solve credit first (resolve_prefetch_credit), which
    tightens default credit to the grant or rejects an unsatisfiable explicit one."""
    if inflight_slots is None:
        return dict(LEGACY_PREFETCH)
    if type(inflight_slots) is not int or inflight_slots <= 0:
        raise ReservationError("INVALID_SPEC", "admitted inflight slots must be a positive integer")
    if type(max_pending_floor) is not int or max_pending_floor < 1:
        raise ReservationError("INVALID_SPEC", "max_pending floor must be a positive integer")
    bounds = {name: min(legacy, inflight_slots) for name, legacy in LEGACY_PREFETCH.items()}
    if max_pending_floor > bounds["max_pending"]:
        raise ReservationError("INVALID_SPEC",
                               "max_pending floor exceeds the admitted prefetch ceiling; jointly solve credit before seal")
    return bounds


def resolve_prefetch_credit(inflight_slots, *, inflight_bytes, credit_budget, credit_explicit):
    """Jointly solve channel credit against the admitted slot/byte grant before seal.

    Pure and deterministic: recovery re-invokes with the original sealed inputs and
    compares the result against the sealed credit; it never re-solves a different
    layout or dynamically changes credit. The slot grant (``inflight_slots``) and
    byte grant (``inflight_bytes``) are checked together against the actual channel
    ``credit_budget`` ({rows, bytes}); credit is not an extra grant. Default credit
    may tighten to one consistent smaller grant shared by seal/router/InputGate;
    explicit credit the grant cannot honor is rejected before any source read. The
    credit floor never expands the admitted budget and no second grant is requested.
    ``inflight_slots=None`` is the original unbound path: legacy prefetch, credit
    unchanged."""
    if type(credit_budget) is not dict or set(credit_budget) != {"rows", "bytes"}:
        raise ReservationError("INVALID_SPEC", "credit_budget must name exactly rows and bytes")
    rows, byte_credit = credit_budget["rows"], credit_budget["bytes"]
    if type(rows) is not int or rows < 1 or type(byte_credit) is not int or byte_credit < 1:
        raise ReservationError("INVALID_SPEC", "credit rows and bytes must be positive integers")
    if type(credit_explicit) is not bool:
        raise ReservationError("INVALID_SPEC", "credit_explicit must be a bool")
    if inflight_slots is None:
        return {"prefetch": derive_prefetch(None), "credit_budget": {"rows": rows, "bytes": byte_credit}}
    if type(inflight_slots) is not int or inflight_slots <= 0:
        raise ReservationError("INVALID_SPEC", "admitted inflight slots must be a positive integer")
    if type(inflight_bytes) is not int or inflight_bytes <= 0:
        raise ReservationError("INVALID_SPEC", "admitted inflight bytes must be a positive integer")
    ceiling = min(inflight_slots, LEGACY_PREFETCH["max_pending"])
    if credit_explicit:
        if rows > ceiling:
            raise ReservationError("BUDGET_EXCEEDED",
                                   "explicit credit rows exceed the admitted prefetch ceiling; cannot expand grant",
                                   retriable=False)
        if byte_credit > inflight_bytes:
            raise ReservationError("BUDGET_EXCEEDED",
                                   "explicit credit bytes exceed the admitted inflight byte grant",
                                   retriable=False)
        solved_rows, solved_bytes = rows, byte_credit
    else:
        solved_rows, solved_bytes = min(rows, ceiling), min(byte_credit, inflight_bytes)
    prefetch = derive_prefetch(inflight_slots, max_pending_floor=solved_rows)
    return {"prefetch": prefetch, "credit_budget": {"rows": solved_rows, "bytes": solved_bytes}}


def graph_credit(declaration, *, bounds):
    credit = dict(declaration.get('credit_budget', {'rows': 64, 'bytes': 8 * 1024**2}))
    slots = declaration.get('prefetch_slots')
    solved = resolve_prefetch_credit(slots,
        inflight_bytes=max(bounds.max_row_bytes + 256, bounds.max_batch_bytes),
        credit_budget=credit, credit_explicit='credit_budget' in declaration)
    credit = solved['credit_budget']
    row_limit = bounds.max_pending_events
    byte_limit = min(bounds.max_resident_bytes, max(bounds.max_row_bytes + 256, bounds.max_batch_bytes * 4))
    if 'credit_budget' in declaration and (credit['rows'] > row_limit or credit['bytes'] > byte_limit):
        raise DataflowError('BUDGET_EXCEEDED', 'explicit graph credit exceeds the admitted channel grant')
    return {'rows': min(credit['rows'], row_limit), 'bytes': min(credit['bytes'], byte_limit)}


def specialize_graph_exchanges(graph, stages, exchanges, *, bounds):
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    edges = {edge.edge_id: edge for edge in graph.edges}
    result = []
    for exchange in exchanges:
        edge = edges[exchange.edge_id]
        incoming = nodes[edge.consumer].kernel.configuration.get('graph_route')
        outgoing = nodes[edge.producer].kernel.configuration.get('graph_route')
        if incoming is None and outgoing is None:
            result.append(exchange)
            continue
        declaration = incoming or outgoing
        credit = graph_credit(declaration, bounds=bounds)
        mode = declaration['exchange_mode']
        updates = {'mode': mode, 'credit_rows': credit['rows'], 'credit_bytes': credit['bytes'],
                   'storage_bytes': 0 if mode == 'memory_incremental' else bounds.max_spill_bytes,
                   'scope_id': 'scope-' + edge.edge_id if mode == 'finite_sealed' else None,
                   'reason': 'explicit graph adapter: original v3 routing and ACK'}
        if incoming is not None:
            route = incoming['routing']
            updates.update(consumer_partitions=owners[edge.consumer].partitions, routing=route,
                           keys=('graph_reader',) if route == 'target' else tuple(incoming['key_fields']) if route == 'hash' else ())
        else:
            reader = nodes[edge.consumer].kernel.configuration.get('graph_reader')
            if reader not in outgoing['reader_ids']:
                raise DataflowError('INVALID_CONTRACT', 'router edge has no declared branch')
            updates.update(producer_partitions=(reader,), consumer_partitions=owners[edge.consumer].partitions,
                           routing='forward', keys=())
        # Routing/partition overrides invalidate the old derived layout.
        # The original planner immediately re-derives all downstream facts.
        result.append(replace(exchange, distribution=None, **updates))
    return constrain_graph_storage(graph, tuple(result))


def constrain_graph_storage(graph, exchanges):
    """Preserve the declared per-channel limit after final transport selection.

    The run spill grant remains the additional aggregate ceiling. This function
    never replans historical channels or requires a worst-case row to fit.
    """
    declarations = {node.occurrence_id: node.kernel.configuration['graph_route']
                    for node in graph.nodes if 'graph_route' in node.kernel.configuration}
    if not any('storage_bytes' in value for value in declarations.values()):
        return exchanges
    edges = {edge.edge_id: edge for edge in graph.edges}
    result = []
    for exchange in exchanges:
        edge = edges[exchange.edge_id]
        declaration = declarations.get(edge.consumer) or declarations.get(edge.producer)
        if exchange.mode == 'memory_incremental' or declaration is None or 'storage_bytes' not in declaration:
            result.append(exchange)
            continue
        storage = min(exchange.storage_bytes, declaration['storage_bytes'])
        # Every native record frame is a JSON object. Even its empty envelope
        # needs two bytes; this is only a necessary lower bound, not a demand
        # to reserve the maximum permitted business-row size.
        if storage < len(b'{}'):
            raise DataflowError('BUDGET_EXCEEDED', 'graph storage budget cannot admit every declared channel')
        result.append(replace(exchange, storage_bytes=storage))
    return tuple(result)


def tighten_graph_credits(graph, exchanges, *, bounds):
    """Parking may change transport mode, never enlarge a graph input window."""
    declarations = [node.kernel.configuration['graph_route'] for node in graph.nodes
                    if 'graph_route' in node.kernel.configuration]
    if not declarations:
        return exchanges
    credit = graph_credit(declarations[0], bounds=bounds)
    routers = {node.occurrence_id for node in graph.nodes if 'graph_route' in node.kernel.configuration}
    routed = {edge.edge_id for edge in graph.edges if edge.producer in routers or edge.consumer in routers}
    explicit = declarations[0].get('prefetch_slots') is not None
    # The ordinary planner budgets durable reference windows independently of
    # a memory kernel's one-row input queue. Preserve that grant on unrelated
    # edges; an explicit graph prefetch cap applies to every branch edge.
    return tuple(replace(exchange,
        credit_rows=min(exchange.credit_rows, credit['rows']),
        credit_bytes=min(exchange.credit_bytes, credit['bytes']))
        if explicit or exchange.edge_id in routed else exchange for exchange in exchanges)


def pack_graph_residency(graph, stages, exchanges, residency, *, requested, hosts, bounds, policy,
                         source_domains=None, source_snapshots=()):
    """Keep affordable original memory edges under the sole native solver.

    The fallback first proves a legal durable plan. Deterministic, bounded
    proposals can only restore automatic upgrades of original memory edges;
    an infeasible proposal leaves that prior legal plan intact. No history is
    replanned here: this hook runs only while compiling a newly sealed plan.
    """
    if not any('graph_route' in node.kernel.configuration for node in graph.nodes):
        return exchanges, residency
    from .dataflow_place import solve_residency
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation, graph_workspace_bytes
    # The final compile re-proves the sealed plan with the publication
    # reservation. A proposal proved without it could pass here, then fail that
    # final proof and discard the legal durable plan it replaced.
    publication = graph_workspace_bytes(graph)
    reservation = PublicationReservation(graph, stages, bounds)
    originals = {edge.edge_id: edge for edge in requested}
    selected = exchanges
    attempts = 0
    for index, edge in enumerate(exchanges):
        original = originals[edge.edge_id]
        if (original.mode != 'memory_incremental' or edge.mode != 'durable_incremental'
                or 'requires_checkpointed_parking' not in edge.reason):
            continue
        if attempts >= 64:
            break
        attempts += 1
        proposed = tuple(original if i == index else value for i, value in enumerate(selected))
        try:
            candidate = solve_residency(stages, proposed, hosts=hosts, bounds=bounds,
                max_active_workers=policy.max_active_workers,
                max_cpu_millis=sealed_execution_ceilings(graph).get('cpu_millis'),
                publication_workspace_bytes=publication, publication_reservation=reservation,
                source_domains=source_domains, source_snapshots=source_snapshots)
        except DataflowError as error:
            if error.code != 'RESOURCE_INFEASIBLE':
                raise
        else:
            selected, residency = proposed, candidate
    return selected, residency
