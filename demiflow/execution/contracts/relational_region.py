"""Persistent shape and resident limits of a sealed relational region and its reducers."""
from dataclasses import dataclass

from .dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity

PREFIX = 'relational-v1-'
SQL_PREFIX = PREFIX + 'sql1-'
OFFSET_PREFIX = PREFIX + 'offset1-'
KEY_SQL_SUFFIX = '-key-sql1'
KEY_BATCH_SQL_SUFFIX = '-batches' + KEY_SQL_SUFFIX
KEY_BATCH_ARROW_SUFFIX = '-batches-key-set1'
# Separate from the v3 Python row/codec window. The child imports Arrow and
# DataFusion, processes only bounded keys/offsets, and never owns business rows.
SQL_CHILD_RSS = 256 << 20
SQL_PARENT_WINDOW = 64 << 20
OFFSET_WINDOW = 64 << 20
KEY_SET_WINDOW = 32 << 20
TYPED_JOIN_SQL_SUFFIX = '-typed-join1'
TYPED_JOIN_SUFFIX = '-typed-join-arrow1'
TYPED_JOIN_WINDOW = 64 << 20
MAX_JOIN_DEPTH = 2
REDUCER_MEMORY_FIELD = 'reducer_memory_v1'


def selection_wire_bytes(child_rss):
    """Anonymous IPC allowance for a compact key binding or its selection bitmap."""
    return min(child_rss // 8, SQL_PARENT_WINDOW // 2)


JOIN_PROBE_SUFFIX = '-join-probe1'
JOIN_PROBE_WINDOW = 1 << 20


def fixed_join_inputs(graph):
    """A pinned left probe and a complete right input feed exactly one inner/semi join."""
    if len(graph.sources) != 2 or len(graph.terminals) != 1 or graph.jobs:
        return None
    nodes = {n.occurrence_id:n for n in graph.nodes}
    join = next((n for n in graph.nodes if n.kernel.kind == 'join'), None)
    if join is None:
        return None
    spec = join.kernel
    if (any(n.kernel.effect != 'pure' for n in graph.nodes)
            or spec.configuration.get('how') not in ('inner','semi') or not spec.configuration.get('small_right_index')
            or len(spec.configuration['on']) != 1):
        return None
    incoming = {e.input_port:e.producer for e in graph.edges if e.consumer == join.occurrence_id}
    if set(incoming) != {'left','right'}:
        return None
    left, right = incoming['left'], incoming['right']
    if (set(graph.sources) != {left,right} or nodes[left].kernel.kind != 'lance'
            or nodes[right].kernel.kind not in ('items','range','materialized')
            or len(nodes) != 4 or len(graph.edges) != 3
            or not any(e.producer == join.occurrence_id and e.consumer == graph.terminals[0] for e in graph.edges)):
        return None
    return left, right, join.occurrence_id


def fixed_key_inputs(graph):
    """Exact two-scan anti join with an unmodified stream of surviving left rows."""
    if len(graph.sources) != 2 or len(graph.terminals) != 1 or graph.jobs:
        return None
    nodes = {n.occurrence_id: n for n in graph.nodes}
    terminal = graph.terminals[0]
    terminal_spec = nodes[terminal].kernel
    if (terminal_spec.kind != 'iter_rows' or terminal_spec.configuration.get('arguments', {}).get(
            'native_execution_limits')):
        return None
    incoming = {node: {e.input_port: e.producer for e in graph.edges if e.consumer == node}
                for node in nodes}
    parents = list(incoming[terminal].values())
    if len(parents) != 1:
        return None
    exclude = parents[0]
    spec = nodes[exclude].kernel
    if spec.kind != 'exclude_keys' or set(incoming[exclude]) != {'left', 'right'}:
        return None
    left, project = incoming[exclude]['left'], incoming[exclude]['right']
    keys = tuple(spec.configuration['on'])
    right_parents = list(incoming[project].values())
    if (len(keys) != 1 or len(right_parents) != 1 or nodes[project].kernel.kind != 'SelectColumnsOp'
            or tuple(nodes[project].kernel.configuration.get('columns', ())) != keys
            or spec.configuration.get('lance_key_source') != left):
        return None
    right = right_parents[0]
    if (set(graph.sources) != {left, right} or len(nodes) != 5 or len(graph.edges) != 4
            or not all(nodes[src].kernel.kind == 'lance' for src in (left,right))):
        return None
    return left, right, project, exclude, terminal


def reducer_contract(spec):
    value = spec.configuration.get(REDUCER_MEMORY_FIELD)
    if value is None:
        return None
    expected = {'version', 'initial_bytes', 'initial_copy_bytes', 'copy_workspace_bytes',
                'state_resident_bytes', 'inspection_bytes', 'inspection_nodes'}
    if (set(value) != expected or value['version'] != 1
            or any(type(v) is not int or v < 0 for v in value.values())
            or min(value['state_resident_bytes'],value['inspection_bytes'],value['inspection_nodes']) < 1):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Invalid sealed reducer resident contract')
    return value


def reducer_resident_bytes(value, bounds, *, join_depth=None):
    """Maximum of disjoint build/hydrate/fold/copy/output phases, not their sum."""
    row, batch = bounds.max_row_bytes, bounds.max_batch_bytes
    initial, state = value['initial_bytes'], value['state_resident_bytes']
    hydrate = batch + ((join_depth + 1) if join_depth is not None else 2) * row
    build = 8 * row + hydrate
    fold = max(hydrate + row + state,            # next row + saved group key/state
               3 * row + 2 * state,             # row/two group keys + old/new state
               3 * row + state + max(state, bounds.max_state_bytes),
               3 * row + value['initial_copy_bytes'] + value['copy_workspace_bytes'],
               batch + 4 * row + state)         # next group row + final output/codec
    return initial + value['inspection_bytes'] + max(build, 7 * row + fold)


# A join or reducer kernel may run below its maximum-row window; the planner then
# seals its smallest window as ``codec_min_bytes`` and its grant counts actual bytes.
MEASURED_KINDS = frozenset({'join', 'reduce'})


def join_resident_bytes(bounds):
    """Full join window: one input batch and six maximum rows."""
    return bounds.max_batch_bytes + 6 * bounds.max_row_bytes


def relational_full_bytes(kernel, bounds):
    """The preferred (maximum-row) window of a join or reducer kernel."""
    if kernel.kind == 'reduce':
        return reducer_resident_bytes(reducer_contract(kernel), bounds)
    return join_resident_bytes(bounds)


def relational_floor_bytes(kernel, bounds):
    """Smallest measured window: one input batch and one row.

    A reducer also keeps its sealed initial and inspection windows, and its state
    share (an eighth of the rest, see ``measured_reducer_shares``) must hold a
    copy of the initial accumulator.
    """
    base = bounds.max_batch_bytes + bounds.max_row_bytes
    if kernel.kind == 'reduce':
        value = reducer_contract(kernel)
        return value['initial_bytes'] + value['inspection_bytes'] + max(base, 8 * value['initial_copy_bytes'])
    return base


def measured_reducer_shares(value, grant):
    """Split a measured reducer grant into its ordering and state windows.

    After the sealed initial and inspection windows, half orders the input. A
    quarter of the other half is the state: its old and new copies and the
    encoding of its output fit beside the merge readers (three quarters of the
    ordering window) that stay live while a finished group waits downstream.
    """
    available = grant - value['initial_bytes'] - value['inspection_bytes']
    order = available // 2
    return order, (available - order) // 4


def owns_member_windows(stage):
    """A sealed relational region or native relational placement sizes its members itself."""
    return stage.stage_id.startswith(PREFIX) or stage.stage_id.endswith(
        (KEY_SQL_SUFFIX, TYPED_JOIN_SQL_SUFFIX, TYPED_JOIN_SUFFIX, KEY_BATCH_ARROW_SUFFIX, JOIN_PROBE_SUFFIX))


def measured_relational_windows(graph, physical):
    """(occurrence, kind, granted, preferred) of each join or reducer granted less than its full window."""
    kernels = {node.occurrence_id: node.kernel for node in graph.nodes}
    result = []
    for stage in physical.stages:
        for occurrence, granted in sorted((stage.kernel_memory_bytes or {}).items()):
            kernel = kernels[occurrence]
            if kernel.kind in MEASURED_KINDS and 'codec_min_bytes' in kernel.configuration:
                preferred = kernel.profile.requests['memory_bytes']
                if granted < preferred:
                    result.append((occurrence, kernel.kind, granted, preferred))
    return tuple(result)


@dataclass(frozen=True)
class RelationalRegionInput:
    edge_id: str
    consumer: str
    port: str
    fields: tuple[str, ...]


@dataclass(frozen=True)
class RelationalRegionPlan:
    region_id: str
    occurrences: tuple[str, ...]
    exit_occurrence: str
    inputs: tuple[RelationalRegionInput, ...]
    internal_edges: tuple[str, ...]
    join_depth: int
    ordered_groups: bool
    reducer_memory: tuple[tuple[str,int], ...] = ()
    group_batch_rows: int = 0
    sql_offsets: bool = False
    native_offsets: bool = False

    def group_batch_bytes(self, bounds):
        # Like an output Record, the whole batch is subject to one row ceiling.
        # Allocate up to eight row windows for the decoded Python containers.
        return min(self.group_batch_rows, 8) * bounds.max_row_bytes


def region_key_fields(node, port):
    config = node.kernel.configuration
    return tuple(config.get('right_on') or config['on']) if port == 'right' else tuple(config['on'])


def describe_region(graph, members, *, sql_offsets=False, native_offsets=False):
    nodes = {n.occurrence_id: n for n in graph.nodes}
    selected = set(members)
    incoming = {occ: [] for occ in members}
    outgoing = {occ: [] for occ in members}
    for edge in graph.edges:
        if edge.consumer in selected:
            incoming[edge.consumer].append(edge)
        if edge.producer in selected:
            outgoing[edge.producer].append(edge)
    exits = [occ for occ in members if not any(e.consumer in selected for e in outgoing[occ])]
    if len(exits) != 1 or len(members) < 2:
        return None
    terminal = exits[0]
    if any(nodes[o].kernel.kind not in ('join', 'reduce', 'groups') for o in members):
        return None
    if any(nodes[o].kernel.kind in ('reduce', 'groups') and o != terminal for o in members):
        return None
    depth, external, inner = {}, [], []
    for occ in members:
        node = nodes[occ]
        if (node.kernel.effect != 'pure' or node.kernel.resource_role != 'cpu'
                or not node.kernel.inputs or any(p.requirement != 'finite_complete' for p in node.kernel.inputs)
                or node.kernel.profile.limits or node.kernel.profile.requirements
                or set(node.kernel.profile.requests) - {'cpu_millis', 'memory_bytes'}):
            return None
        if occ != terminal and (len(outgoing[occ]) != 1 or outgoing[occ][0].consumer not in selected):
            return None
        parents = []
        for edge in incoming[occ]:
            fields = region_key_fields(node, edge.input_port)
            if edge.producer in selected:
                producer = nodes[edge.producer]
                if producer.kernel.kind != 'join' or tuple(producer.kernel.configuration['on']) != fields:
                    return None
                if edge.producer not in depth:
                    return None
                parents.append(depth[edge.producer])
                inner.append(edge.edge_id)
            else:
                external.append(RelationalRegionInput(edge.edge_id, occ, edge.input_port, fields))
        depth[occ] = max(parents, default=0) + (node.kernel.kind == 'join')
    maximum = max(depth.values())
    if not 1 <= maximum <= MAX_JOIN_DEPTH:
        return None
    if sql_offsets or native_offsets:
        if (len(members) != 2 or maximum != 2 or len(inner) != 1
                or not any(e.consumer == terminal and e.input_port == 'left' and e.edge_id in inner
                           for e in incoming[terminal])
                or any(nodes[o].kernel.kind != 'join' or
                       nodes[o].kernel.configuration.get('how', 'inner') not in ('left', 'inner') for o in members)):
            return None
    payload = ['relational-region-v1', members, terminal,
               [(x.edge_id, x.consumer, x.port, x.fields) for x in external], inner, maximum]
    memory = reducer_contract(nodes[terminal].kernel) if nodes[terminal].kernel.kind == 'reduce' else None
    if nodes[terminal].kernel.kind == 'reduce' and memory is None:
        return None
    group_rows = 0
    if nodes[terminal].kernel.kind == 'groups':
        group_rows = nodes[terminal].kernel.configuration.get('max_rows', 32)
        if type(group_rows) is not int or group_rows < 1:
            return None
        payload.append(['group-batches-v1', group_rows])
    if memory is not None:
        payload.append(['reducer-memory-v1',dict(memory)])
    if sql_offsets:
        payload.append(['offset-sql-v1', SQL_CHILD_RSS, SQL_PARENT_WINDOW])
    if native_offsets:
        payload.append(['offset-native-v1', OFFSET_WINDOW])
    prefix = SQL_PREFIX if sql_offsets else OFFSET_PREFIX if native_offsets else PREFIX
    return RelationalRegionPlan(prefix + identity(payload), tuple(members), terminal,
                                tuple(external), tuple(inner), maximum,
                                nodes[terminal].kernel.kind in ('reduce', 'groups'),
                                tuple(sorted(memory.items())) if memory is not None else (), group_rows,
                                sql_offsets, native_offsets)


def interpret_region(graph, stage):
    if not stage.stage_id.startswith(PREFIX):
        return None
    if any(n.occurrence_id in stage.occurrences and n.kernel.kind == 'reduce'
           and reducer_contract(n.kernel) is None for n in graph.nodes):
        raise DataflowError('INCOMPATIBLE_HISTORY',
            'sealed relational region predates its reducer resident declaration; cannot infer a new grant')
    plan = describe_region(graph, stage.occurrences, sql_offsets=stage.stage_id.startswith(SQL_PREFIX),
                           native_offsets=stage.stage_id.startswith(OFFSET_PREFIX))
    if plan is None or plan.region_id != stage.stage_id or len(stage.partitions) != 1:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'sealed relational region differs from original graph')
    return plan


def region_resident_bytes(plan, bounds):
    # Only references (not hydrated parent rows) are retained between joins.
    # Hydration has at most depth+1 input/result rows, two codec/copy rows and
    # one output handoff. Input preparation reuses that window sequentially.
    # One bounded index and traversal metadata use the remaining fixed window.
    metadata = min(4 * 1024**2, max(4096,
        min(bounds.max_control_bytes, bounds.max_resident_bytes) // 16))
    if plan.group_batch_rows:
        # Group output must itself fit one Record. The bounded key/offset
        # sort and rehydration coexist with the retained group and codec.
        row = bounds.max_row_bytes
        hydrate = bounds.max_batch_bytes + (plan.join_depth + 1) * row
        retained_batch = plan.group_batch_bytes(bounds)
        return metadata + max(8 * row + hydrate,  # build bounded key/offset sort
            7 * row + retained_batch + max(hydrate, bounds.max_batch_bytes + 3 * row))
    if plan.ordered_groups:
        return reducer_resident_bytes(dict(plan.reducer_memory),bounds,join_depth=plan.join_depth)
    rows = bounds.max_batch_bytes + (plan.join_depth + 4) * bounds.max_row_bytes + metadata
    if plan.sql_offsets:
        return rows + SQL_CHILD_RSS + SQL_PARENT_WINDOW
    return rows + (OFFSET_WINDOW if plan.native_offsets else 0)
