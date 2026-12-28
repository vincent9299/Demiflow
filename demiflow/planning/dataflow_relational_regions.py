"""Choose finite relational fusion and place its sealed stages within the admitted grant."""
from dataclasses import replace

from ..execution.contracts.relational_region import (
    MAX_JOIN_DEPTH, describe_region, region_key_fields, region_resident_bytes,
)
from ..resources.contracts import ResourceProfile


def fuse_relational_regions(graph, stages, *, policy, bounds, hosts, snapshots=(), source_domains=None):
    from .dataflow_place import _source_hosts
    if not policy.fusion:
        return stages
    nodes = {n.occurrence_id: n for n in graph.nodes}
    order = {n.occurrence_id: i for i, n in enumerate(graph.nodes)}
    owners = {o: s for s in stages for o in s.occurrences}
    incoming, outgoing = {}, {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge)
        outgoing.setdefault(edge.producer, []).append(edge)
    fixed_lance = {snap.source_id for snap in snapshots if snap.kind == 'lance'
                   and type(snap.immutable_identity.get('version')) is int}
    def fixed_source(occurrence):
        while nodes[occurrence].kernel.kind == 'SelectColumnsOp':
            upstream = incoming.get(occurrence, ())
            if len(upstream) != 1:
                return False
            occurrence = upstream[0].producer
        return occurrence in fixed_lance

    used, replacements = set(), {}
    for node in reversed(graph.nodes):
        root = node.occurrence_id
        if root in used or node.kernel.kind not in ('join', 'reduce', 'groups'):
            continue
        chosen = {root}
        def visit(occ, depth):
            for edge in incoming.get(occ, ()):
                parent = nodes[edge.producer]
                next_depth = depth + (parent.kernel.kind == 'join')
                if (parent.occurrence_id in used or parent.kernel.kind != 'join'
                        or next_depth > MAX_JOIN_DEPTH or len(outgoing.get(edge.producer, ())) != 1
                        or tuple(parent.kernel.configuration['on']) != region_key_fields(nodes[occ], edge.input_port)):
                    continue
                chosen.add(edge.producer)
                visit(edge.producer, next_depth)
        visit(root, int(node.kernel.kind == 'join'))
        members = tuple(sorted(chosen, key=order.__getitem__))
        plan = describe_region(graph, members)
        if plan is None:
            continue
        selected = [owners[o] for o in members]
        if any(len(s.occurrences) != 1 or len(s.partitions) != 1
               or s.profile.limits or s.profile.requirements
               or set(s.profile.requests) - {'cpu_millis', 'memory_bytes'} for s in selected):
            continue
        resident = region_resident_bytes(plan, bounds)
        control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
        cpu = max(s.profile.requests['cpu_millis'] for s in selected)
        # The offset path has its own reservation and only fixed typed leaves.
        # Other regions use the ordinary bounded hash traversal.
        edges = {e.edge_id:e for e in graph.edges}
        if fixed_lance and all(fixed_source(edges[i.edge_id].producer) for i in plan.inputs):
            native = describe_region(graph, members, native_offsets=True)
            if native is not None:
                requested = region_resident_bytes(native, bounds)
                cpu_needed = max(cpu, 1000)
                if requested + control <= bounds.max_resident_bytes and any(
                        requested <= h.logical_resources.get('memory_bytes', 0)
                        and cpu_needed <= h.logical_resources.get('cpu_millis', h.logical_resources.get('cpu', 0)*1000)
                        for h in _source_hosts(hosts, members, source_domains)):
                    plan, resident, cpu = native, requested, cpu_needed
        if resident + control > bounds.max_resident_bytes or not any(
                resident <= h.logical_resources.get('memory_bytes', 0)
                and cpu <= h.logical_resources.get('cpu_millis', h.logical_resources.get('cpu', 0) * 1000)
                for h in _source_hosts(hosts, members, source_domains)):
            continue
        first = selected[0]
        replacements[first.stage_id] = replace(first, stage_id=plan.region_id,
            occurrences=members, partitions=(plan.region_id + '-p0',),
            profile=ResourceProfile(requests={'cpu_millis': cpu, 'memory_bytes': resident}),
            resident_bytes=resident, output_bytes=sum(s.output_bytes for s in selected),
            state_bytes=max(sum(s.state_bytes for s in selected), bounds.max_state_bytes if plan.ordered_groups else 0),
            kernel_refs=tuple(dict.fromkeys(k for s in selected for k in s.kernel_refs)))
        used.update(members)
    return tuple(replacements[s.stage_id] if s.stage_id in replacements else s
                 for s in stages if s.stage_id in replacements or not any(o in used for o in s.occurrences))


def place_join_probe(graph, snapshots, splits, stages, *, policy, bounds, hosts, source_domains=None):
    from .dataflow_place import _source_hosts
    from ..execution.contracts.relational_region import JOIN_PROBE_SUFFIX, JOIN_PROBE_WINDOW, fixed_join_inputs
    shape = fixed_join_inputs(graph)
    if not policy.fusion or not shape or len(splits) != 2 or {s.source_id for s in splits} != set(shape[:2]):
        return stages
    source = {snap.source_id:snap for snap in snapshots}
    left, right, _ = shape
    build = source[right].immutable_identity
    count = build.get('row_count', build.get('count'))
    scan = source[left].immutable_identity
    if (type(scan.get('version')) is not int or type(count) is not int or count > JOIN_PROBE_WINDOW // 192
            or any(s.locator.get('global_query') for s in splits)
            or any(len(s.partitions) != 1 or s.replica_target != 1 or s.profile.limits or s.profile.requirements
                   or set(s.profile.requests) - {'cpu_millis','memory_bytes'} for s in stages)):
        return stages
    resident = sum(s.resident_bytes for s in stages) + JOIN_PROBE_WINDOW
    cpu = max(s.profile.requests['cpu_millis'] for s in stages)
    control = min(bounds.max_control_bytes, bounds.max_resident_bytes // 8)
    if resident + control > bounds.max_resident_bytes or not any(
            h.logical_resources.get('memory_bytes', 0) >= resident and
            h.logical_resources.get('cpu_millis', h.logical_resources.get('cpu', 0)*1000) >= cpu for h in _source_hosts(hosts, (o for stage in stages for o in stage.occurrences), source_domains)):
        return stages
    marker = stages[0].stage_id + JOIN_PROBE_SUFFIX
    return (replace(stages[0], stage_id=marker, partitions=(marker + '-p0',),
        occurrences=tuple(n.occurrence_id for n in graph.nodes),
        profile=ResourceProfile(requests={'cpu_millis':cpu, 'memory_bytes':resident}),
        replica_min=1, replica_target=1, replica_max=1, resident_bytes=resident,
        output_bytes=sum(s.output_bytes for s in stages), state_bytes=sum(s.state_bytes for s in stages),
        kernel_refs=tuple(dict.fromkeys(ref for s in stages for ref in s.kernel_refs))),)


def _column_lineage(kernel, origins):
    """Map declared output names to their Lance inputs after a structural operation."""
    from collections.abc import Mapping

    if kernel.kind == 'SelectColumnsOp':
        names = kernel.configuration['columns']
        if len(set(names)) == len(names) and all(k in origins for k in names):
            return {k: origins[k] for k in names}
    elif kernel.kind == 'DropColumnsOp':
        names = kernel.configuration['columns']
        if all(k in origins for k in names):
            return {k: origin for k, origin in origins.items() if k not in names}
    elif kernel.kind == 'RenameColumnsOp':
        names = kernel.configuration['names']
        targets = [names.get(k, k) for k in origins] if isinstance(names, Mapping) else names
        if len(targets) == len(origins) and len(set(targets)) == len(targets):
            return dict(zip(targets, origins.values()))
    elif kernel.kind == 'LimitOp':
        return origins
    return None


def _build_read_columns(source, names, nodes, outgoing, build_path):
    structural = {'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp', 'LimitOp'}
    if len(set(names)) != len(names):
        return {}
    required, projections = set(), []
    pending = [(source, dict(zip(names, names)))]
    while pending:
        current, origins = pending.pop()
        for edge in outgoing.get(current, ()):
            node = nodes[edge.consumer]
            if node.kernel.kind == 'exclude_keys' and edge.input_port == 'right':
                keys = node.kernel.configuration['on']
                if any(k not in origins for k in keys):
                    return {}
                required.update(origins[k] for k in keys)
            elif node.occurrence_id in build_path and node.kernel.kind in structural:
                outputs = _column_lineage(node.kernel, origins)
                if outputs is None:  # Keep the original missing-column/rename failure.
                    return {}
                projections.append((node, origins, outputs))
                pending.append((node.occurrence_id, outputs))
            else:
                # An unknown callback or unrelated consumer sees its full input.
                required.update(origins.values())
    if not required or len(required) == len(names):
        return {}
    return _field_bindings(source, names, required, projections)


def _field_bindings(source, names, required, projections):
    bindings = {source: {'read_columns': [name for name in names if name in required]}}
    bindings.update(_projection_bindings(required, projections))
    return bindings


def _projection_bindings(required, projections):
    bindings = {}
    for node, inputs, outputs in projections:
        kind, config = node.kernel.kind, node.kernel.configuration
        if kind == 'LimitOp':
            continue
        if kind == 'DropColumnsOp':
            # Presence was checked using the original fixed schema. A pruned
            # column need not be fetched solely to test its name in every row.
            columns = [k for k in config['columns'] if inputs[k] in required]
        else:
            columns = [name for name, origin in outputs.items() if origin in required]
        if kind == 'RenameColumnsOp':
            # Positional renames retain the relative order of surviving slots.
            # A mapping also becomes this already resolved list of output names.
            bindings[node.occurrence_id] = {'column_binding': columns}
        elif columns != list(config['columns']):
            bindings[node.occurrence_id] = {'column_binding': columns}
    return bindings


def source_read_bindings(graph, snapshots, *, bounds):
    """Bind physical columns at the original source, leaving graph and snapshot intact."""
    from ..execution.contracts.record_schema import KEY, decode

    if graph.jobs:
        return {}
    if any(node.kernel.kind == 'exclude_keys' for node in graph.nodes):
        scan_columns = (
            (source.source_id, decode(source.immutable_identity[KEY], bounds=bounds).names)
            for source in snapshots
            if source.kind == 'lance' and KEY in source.immutable_identity
            and source.immutable_identity['query']['kind'] == 'scan'
        )
        return _exclusion_read_bindings(graph, scan_columns)

    if not snapshots or len(snapshots) > 2 or any(s.kind != 'lance' for s in snapshots):
        return {}
    # A later projection can narrow an earlier Select even further. Keep the
    # direct rule for its original callback and early-stop shapes.
    if any(n.kernel.kind in ('SelectColumnsOp', 'DropColumnsOp') for n in graph.nodes):
        return (_structural_projection(graph, snapshots, bounds)
                or _direct_projection(graph, snapshots, bounds))
    return {}


def _direct_projection(graph, snapshots, bounds):
    # Only a single direct projection may narrow the reader. Downstream
    # transformations still receive its original ordered result. Never infer
    # column dependencies by examining a callback or a different branch.
    if (len(snapshots) != 1 or snapshots[0].kind != 'lance' or len(graph.terminals) != 1
            or graph.sources != (snapshots[0].source_id,) or len(graph.edges) != len(graph.nodes) - 1
            or graph.value_edges):
        return {}
    nodes = {node.occurrence_id: node for node in graph.nodes}
    source, terminal = graph.sources[0], graph.terminals[0]
    outgoing = {edge.producer: edge.consumer for edge in graph.edges}
    if (len(outgoing) != len(graph.edges) or nodes[source].kernel.kind != 'lance'
            or nodes[terminal].kernel.kind not in ('iter_rows', 'take', 'take_all', 'run')
            or any('graph_route' in n.kernel.configuration for n in graph.nodes)
            or any(e.output_port != 'main' or e.input_port != 'main' for e in graph.edges)):
        return {}
    project = nodes.get(outgoing.get(source))
    if (project is None or project.kernel.kind != 'SelectColumnsOp' or project.kernel.effect != 'pure'
            or any(n.kind == 'transform' and n.kernel.kind not in (
                'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp', 'MapOp', 'FilterOp') for n in graph.nodes)):
        return {}
    from ..execution.compiler_support.dataflow_native import fixed_scan_projection
    columns = fixed_scan_projection(snapshots[0], project.kernel.configuration['columns'], bounds=bounds)
    return {source: {'read_columns': columns}} if columns else {}


def _field_path(start, origins, links, nodes, remaining):
    """Resolve the original ordered schema before dropping any physical input."""
    from .dataflow_fusion import _FIELD_OPS
    steps = []
    edge = links[start]
    while nodes[edge.consumer].kernel.kind in _FIELD_OPS:
        node = nodes[edge.consumer]
        remaining -= len(origins)
        if remaining < 0 or edge.input_port != 'main' or node.kernel.effect != 'pure' or not origins:
            return None
        outputs = _column_lineage(node.kernel, origins)
        if not outputs:
            return None
        steps.append((node, origins, outputs))
        origins = outputs
        edge = links[edge.consumer]
    return edge, origins, steps, remaining


def _structural_projection(graph, snapshots, bounds):
    """Push a proved field subset through a single-use chain, up to one finite boundary."""
    from ..execution.compiler_support.dataflow_native import fixed_scan_schema
    from ..execution.contracts.recovery_contract import document, RecoveryContractError
    from .dataflow_fusion import _FIELD_OPS, _whole_write

    if (len(graph.terminals) != 1 or graph.value_edges
            or set(graph.sources) != {s.source_id for s in snapshots}
            or len(graph.edges) != len(graph.nodes) - 1):
        return {}
    nodes = {n.occurrence_id: n for n in graph.nodes}
    links = {e.producer: e for e in graph.edges}
    if (len(links) != len(graph.edges) or any(e.output_port != 'main' for e in graph.edges)
            or any('graph_route' in n.kernel.configuration or n.kernel.configuration.get('task_group')
                   or n.kind == 'transform' and n.kernel.kind not in _FIELD_OPS
                   and n.kernel.kind not in ('join', 'RepartitionOp', 'WriteOp') for n in graph.nodes)):
        return {}
    terminal, = graph.terminals
    if nodes[terminal].kernel.kind not in ('run', 'iter_rows', 'take_all'):
        return {}
    paths = {}
    end = None
    remaining = min(bounds.max_nodes, 65536)
    for snap in snapshots:
        schema = fixed_scan_schema(snap, bounds=bounds)
        if schema is None:
            return {}
        path = _field_path(snap.source_id, {k: k for k in schema.names}, links, nodes, remaining)
        if not path:
            return {}
        edge, origins, steps, remaining = path
        if edge.input_port in paths or end is not None and edge.consumer != end:
            return {}
        end = edge.consumer
        paths[edge.input_port] = (snap.source_id, schema, origins, steps)
    suffix = []
    if nodes[end].kernel.kind in ('join', 'RepartitionOp'):
        relation = _relation_columns(nodes[end].kernel, paths, bounds)
        if not relation:
            return {}
        schema, keys = relation
        path = _field_path(end, {k: k for k in schema.names}, links, nodes, remaining)
        if not path:
            return {}
        edge, fields, suffix, remaining = path
        if not suffix or edge.input_port != 'main' or not _original_fields_fit(schema, suffix, bounds):
            return {}
        # A non-key name belongs to exactly one port. Shared keys must
        # survive on both inputs even when the output immediately drops them.
        live = set(fields.values()) | keys
        needed = {port: live & names.keys() for port, (_, _, names, _) in paths.items()}
        end = edge.consumer
    elif set(paths) == {'main'}:
        _, _, fields, _ = paths['main']
        needed = {'main': fields.keys()}
    else:
        return {}
    if _whole_write(nodes[end].kernel) and nodes[terminal].kernel.kind == 'run':
        end = links[end].consumer
    if end != terminal:
        return {}

    result = {}
    for port, (source, schema, origins, steps) in paths.items():
        required = {origins[name] for name in needed[port]}
        if not required or len(required) == len(schema):
            continue
        if not _original_fields_fit(schema, steps, bounds):
            return {}
        result.update(_field_bindings(source, schema.names, required, steps))
    if result:
        if suffix:
            result.update(_projection_bindings(live, suffix))
        # The complete map is optional and must fit alongside the envelope.
        # The admitted structural shapes carry no generated seeds or service bindings.
        capacity = min(bounds.max_control_bytes, bounds.max_state_bytes) - 1024
        if capacity <= 0:
            return {}
        try:
            document(result, capacity)
        except RecoveryContractError:
            return {}
    return result


def _original_fields_fit(schema, steps, bounds):
    """Only a rename can increase the original per-row field-name footprint."""
    import pyarrow as pa
    from ..execution.compiler_support.dataflow_native import fixed_row_fits
    for node, _, fields in steps:
        if node.kernel.kind == 'RenameColumnsOp':
            if not all(name.isidentifier() for name in fields):
                return False
            row = pa.schema([schema.field(origin).with_name(name) for name, origin in fields.items()])
            if not fixed_row_fits(row, bounds=bounds):
                return False
    return True


def _relation_columns(kernel, paths, bounds):
    """Resolve the full output namespace and original keys before pruning either side."""
    import pyarrow as pa
    from ..execution.compiler_support.dataflow_native import fixed_row_fits
    c = kernel.configuration
    if kernel.kind == 'RepartitionOp':
        keys = set(c.get('keys') or ())
        if set(paths) != {'main'} or not keys or not c.get('shuffle') or c.get('sort'):
            return None
        _, schema, origins, _ = paths['main']
        if not keys <= origins.keys():
            return None
        fields = [schema.field(origin).with_name(name) for name, origin in origins.items()]
        return pa.schema(fields), keys
    keys = tuple(c.get('on') or ())
    if (set(paths) != {'left', 'right'} or c.get('kind') != 'keyed' or c.get('how') != 'inner'
            or not keys or len(set(keys)) != len(keys) or tuple(c.get('right_on') or keys) != keys):
        return None
    _, ls, left, _ = paths['left']
    _, rs, right, _ = paths['right']
    # Removing even an unused name can hide a suffix collision in merge_join_rows.
    if (left.keys() & right.keys() != set(keys)
            or any(not pa.types.is_integer(ls.field(left[k]).type)
                   or ls.field(left[k]).type != rs.field(right[k]).type for k in keys)):
        return None
    fields = [ls.field(origin).with_name(name) for name, origin in left.items()]
    fields.extend(rs.field(origin).with_name(name) for name, origin in right.items() if name not in left)
    if len(fields) * 64 > min(bounds.max_nodes, 65536) or not fixed_row_fits(pa.schema(fields), bounds=bounds):
        return None
    return pa.schema(fields), set(keys)


def _exclusion_read_bindings(graph, scan_columns):
    """Plan finite build-side column reads without evaluating a source or callable."""
    nodes = {n.occurrence_id: n for n in graph.nodes}
    incoming, outgoing = {}, {}
    build_path = set()
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge.producer)
        outgoing.setdefault(edge.producer, []).append(edge)
        if nodes[edge.consumer].kernel.kind == 'exclude_keys' and edge.input_port == 'right':
            build_path.add(edge.producer)
    # Follow only ordinary unary links; joins, jobs and forks into unrelated
    # consumers never acquire an implicit right-key-only interpretation.
    pending = list(build_path)
    while pending:
        current = pending.pop()
        parents = incoming.get(current, ())
        if nodes[current].kind == 'transform' and len(parents) == 1 and parents[0] not in build_path:
            build_path.add(parents[0])
            pending.append(parents[0])
    bindings = {}
    for source, names in scan_columns:
        if source in build_path:
            bindings.update(_build_read_columns(source, names, nodes, outgoing, build_path))
    return bindings


def place_key_exclusion(graph, snapshots, splits, stages, *, policy, bounds, hosts, source_domains=None):
    """Reserve key workspace for the proved co-located, fixed-source selection."""
    from .dataflow_place import _source_hosts
    import pyarrow as pa
    from ..execution.contracts.record_schema import KEY, decode
    from ..execution.contracts.relational_region import (
        KEY_BATCH_ARROW_SUFFIX, KEY_SET_WINDOW, fixed_key_inputs,
    )

    shape = fixed_key_inputs(graph)
    if not policy.fusion or not shape or len(splits) != 2:
        return stages
    sources = set(shape[:2])
    fixed = {snapshot.source_id: snapshot for snapshot in snapshots if snapshot.kind == 'lance'
             and type(snapshot.immutable_identity.get('version')) is int and KEY in snapshot.immutable_identity}
    if (not sources <= fixed.keys() or {split.source_id for split in splits} != sources
            or any(split.locator.get('global_query') for split in splits)
            or not stages or not all(
                stage.replica_target == 1 and len(stage.partitions) == 1 and not stage.profile.limits
                and not stage.profile.requirements and not set(stage.profile.requests) - {'cpu_millis', 'memory_bytes'}
                for stage in stages)):
        return stages
    exclusion = next(node.kernel for node in graph.nodes if node.occurrence_id == shape[3])
    field = exclusion.configuration['on'][0]
    schemas = [decode(fixed[source].immutable_identity[KEY], bounds=bounds) for source in shape[:2]]
    if any(schema.get_field_index(field) == -1 for schema in schemas):
        return stages
    left_type, right_type = (schema.field(field).type for schema in schemas)
    if left_type != right_type or not pa.types.is_integer(left_type):
        return stages

    total = sum(stage.resident_bytes for stage in stages) + KEY_SET_WINDOW
    cpu = max(1000, *(stage.profile.requests['cpu_millis'] for stage in stages))
    control = min(bounds.max_control_bytes, bounds.max_resident_bytes // 8)
    if total + control > bounds.max_resident_bytes or not any(
            host.logical_resources.get('memory_bytes', 0) >= total
            and host.logical_resources.get('cpu_millis', host.logical_resources.get('cpu', 0) * 1000) >= cpu
            for host in _source_hosts(hosts, (o for stage in stages for o in stage.occurrences), source_domains)):
        return stages
    marker = stages[0].stage_id + KEY_BATCH_ARROW_SUFFIX
    return (replace(stages[0], stage_id=marker, partitions=(marker + '-p0',),
                    occurrences=tuple(node.occurrence_id for node in graph.nodes),
                    profile=ResourceProfile(requests={'cpu_millis': cpu, 'memory_bytes': total}),
                    replica_min=1, replica_target=1, replica_max=1, resident_bytes=total,
                    output_bytes=sum(stage.output_bytes for stage in stages),
                    state_bytes=sum(stage.state_bytes for stage in stages),
                    kernel_refs=tuple(dict.fromkeys(
                        ref for stage in stages for ref in stage.kernel_refs))),)


def place_typed_join(graph, snapshots, splits, stages, *, policy, bounds, hosts, source_domains=None):
    """Choose the bounded typed join from fixed source declarations."""
    from .dataflow_place import _source_hosts
    from ..execution.contracts.record_schema import KEY, decode
    from ..execution.contracts.relational_region import TYPED_JOIN_SUFFIX, TYPED_JOIN_WINDOW
    from ..operators.typed_join import supports_typed_join_key

    if (not policy.fusion or graph.jobs or len(graph.sources) != 2 or len(graph.terminals) != 1
            or len(splits) != 2 or {s.source_id for s in splits} != set(graph.sources)
            or any(s.locator.get('global_query') for s in splits)):
        return stages
    nodes = {n.occurrence_id: n for n in graph.nodes}
    joins = [n for n in graph.nodes if n.kernel.kind == 'join']
    structural = {'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp', 'LimitOp'}
    if (len(joins) != 1 or any(n.kind not in ('source', 'terminal') and n.kernel.kind not in
            structural | {'join'} for n in graph.nodes) or any(n.kind != 'terminal' and n.kernel.effect != 'pure' for n in graph.nodes)):
        return stages
    incoming, outgoing = {}, {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge)
        outgoing.setdefault(edge.producer, []).append(edge)
    if any(len(edges) != 1 for edges in outgoing.values()):
        return stages
    schemas = {}
    for source in snapshots:
        value = source.immutable_identity.get(KEY)
        if (source.kind not in ('file', 'lance') or value is None
                or source.kind == 'file' and source.immutable_identity.get('format') != 'csv'):
            return stages
        schema = decode(value, bounds=bounds)
        if len(schema.names) != len(set(schema.names)):
            return stages
        schemas[source.source_id] = {field.name: field.type for field in schema}
    # Only the paths before the join need a declared schema. After the join,
    # original row operators retain their missing-column/error timing.
    def columns(occ):
        if occ in schemas:
            return schemas[occ]
        edges = incoming.get(occ, ())
        if len(edges) != 1 or nodes[occ].kernel.kind not in structural:
            return None
        base = columns(edges[0].producer)
        return None if base is None else _column_lineage(nodes[occ].kernel, base)
    join = joins[0]
    parents = {e.input_port: e.producer for e in incoming.get(join.occurrence_id, ())}
    if set(parents) != {'left', 'right'}:
        return stages
    left, right = columns(parents['left']), columns(parents['right'])
    cfg = join.kernel.configuration
    lk, rk = tuple(cfg['on']), tuple(cfg.get('right_on') or cfg['on'])
    if (left is None or right is None or len(lk) != len(rk) or not lk
            or any(k not in left or r not in right or left[k] != right[r] or not supports_typed_join_key(left[k])
                   for k, r in zip(lk, rk))
            or any(len(s.partitions) != 1 or s.replica_target != 1 or s.profile.limits or s.profile.requirements
                   or set(s.profile.requests) - {'cpu_millis', 'memory_bytes'} for s in stages)):
        return stages
    resident = sum(s.resident_bytes for s in stages) + TYPED_JOIN_WINDOW
    cpu = max(1000, *(s.profile.requests['cpu_millis'] for s in stages))
    control = min(bounds.max_control_bytes, bounds.max_resident_bytes // 8)
    if resident + control > bounds.max_resident_bytes or not any(
            h.logical_resources.get('memory_bytes', 0) >= resident and
            h.logical_resources.get('cpu_millis', h.logical_resources.get('cpu', 0) * 1000) >= cpu for h in _source_hosts(hosts, (o for stage in stages for o in stage.occurrences), source_domains)):
        return stages
    marker = stages[0].stage_id + TYPED_JOIN_SUFFIX
    return (replace(stages[0], stage_id=marker, partitions=(marker + '-p0',),
        occurrences=tuple(n.occurrence_id for n in graph.nodes),
        profile=ResourceProfile(requests={'cpu_millis': cpu, 'memory_bytes': resident}),
        replica_min=1, replica_target=1, replica_max=1, resident_bytes=resident,
        output_bytes=sum(s.output_bytes for s in stages), state_bytes=sum(s.state_bytes for s in stages),
        kernel_refs=tuple(dict.fromkeys(ref for s in stages for ref in s.kernel_refs))),)
