"""Memory budgets of a newly compiled plan.

What each node may keep resident, and how optional codec room is shared when
the nodes that run together would otherwise not fit. This is arithmetic over
``Bounds`` and already built kernels; it never executes a source, a UDF or an
actor, and it is applied only while compiling a new plan. A sealed plan keeps
the profiles it was sealed with and is never passed through this module.

The capture in ``dataflow_compile`` decides the shape of the graph. This module
decides the sizes:

* ``payload_workspace`` / ``default_profile``  the default working set of a node;
* ``relational_profile``                       join copy and reducer working sets;
* ``terminal_budget``                          the generic terminal payload and index windows;
* ``codec_window`` / ``declare_codec_windows``     the proven working range of a kernel;
* ``allocate_workspace_slack``                    grants within each selected physical group.
"""
from __future__ import annotations

from dataclasses import replace
from typing import Mapping, NamedTuple
from types import MappingProxyType

from ..data.plan import LogicalOp
from ..execution.contracts.dataflow import Bounds
from ..execution.contracts.dataflow_errors import DataflowError
from ..resources.contracts import ResourceProfile


def _error(code: str, message: str) -> DataflowError:
    return DataflowError(code, message, context={})


def complete_input_bounds(graph, occurrence, snapshots, splits, *, bounds, policy):
    """Prove every finite input from original closed range membership, or None.

    Counts are complete worst-case per consumer, even for hash/rebalance
    routing. No average, source estimate or unknown callback supplies a bound.
    This is only an input fact: the actual kernel/spool owner still proves its
    simultaneous retention, codec and finish work inside the original grant.
    """
    nodes = {node.occurrence_id: node for node in graph.nodes}
    node = nodes.get(occurrence)
    if node is None or not node.kernel.inputs or any(
            port.requirement != 'finite_complete' for port in node.kernel.inputs):
        return None
    sources = {snapshot.source_id: snapshot for snapshot in snapshots}
    if len(sources) != len(snapshots):
        raise _error('INVALID_CONTRACT', 'Complete input repeats an original source snapshot')
    edges = [edge for edge in graph.edges if edge.consumer == occurrence]
    inputs = {edge.input_port: edge.producer for edge in edges}
    if len(inputs) != len(edges) or set(inputs) != {port.name for port in node.kernel.inputs}:
        return None
    from demiflow.execution.compiler_support.capabilities import closed_range_record_bounds
    proved = {}
    for port, producer in inputs.items():
        source, snapshot = nodes.get(producer), sources.get(producer)
        if (source is None or source.kind != 'source' or source.kernel.kind != 'range'
                or snapshot is None or snapshot.kind != 'range' or not snapshot.finite
                or snapshot.replay != 'seek' or snapshot.manifest_ref is not None):
            return None
        count = snapshot.immutable_identity.get('count')
        if (type(count) is not int or not 0 <= count < 2**63
                or source.kernel.configuration.get('count') != count):
            return None
        parts = [part for part in splits if part.source_id == producer]
        if not parts or len(parts) > bounds.max_partitions or len({p.split_id for p in parts}) != len(parts):
            return None
        if any(set(part.locator) != {'partition', 'start', 'end'}
               or set(part.start_cursor) != {'next'}
               or any(type(value) is not int for value in (*part.locator.values(), part.start_cursor['next']))
               for part in parts):
            return None
        ordered = sorted(parts, key=lambda part: part.locator['partition'])
        cursor = 0
        for index, part in enumerate(ordered):
            locator = part.locator
            if (locator['partition'] != index or locator['start'] != cursor
                    or part.start_cursor['next'] != cursor or not cursor <= locator['end'] <= count
                    or locator['end'] == cursor and (count != 0 or len(parts) != 1)):
                return None
            cursor = locator['end']
        if cursor != count:
            return None
        sizes = closed_range_record_bounds(snapshot, bounds=bounds, policy=policy)
        if sizes is None:
            return None
        record, material, payload = sizes
        proved[port] = MappingProxyType(dict(rows=count, record_bytes=record,
                                             material_bytes=material, payload_bytes=payload))
    return MappingProxyType(proved)


def complete_input_residency(graph, occurrence, stage, snapshots, splits, *, bounds, policy):
    """Prove the full input and finish work inside this exact sealed grant.

    The original Worker subtracts task-load and resident-instance costs before
    splitting its finite input windows. This query uses that same working
    grant; neither source bounds nor a returned proof grant more resources.
    """
    if occurrence not in stage.occurrences:
        raise _error('INVALID_CONTRACT', 'Finite input must use its original stage owner')
    inputs = complete_input_bounds(graph, occurrence, snapshots, splits, bounds=bounds, policy=policy)
    if inputs is None:
        return None
    kernel = next(node.kernel for node in graph.nodes if node.occurrence_id == occurrence)
    selected = (stage.kernel_memory_bytes or {}).get(occurrence, kernel.profile.requests['memory_bytes'])
    return _finite_input_kernel_proof(kernel, inputs, selected, bounds=bounds, policy=policy)


def _finite_input_kernel_proof(kernel, inputs, selected, *, bounds, policy):
    kernel = kernel.with_memory_bytes(selected, sealed_bounds=bounds)
    costs = tuple(kernel.configuration.get(name, 0) for name in ('task_load_bytes', 'instance_resident_bytes'))
    if (any(type(cost) is not int or not 0 <= cost < 2**63 for cost in costs)
            or sum(costs) >= selected):
        raise _error('INVALID_CONTRACT', 'Finite input has no original positive working grant')
    working = selected - sum(costs)
    from demiflow.execution.compiler_support.capabilities import finite_input_residency
    proof = finite_input_residency(kernel, input_bounds=inputs, bounds=bounds,
                                   memory_bytes=working, policy=policy)
    if proof is None:
        return None
    if (not isinstance(proof, Mapping) or set(proof) != {'resident_bytes', 'storage_bytes'}
            or any(type(value) is not int or not 0 <= value < 2**63 for value in proof.values())
            or not 0 < proof['resident_bytes'] <= working):
        raise _error('INVALID_CONTRACT', 'Finite input owner returned an invalid residency proof')
    # Storage is one peak shared by all finite ports of this logical work.
    # The caller must seal it on StageSpec and charge simultaneous work in the
    # original solver; a proof alone does not grant the runtime any storage.
    return proof if proof['storage_bytes'] <= bounds.max_spill_bytes else None


def bind_finite_spill(graph, stages, exchanges, snapshots, splits, *, bounds, policy):
    """Seal only proved, independent finite-spool shares on current grants.

    Reliable finite/durable inputs keep their existing exchange ownership;
    this projection grants no second spool to an adopted input. Recompute
    after every grant or handoff change, including optional workspace slack.
    """
    nodes = {node.occurrence_id: node for node in graph.nodes}
    modes = {edge.edge_id: edge.mode for edge in exchanges}
    incoming = {occ: [] for occ in nodes}
    for edge in graph.edges:
        incoming[edge.consumer].append(edge)
    result = []
    for stage in stages:
        shares = {}
        for occurrence in stage.occurrences:
            kernel = nodes[occurrence].kernel
            edges = incoming[occurrence]
            if (len(stage.occurrences) != 1 or not edges or not kernel.inputs
                    or any(port.requirement != 'finite_complete' for port in kernel.inputs)
                    or any(modes[edge.edge_id] != 'memory_incremental' for edge in edges)):
                continue
            proof = complete_input_residency(graph, occurrence, stage, snapshots, splits,
                                             bounds=bounds, policy=policy)
            if proof is None:
                raise _error('RESOURCE_INFEASIBLE', 'Finite memory candidate lacks its original work/storage proof')
            if proof['storage_bytes']:
                shares[occurrence] = proof['storage_bytes']
        # None on a historical/ordinary stage carries no independent permit.
        result.append(replace(stage, kernel_spill_bytes=shares or None))
    return tuple(result)


def complete_input_floor_graph(graph, floor_graph, snapshots, splits, *, bounds, policy):
    """Find a proved finite-input floor within each original preferred grant.

    Each bounded trial asks the real kernel owner. The existing physical
    solver and slack allocator then place the whole cohort using these floors.
    A larger complete input never increases an explicit/preferred ceiling.
    """
    declared = {node.occurrence_id: node.kernel for node in graph.nodes}
    nodes, eligible = [], set()
    for node in floor_graph.nodes:
        kernel = declared[node.occurrence_id]
        inputs = complete_input_bounds(graph, node.occurrence_id, snapshots, splits,
                                       bounds=bounds, policy=policy)
        if inputs is not None:
            selected = node.kernel.profile.requests['memory_bytes']
            maximum = kernel.profile.requests['memory_bytes']
            while selected <= maximum:
                try:
                    proof = _finite_input_kernel_proof(kernel, inputs, selected, bounds=bounds, policy=policy)
                except DataflowError as error:
                    if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                        raise
                    proof = None
                if proof is not None:
                    node = replace(node, kernel=kernel.with_memory_bytes(selected, sealed_bounds=bounds))
                    eligible.add(node.occurrence_id)
                    break
                if selected == maximum:
                    break
                selected = min(maximum, 2 * selected)
        nodes.append(node)
    return replace(floor_graph, nodes=tuple(nodes)), frozenset(eligible)


def bind_finite_algorithm_floor(kernel, *, bounds):
    """Keep the original sort algorithm minimum inside its real E window.

    This necessary startup floor proves neither complete input residency nor
    arbitrary row decoding. The original algorithm and spool owners supply
    both rules; the compiler only finds their compatible total request.
    """
    if kernel.kind != 'SortOp' or not kernel.configuration.get('wide_body_refs'):
        return kernel
    from demiflow.operators.ordering import sort_workspace_floor
    from demiflow.execution.kernels.operator import finite_spool_windows
    floor = sort_workspace_floor(bounds)
    costs = tuple(kernel.configuration.get(name, 0) for name in ('task_load_bytes', 'instance_resident_bytes'))
    if any(type(cost) is not int or not 0 <= cost < 2**63 for cost in costs):
        raise _error('INVALID_CONTRACT', 'Finite algorithm has invalid fixed memory costs')
    fixed = sum(costs)

    def fits(total):
        if total <= fixed:
            return False
        try:
            windows = finite_spool_windows(kernel, bounds=bounds, memory_bytes=total - fixed)
        except DataflowError as error:
            if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                raise
            return False
        return windows['execution_bytes'] >= floor

    preferred = kernel.profile.requests['memory_bytes']
    low, high = fixed + 1, bounds.max_resident_bytes
    if not fits(high):
        raise _error('RESOURCE_INFEASIBLE', 'Sort finite windows cannot fit the original memory bound')
    while low < high:
        middle = (low + high) // 2
        if fits(middle):
            high = middle
        else:
            low = middle + 1
    # A necessary default request can exceed the old codec preference. Actual
    # host/run admission still happens in the same physical residency solver.
    profile = replace(kernel.profile, requests={**kernel.profile.requests,
                                               'memory_bytes': max(preferred, low)})
    from demiflow.execution.contracts.dataflow import thaw_json
    return replace(kernel, profile=profile, configuration={**thaw_json(kernel.configuration),
        'codec_min_bytes': max(kernel.configuration.get('codec_min_bytes', 0), low)})


class CodecWindow(NamedTuple):
    """The proven working range of one kernel grant."""
    minimum: int
    target: int
    # In-flight input bytes that ``minimum`` reserves for concurrent per-record calls; None when the
    # minimum keeps a full input window for every call slot and needs no runtime input credit.
    call_input_bytes: int | None = None
    # The output each admitted call reserves in the same window; ``minimum`` holds one call's.
    call_output_bytes: int | None = None


class TerminalBudget(NamedTuple):
    configuration: dict
    profile: ResourceProfile
    phased_publication: bool
    publication_window: tuple[int, int] | None    # (minimum, target) of the native publication workspace
    codec_window: CodecWindow | None              # the terminal's own optional room


def payload_workspace(bounds: Bounds, *, metadata_bytes=0) -> int:
    """Provision codec room in a new plan without enlarging the run budget.

    The old batch + row window can be smaller than one near-limit row's
    typed-document/JSONL decode. Small nested tuple/list rows also retain
    Python containers far larger than their encoded bytes: give their codec
    a 128-KiB default target, in addition to the scalar/bytes copy window.
    The runtime still measures actual
    structure and rejects anything that cannot fit the sealed allocation.
    Small runs retain their original batch/row minimum and may use a smaller
    codec window, rather than losing all small-row execution capability.
    """
    payload = bounds.max_batch_bytes + bounds.max_row_bytes
    control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
    available = max(0, bounds.max_resident_bytes - control - metadata_bytes)
    codec = max(128 * 1024, 6 * bounds.max_row_bytes + 4096)
    return max(payload, min(codec, available))


def default_profile(operation: LogicalOp | None, *, bounds: Bounds, state="none",
                     codec_workspace=True, concurrency=None, additional_instance_bytes=0) -> ResourceProfile:
    # The run memory budget covers admitted data, separately from process RSS.
    # Reserve the same working set used by physical residency, not a fixed
    # per-stage 64 MiB allowance multiplied by pipeline length.
    minimum = bounds.max_batch_bytes + bounds.max_row_bytes
    working_set = payload_workspace(bounds) if codec_workspace else minimum
    options = getattr(operation, 'stream_options', None)
    if concurrency is None:
        concurrency = getattr(options, 'concurrency', getattr(operation, 'concurrency', 1))
    working_set *= concurrency
    minimum *= concurrency
    if state != "none":
        owners = concurrency if getattr(options, "callable_scope", None) == "worker" else 1
        working_set += bounds.max_state_bytes * owners
        minimum += bounds.max_state_bytes * owners
    from demiflow.execution.compiler_support.dataflow_native import collect_fixed_residency
    fixed = collect_fixed_residency(operation, bounds=bounds, concurrency=concurrency)
    if type(additional_instance_bytes) is not int or additional_instance_bytes < 0:
        raise _error('INVALID_CONTRACT', 'Additional instance bytes must be a finite nonnegative fact')
    fixed += additional_instance_bytes
    if fixed > bounds.max_resident_bytes:
        from ..execution.contracts.dataflow_errors import DataflowRecoveryError
        raise DataflowRecoveryError("RESOURCE_INFEASIBLE",
                                    "Stream fixed residency exceeds its run memory budget")
    # Fixed decoder/object workspaces coexist with payload and state. They are
    # part of both codec-window endpoints, never optional slack to redistribute.
    working_set += fixed
    minimum += fixed
    requests = {"cpu_millis": 1000, "memory_bytes": working_set}
    native = getattr(operation, "native_options", None) if operation is not None else None
    resources = getattr(native, "worker_resources", None) or {}
    if isinstance(resources, Mapping):
        import math
        if "memory_bytes" in resources:
            # An explicit worker limit remains authoritative. It must retain
            # the original payload/state minimum; actual codec admission may
            # reject a row that cannot fit it, without silently increasing it.
            if resources["memory_bytes"] < minimum:
                raise _error("RESOURCE_INFEASIBLE", "worker memory request is below the admitted working set")
            requests["memory_bytes"] = resources["memory_bytes"]
        if "cpu" in resources:
            if resources["cpu"] <= 0:
                raise _error("RESOURCE_INFEASIBLE", "workers require a positive CPU reservation")
            requests["cpu_millis"] = math.ceil(resources["cpu"] * 1000)
        if resources.get("gpu", 0):
            gpu = resources["gpu"]
            if not float(gpu).is_integer():
                raise _error("UNSUPPORTED_CAPABILITY", "fractional GPU sharing is not declared by the device authority")
            requests["accelerators"] = [{"type": "gpu", "count": int(gpu)}]
        if resources.get("custom_resources"):
            requests["custom"] = {key: {"amount": math.ceil(value * 1000), "unit": "milli"}
                                  for key, value in resources["custom_resources"].items()}
    return ResourceProfile(requests=requests)


def relational_profile(kind, source, bounds):
    """Profile of a relational node, and for a reducer its (field, declaration) memory contract."""
    profile = default_profile(None, bounds=bounds)
    if kind in ('join', 'exclude_keys'):
        from demiflow.execution.contracts.relational_region import join_resident_bytes
        requests = dict(profile.requests)
        requests['memory_bytes'] = join_resident_bytes(bounds)
        profile = ResourceProfile(requests=requests, limits=profile.limits, requirements=profile.requirements)
    reducer_memory = None
    if kind == 'reduce':
        from demiflow.operators.reducer_memory import declare
        from demiflow.execution.contracts.relational_region import REDUCER_MEMORY_FIELD as FIELD
        from demiflow.execution.contracts.relational_region import reducer_resident_bytes as resident_bytes
        from demiflow.execution.kernels.operator import finite_spool_required_bytes
        declared = declare(source.initial, bounds)
        profile = ResourceProfile(requests={**profile.requests,
            'memory_bytes':finite_spool_required_bytes(resident_bytes(declared,bounds), bounds=bounds)},
            limits=profile.limits,requirements=profile.requirements)
        reducer_memory = (FIELD, declared)
    return profile, reducer_memory


def bind_write_carriers(request, nodes, edges, producer, *, bounds):
    """Carry existing Records through a final, unmodified ordinary write.

    The target's existing phased publication contract owns hydration. These
    qualifications concern the compiled graph, never a concrete target class.
    """
    from ..execution.contracts.dataflow import REF_CARRIER, MIN_TERMINAL_INDEX, thaw_json
    from ..execution.scheduler.dataflow_publication_budget import FIELD, PHASE_SCHEMA

    write = nodes[producer].kernel
    if (request.kind != 'run' or write.kind != 'WriteOp' or write.state != 'none'
            or write.configuration.get('write_selection') or write.configuration.get('output_ref')
            or write.configuration.get('commit_scope') != 'whole'
            or write.configuration.get(FIELD, {}).get('schema') != PHASE_SCHEMA):
        return
    parents = [a for a, _, b, _ in edges if b == producer]
    if len(parents) != 1:
        return
    parent = parents[0]
    source = nodes[parent].kernel
    if sum(a == parent for a, _, _, _ in edges) != 1:
        return
    carrier = None
    if (source.kind == 'MapBatchesOp' and source.configuration.get('batch_format') == 'pyarrow'
            and all(i in (parent, producer) or n.kind == 'source' for i, n in enumerate(nodes))):
        carrier = 'mapped_arrow.v1'
    control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
    if (source.kind == 'join' and source.effect == 'pure' and source.inputs
            and all(port.requirement == 'finite_complete' for port in source.inputs)
            and sum(n.kind == 'relational' for n in nodes) == 1
            and source.profile.requests['memory_bytes'] + bounds.max_batch_bytes + bounds.max_row_bytes
                > bounds.max_resident_bytes - control):
        carrier = REF_CARRIER
        memory = min(source.profile.requests['memory_bytes'], bounds.max_resident_bytes - control)
        nodes[parent] = replace(nodes[parent], kernel=replace(source,
            configuration={**thaw_json(source.configuration), 'output_carrier': carrier},
            profile=replace(source.profile, requests={**source.profile.requests, 'memory_bytes': memory})))
    if carrier is None:
        return
    config = {**thaw_json(write.configuration), 'input_carrier': carrier, 'output_carrier': carrier}
    profile = write.profile
    if carrier == REF_CARRIER:
        metadata = min(bounds.max_state_bytes, max(MIN_TERMINAL_INDEX, bounds.max_resident_bytes // 128))
        payload = min(128 * 1024, max(4096, bounds.max_resident_bytes // 64))
        memory = metadata + payload
        # This worker spools and forwards references. The unchanged publication
        # grant accounts actual payload decoding and native writer copies.
        config['codec_min_bytes'] = memory
        profile = replace(profile, requests={**profile.requests, 'memory_bytes': memory})
    nodes[producer] = replace(nodes[producer], kernel=replace(write, configuration=config, profile=profile))


def terminal_budget(request, nodes, producer, *, bounds, semantic):
    """Generic consuming-terminal workspace; explicit writes are ordinary kernels."""
    from demiflow.execution.contracts.dataflow import MIN_TERMINAL_INDEX, MIN_TERMINAL_WORKSPACE
    from demiflow.execution.contracts.dataflow import REF_CARRIER
    carrier = nodes[producer].kernel.configuration.get('output_carrier')
    if request.kind == 'run' and carrier == REF_CARRIER:
        metadata = min(bounds.max_state_bytes, max(MIN_TERMINAL_INDEX, bounds.max_resident_bytes // 128))
        payload = min(128 * 1024, max(4096, bounds.max_resident_bytes // 64))
        profile = default_profile(None, bounds=bounds)
        profile = replace(profile, requests={**profile.requests, 'memory_bytes': metadata + payload})
        config = {**semantic, 'input_carrier': carrier,
                  'terminal_memory': {'payload_bytes': payload, 'metadata_bytes': metadata, 'carrier': carrier}}
        return TerminalBudget(config, profile, False, None, None)
    # The first terminal block and its first forest root occupy 3 KiB
    # while the input/output payload is still resident. Seal both windows
    # into the original profile; do not borrow half of that payload grant.
    payload = bounds.max_batch_bytes + bounds.max_row_bytes
    # A larger index is optional. Keep the exact control reservation used
    # by solve_residency and the whole live payload; cap only this new-plan
    # metadata window by the remaining single-worker space. The original
    # solver/provider still admit the resulting profile and historical
    # sealed profiles are never recalculated here.
    control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
    metadata = min(bounds.max_state_bytes, max(MIN_TERMINAL_INDEX, payload // 2),
                   max(MIN_TERMINAL_INDEX, bounds.max_resident_bytes - control - payload))
    if metadata < MIN_TERMINAL_INDEX:
        raise DataflowError("RESOURCE_INFEASIBLE", "terminal state budget cannot hold one block and root "
            f"(max_state_bytes required={MIN_TERMINAL_INDEX}, available={metadata})",
            context={'resource': 'max_state_bytes', 'required': MIN_TERMINAL_INDEX, 'available': metadata})
    # Retain the already promised index capacity. Codec room uses only
    # remaining capacity, never space borrowed from that index or control.
    payload = payload_workspace(bounds, metadata_bytes=metadata)
    profile = default_profile(None, bounds=bounds)
    profile = replace(profile, requests={**profile.requests, "memory_bytes": payload + metadata})
    configuration = {**semantic, "terminal_memory": {"payload_bytes": payload, "metadata_bytes": metadata}}
    if request.kind == 'run' and carrier == 'mapped_arrow.v1':
        configuration['input_carrier'] = carrier
    bounded_workspace = False
    if payload + metadata > bounds.max_resident_bytes - control:
        # Keep the original row contract. The terminal already measures codec,
        # index and flush peaks against one worker grant on each real append.
        from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
        available = bounds.max_resident_bytes - control
        if available < MIN_TERMINAL_WORKSPACE:
            raise DataflowError('RESOURCE_INFEASIBLE',
                f'terminal workspace cannot fit (memory_bytes required={MIN_TERMINAL_WORKSPACE}, available={available})',
                context={'resource': 'memory_bytes', 'required': MIN_TERMINAL_WORKSPACE, 'available': available})
        preferred = min(payload + metadata, available)
        configuration['terminal_memory'] = {'schema': TERMINAL_WORKSPACE, 'resident_bytes': preferred}
        profile = replace(profile, requests={**profile.requests, 'memory_bytes': preferred})
        bounded_workspace = True
    if not bounded_workspace:
        # Same admitted total, existing measured owner: binary forest roots
        # coexist with codec/flush across arbitrary cuts. A fixed tiny index
        # partition must not reject that coexistence while this grant fits it.
        from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
        total = payload + metadata
        if total >= MIN_TERMINAL_WORKSPACE:
            configuration['terminal_memory'] = {'schema': TERMINAL_WORKSPACE, 'resident_bytes': total}
            bounded_workspace = True
    minimum = bounds.max_batch_bytes + bounds.max_row_bytes + metadata
    codec = (CodecWindow(minimum, payload + metadata)
             if not bounded_workspace and payload + metadata > minimum else None)
    # Both existing contracts remain feasible alternatives. The fixed index
    # can be smaller than the measured codec minimum under the same grant.
    floor = MIN_TERMINAL_WORKSPACE if bounded_workspace else min(minimum, MIN_TERMINAL_WORKSPACE)
    if profile.requests['memory_bytes'] > floor:
        codec = CodecWindow(floor, profile.requests['memory_bytes'])
    return TerminalBudget(configuration, profile, False, None, codec)


_ROW_FLOOR = 64 << 10


def _plain_row_call(kernel):
    """Use only the binding owner's declaration of a single stateless row call."""
    from ..execution.contracts.dataflow_kinds import binding_adapter_for
    config = kernel.configuration
    facts = config.get('execution_contract') or {}
    return (kernel.kind in ('MapOp', 'FilterOp')
            and kernel.state == 'none' and kernel.effect == 'pure' and kernel.resource_role == 'cpu'
            and config.get('binding_adapter') == binding_adapter_for(kernel.kind)
            and config.get('execution', 'inline') == 'inline' and config.get('concurrency', 1) == 1
            and config.get('node_concurrency') is None and config.get('concurrency_group') is None
            and not config.get('shared_actor') and not config.get('process_lifecycle')
            and facts.get('state_ownership') == 'none' and not facts.get('pending_image')
            and facts.get('native_input') != 'preserve_backing'
            and facts.get('batch_membership') == 'row' and facts.get('instance_scope') == 'work'
            and facts.get('output_cardinality') in ('one', 'at_most_one'))


def codec_window(kernel, operation, bounds, *, explicit_limits=frozenset()):
    """The optional codec slack of one node as a CodecWindow; None when it has none to share."""
    resources = getattr(getattr(operation, 'native_options', None), 'worker_resources', None) or {}
    if 'memory_bytes' in resources:
        return None  # An explicit user grant is never redistributed.
    from demiflow.execution.contracts.relational_region import MEASURED_KINDS, relational_floor_bytes
    if kernel.kind in MEASURED_KINDS:
        # Only a default row/batch (and reducer state) ceiling may be met by a
        # measured window. A declared ceiling promises that values of that size
        # fit, so its plan keeps the full window and its up-front refusal.
        promised = {'max_row_bytes', 'max_batch_bytes'} | ({'max_state_bytes'} if kernel.kind == 'reduce' else set())
        if promised & explicit_limits:
            return None
        floor, target = relational_floor_bytes(kernel, bounds), kernel.profile.requests['memory_bytes']
        if kernel.kind == 'reduce':
            from demiflow.execution.kernels.operator import finite_spool_required_bytes
            floor = finite_spool_required_bytes(floor, bounds=bounds)
        return CodecWindow(floor, target) if target > floor else None
    if kernel.kind == 'exclude_keys':
        return None  # The native anti join owns its explicit key/copy working set.
    if kernel.kind == 'AggregateOp':
        # The aggregate owns its accumulator inside finish(), so its kernel
        # state field is 'none', while compile_aggregate correctly includes
        # accumulator RAM in the business profile. Match that same profile
        # instead of mistaking optional codec slack for a fixed user grant.
        expected = default_profile(operation, bounds=bounds, state='auto_json')
        control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
        expected = replace(expected, requests={**expected.requests,
            'memory_bytes': min(expected.requests['memory_bytes'], bounds.max_resident_bytes - control)})
        minimum = default_profile(operation, bounds=bounds, state='auto_json',
            codec_workspace=False).requests['memory_bytes']
        target = kernel.profile.requests['memory_bytes']
        return CodecWindow(minimum, target) if kernel.profile == expected and target > minimum else None
    if kernel.kind in {'prompt', 'embedding', 'agent', 'fetch', 'document'}:

        concurrency = kernel.configuration.get('concurrency', 1)
        expected = _model_profile(kernel.resource_role, bounds, concurrency,
                                  kernel.state, operation=operation)
        minimum = _model_profile(kernel.resource_role, bounds, concurrency,
            kernel.state, operation=operation, codec_workspace=False).requests['memory_bytes']
        # Managed-service declarations may refine the accelerator profile;
        # this planner only redistributes proven default memory slack.
        matches = kernel.profile.requests['memory_bytes'] == expected.requests['memory_bytes']
    else:
        # Match compile_write's retained post-predicate state as well as its
        # ordinary codec workspace. The selected batch remains mandatory;
        # only the same optional codec slack may be redistributed.
        selection_workspace = 0
        if (kernel.kind == 'WriteOp' and kernel.state == 'adapter'
                and kernel.configuration.get('commit_scope') == 'batch'):
            from demiflow.execution.compiler_support.dataflow_native import write_selection_workspace
            selection_workspace = write_selection_workspace(bounds=bounds)
        if operation is not None:
            from demiflow.execution.compiler_support.dataflow_native import declaration_facts
            # _with_operator_facts adds these original resource owners after
            # the generic profile. Match both endpoints with the same fixed
            # bytes so only codec slack remains elastic; none of the request
            # client's resident resources can be redistributed.
            selection_workspace += declaration_facts(operation, bounds=bounds,
                concurrency=kernel.configuration.get('concurrency', 1))['additional_instance_bytes']
        expected = default_profile(operation, bounds=bounds, state=kernel.state,
                                   additional_instance_bytes=selection_workspace)
        minimum = default_profile(operation, bounds=bounds, state=kernel.state,
                                   additional_instance_bytes=selection_workspace,
                                   codec_workspace=False).requests['memory_bytes']
        matches = kernel.profile == expected
        # A stateless one-slot worker with no fixed workspace can bind the
        # existing kernel, spool and codec guards to its actual physical grant.
        # Keep business row/batch ceilings independent of these working windows.
        measured = kernel.state == 'none'
        if not measured and 'task_batch_rows' in kernel.configuration and operation is not None:
            from .dataflow_configuration import TASK_KINDS
            from demiflow.execution.compiler_support.operator_policy import task_has_measurable_state
            measured = (kernel.kind in TASK_KINDS
                        and task_has_measurable_state(getattr(operation, 'callable', None)))
        baseline = bounds.max_batch_bytes + bounds.max_row_bytes
        if kernel.state != 'none':
            baseline += bounds.max_state_bytes
        if (measured and minimum == baseline and kernel.effect == 'pure'
                and kernel.configuration.get('concurrency', 1) == 1):
            control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
            minimum = min(minimum, bounds.max_resident_bytes - control)
        from ..execution.contracts.dataflow_kinds import FIXED_LOOKUP_ADAPTER, binding_adapter_for
        if (kernel.kind == 'MapOp' and kernel.configuration.get('binding_adapter')
                == binding_adapter_for(kernel.kind, FIXED_LOOKUP_ADAPTER)
                and kernel.configuration.get('concurrency', 1) == 1
                and 'max_batch_bytes' not in explicit_limits):
            # The pinned lookup takes one row and returns one row. Keep both
            # rows, the row codec target and every fixed scan/cache owner.
            # An unrelated default batch may be much larger than both rows.
            row_window = payload_workspace(replace(bounds, max_batch_bytes=bounds.max_row_bytes))
            minimum -= max(0, baseline - row_window)
        if kernel.kind == 'LimitOp' and kernel.state == 'none' and kernel.effect == 'pure':
            # Limit passes the identical Record before any row hydration or
            # codec call. Input/output bodies remain charged to their existing
            # transport/runner/checkpoint owners. Its own business workspace
            # contains only the iterator, scalar counters and fixed image;
            # reserving a second full row+batch here duplicates those bodies.
            minimum = min(minimum, 65536)
        if (kernel.kind == 'FlatMapOp' and kernel.state == 'none' and kernel.effect == 'pure'
                and minimum == baseline
                and kernel.configuration.get('concurrency', 1) == 1
                and not {'max_row_bytes', 'max_batch_bytes'} & explicit_limits):
            # The synchronous iterator yields one measured result at a time;
            # its cumulative output ceiling is not one resident batch. The
            # original working-window checks admit each actual input/result,
            # and optional slack expands this floor in the same solver. Keep
            # explicit row/batch promises and fixed user grants unchanged.
            minimum = min(minimum, 65536)
        if (_ROW_FLOOR < minimum == baseline < kernel.profile.requests['memory_bytes']
                and not resources and not selection_workspace
                and not {'max_row_bytes', 'max_batch_bytes'} & explicit_limits
                and _plain_row_call(kernel)):
            # Declare actual-byte admission, but keep the full row + batch for
            # all ordinary layouts, including the measured terminal candidate.
            minimum = _ROW_FLOOR
        if (kernel.kind == 'range' and not kernel.inputs and kernel.state == 'none'
                and kernel.effect == 'pure' and type(kernel.configuration.get('count')) is int
                and 0 <= kernel.configuration['count'] < 2**63):
            # RangeReader emits one {'id': signed-64-bit integer} at a time;
            # its position/cursor are single integers, with no prefetch, native
            # batch, variable strings or user code. 64 KiB covers the current
            # row/copies and fixed reader bookkeeping. Output retention and
            # capture/restore codecs have separate, unchanged owner budgets.
            # A second generic maximum row+batch reservation here can force
            # a finite handoff and read the whole range before its first row.
            minimum = min(minimum, 65536)
    from ..execution.contracts.dataflow_kinds import record_call_kinds
    calls = kernel.configuration.get('concurrency', 1)
    call_input = call_output = None
    if calls > 1 and kernel.kind in record_call_kinds():
        # Per-record calls share one byte window: each admitted call is charged
        # its actual input and one full output row. Granted slack widens that
        # window, so outside it the minimum keeps one batch window: input that
        # waits in push for admission and the encoding of an emitted output
        # (whose typed tree may be many times its encoded row) use it, as in a
        # single-call map. The minimum holds a single call, so a legal row
        # always proceeds once earlier calls finish; granted slack admits more
        # calls at once. State and fixed costs per slot still coexist.
        # A platform actor that bounds what it appends reserves that bound
        # instead of a full output row; the kernel holds every output to it.
        from demiflow.execution.compiler_support.dataflow_native import declared_output_growth
        growth = declared_output_growth(operation, bounds=bounds, concurrency=calls) if operation is not None else None
        call_input = bounds.max_row_bytes
        call_output = bounds.max_row_bytes if growth is None else min(bounds.max_row_bytes, growth)
        minimum -= calls * (bounds.max_batch_bytes + bounds.max_row_bytes) - (
            call_input + call_output + bounds.max_batch_bytes)
    minimum = max(minimum, kernel.configuration.get('codec_min_bytes', minimum))
    if not matches:
        return None  # Native models, reducers and other specialized grants retain their authority.
    target = kernel.profile.requests['memory_bytes']
    return CodecWindow(minimum, target, call_input, call_output) if target > minimum else None


def _incremental_chain(nodes):
    """Only a pure transform chain can accumulate multiple independent row windows."""
    return (sum(n.kind == 'transform' for n in nodes) > 1
            and sum(n.kind == 'source' for n in nodes) == sum(n.kind == 'terminal' for n in nodes) == 1
            and all(n.kind != 'relational' and n.kernel.effect == 'pure' and n.kernel.state == 'none'
                    and n.kernel.configuration.get('concurrency', 1) == 1
                    and (n.kind != 'transform' or n.kernel.resource_role == 'cpu')
                    and 'shared_actor' not in n.kernel.configuration and len(n.kernel.inputs) <= 1
                    and all(port.requirement == 'incremental' for port in n.kernel.inputs) for n in nodes))


def declare_codec_windows(nodes, codec_windows, publication_windows, *, bounds=None):
    """Capture proven elastic parts of the compiler's preferred kernel grants.

    An explicit or specialized worker grant has no optional codec component.
    Decorating a node may have replaced its profile; only the original target
    can carry the corresponding minimum into physical planning.
    """
    from ..execution.contracts.dataflow import thaw_json
    from demiflow.execution.scheduler.dataflow_publication_budget import FIELD, workspace_bytes
    chain = _incremental_chain(nodes)
    for index, node in enumerate(nodes):
        fields = {}
        codec = codec_windows.get(index)
        if codec and codec.target == node.kernel.profile.requests['memory_bytes']:
            fields['codec_min_bytes'] = codec.minimum
            if (not chain and bounds is not None and codec.minimum == _ROW_FLOOR
                    and _ROW_FLOOR < bounds.max_row_bytes + bounds.max_batch_bytes < codec.target
                    and _plain_row_call(node.kernel)):
                # The completed graph disallows this optional candidate.
                fields['codec_min_bytes'] = bounds.max_row_bytes + bounds.max_batch_bytes
            if codec.call_input_bytes is not None:
                fields['call_input_min_bytes'] = codec.call_input_bytes
            if codec.call_output_bytes is not None:
                fields['call_output_min_bytes'] = codec.call_output_bytes
            contract = node.kernel.configuration.get('execution_contract') or {}
            if bounds is not None and contract.get('native_input') == 'preserve_backing':
                # D11 conditional floor: only a sealed same_host_shared native
                # view replaces the private input batch. Output, state and
                # control stay; 04 admits it only for actual restricted inputs.
                fields['native_input_min_bytes'] = max(1, codec.minimum - bounds.max_batch_bytes)
        publication = publication_windows.get(index)
        if publication and FIELD in node.kernel.configuration and workspace_bytes(node.kernel.configuration) == publication[1]:
            fields['publication_min_bytes'] = publication[0]
        if fields:
            config = {**thaw_json(node.kernel.configuration), **fields}
            nodes[index] = replace(node, kernel=replace(node.kernel, configuration=config))


def _measured_row_window(kernel, bounds):
    return (kernel.kind in ('MapOp', 'FilterOp')
            and kernel.configuration.get('codec_min_bytes') == _ROW_FLOOR
            and bounds.max_batch_bytes + bounds.max_row_bytes > _ROW_FLOOR and _plain_row_call(kernel))


def can_measure_row_chain(graph, bounds):
    """A single incremental chain without relational or shared state owners."""
    return (not graph.jobs and _incremental_chain(graph.nodes)
            and any(_measured_row_window(node.kernel, bounds) for node in graph.nodes))


def minimum_workspace_graph(graph, bounds, *, allow_measured_terminal=False, measured_relational=False):
    """Use real, indivisible demands when testing a physical layout.

    A join or reducer keeps its full window unless ``measured_relational``: that
    layout is tried only after no layout fits their maximum-row windows.
    """
    from demiflow.execution.contracts.relational_region import MEASURED_KINDS
    from demiflow.execution.scheduler.dataflow_publication_budget import with_publication_workspace
    # Only the last-resort pass can use measured kernels. A relational
    # candidate always keeps the original full windows on its row callbacks.
    measured_rows = measured_relational and allow_measured_terminal and can_measure_row_chain(graph, bounds)
    nodes = []
    for node in graph.nodes:
        config = node.kernel.configuration
        kernel = node.kernel
        if 'codec_min_bytes' in config and (measured_relational or kernel.kind not in MEASURED_KINDS):
            minimum = config['codec_min_bytes']
            if not measured_rows and _measured_row_window(kernel, bounds):
                minimum = min(kernel.profile.requests['memory_bytes'], bounds.max_batch_bytes + bounds.max_row_bytes)
            terminal = config.get('terminal_memory', {})
            if terminal and not allow_measured_terminal and 'publication_workspace' not in config:
                # A source that can pause may use a later phase. Prefer full
                # row/batch and index room to an unnecessarily small codec.
                # The measured terminal owns one window: its preferred codec
                # and index capacity is optional, just like its producers'.
                # Treating that whole target as a floor strands codec room at
                # the consumer before a wide input can even leave its source.
                from demiflow.execution.contracts.dataflow import MIN_TERMINAL_INDEX
                conventional = (bounds.max_row_bytes + bounds.max_batch_bytes
                                + terminal.get('metadata_bytes', MIN_TERMINAL_INDEX))
                minimum = min(kernel.profile.requests['memory_bytes'], max(minimum, conventional))
            kernel = kernel.with_memory_bytes(minimum, sealed_bounds=bounds)
        if 'publication_min_bytes' in config:
            kernel = with_publication_workspace(kernel, config['publication_min_bytes'])
        nodes.append(replace(node, kernel=kernel))
    return replace(graph, nodes=tuple(nodes))


def allocate_workspace_slack(graph, floor_graph, stages, residency, *, hosts, bounds, source_domains=None,
                             source_snapshots=(), instance_overheads=None, capture_preferences=None,
                             operator_workspace_bytes=0):
    """Expand optional codec capacity inside each selected co-resident group.

    A worker in a phased group need not share its slack with unrelated phases.
    Publication is a single driver grant, shared across the phases that use it.
    """
    from fractions import Fraction
    instance_overheads = instance_overheads or {}
    capture_preferences = capture_preferences or {}
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation, graph_workspace_bytes
    from demiflow.execution.contracts.relational_region import MEASURED_KINDS, owns_member_windows
    reservation = PublicationReservation(floor_graph, stages, bounds,
        operator_workspace_bytes=operator_workspace_bytes)
    publication_extra = graph_workspace_bytes(graph) - reservation.bytes
    nodes = {n.occurrence_id: n.kernel for n in graph.nodes}
    by_id = {stage.stage_id: stage for stage in stages}
    floors = {n.occurrence_id: n.kernel.profile.requests['memory_bytes'] for n in floor_graph.nodes}
    extras = {}
    priority = {}
    for stage in stages:
        values = {}
        for occ in stage.occurrences:
            kernel = nodes[occ]
            target = kernel.profile.requests['memory_bytes']
            minimum = floors[occ]
            terminal = kernel.configuration.get('terminal_memory')
            if terminal and 'publication_workspace' not in kernel.configuration:
                conventional = bounds.max_row_bytes + bounds.max_batch_bytes + terminal.get('metadata_bytes', 0)
                priority[occ] = max(0, min(target, conventional) - minimum)
            output_reserve = kernel.configuration.get('call_output_min_bytes')
            if output_reserve is not None:
                # Each overlapping row call retains its sealed output reserve.
                # Give those slots and the terminal's ordinary working window
                # the same optional priority before growing codec buffers.
                # This is not a new floor: tight plans still admit fewer calls
                # by actual input bytes under the unchanged runtime window.
                calls = kernel.configuration.get('concurrency', 1)
                priority[occ] = min(max(0, target - minimum), max(0, calls - 1) * output_reserve)
            if kernel.kind in MEASURED_KINDS and owns_member_windows(stage):
                continue  # The region/native placement already granted its own working set.
            if target > minimum:
                values[occ] = target - minimum
        extras[stage.stage_id] = values

    from .dataflow_place import _source_hosts, _host_profile_capable, _resident_replicas, _source_widths
    source_widths = _source_widths(stages, source_snapshots)
    eligible_hosts = {}
    for stage in stages:
        eligible = tuple(host for host in _source_hosts(hosts, stage.occurrences, source_domains)
            if _host_profile_capable(stage.profile, host)
            and stage.profile.requests['cpu_millis'] <= host.logical_resources.get(
                'cpu_millis', host.logical_resources.get('cpu', 0) * 1000)
            and max(stage.resident_bytes, stage.profile.requests['memory_bytes']) + instance_overheads.get(stage.stage_id, 0)
                <= host.logical_resources.get('memory_bytes', 0))
        if not eligible:
            raise _error('RESOURCE_INFEASIBLE', 'No source-capable host can hold the original stage floor')
        eligible_hosts[stage.stage_id] = eligible
    shares = {}
    capture_growth = {}
    publication_share = Fraction(1)
    priority_growth = {}
    for ids in residency.simultaneous_groups:
        group = [by_id[name] for name in ids]
        def replicas(stage):
            count = _resident_replicas(stage, group, source_widths=source_widths)
            if count != min(len(stage.partitions), stage.replica_target):
                raise _error('INVALID_CONTRACT', 'Whole codec slack requires finalized actual replica targets')
            return count
        footprint = sum((max(s.resident_bytes, s.profile.requests['memory_bytes'])
                         + instance_overheads.get(s.stage_id, 0)) * replicas(s) for s in group)
        # Aggregate cluster headroom may strand an indivisible worker. Only
        # grow optional windows from room safe under any existing placement.
        smallest_host = min(int(host.logical_resources.get('memory_bytes', 0))
                            for stage in group for host in eligible_hosts[stage.stage_id])
        capacity = min(bounds.max_resident_bytes - reservation.reserved(ids), smallest_host)
        remaining = max(0, capacity - footprint)
        # Share room between the terminal's normal codec/index workspace and
        # declared concurrent output slots before extra codec buffering. Both
        # remain measured, optional windows inside the same admitted group.
        primary = sum(sum(priority.get(occ, 0) for occ in s.occurrences) * replicas(s) for s in group)
        primary_share = min(Fraction(1), Fraction(remaining, primary)) if primary else 0
        for s in group:
            for occ in s.occurrences:
                priority_growth[occ] = int(primary_share * priority.get(occ, 0))
        assigned = sum(sum(priority_growth[occ] for occ in s.occurrences) * replicas(s) for s in group)
        remaining -= assigned
        capture = {}
        for stage in group:
            preferred = capture_preferences.get(stage.stage_id, 0)
            limits = stage.profile.limits or {}
            if 'memory_bytes' in limits:
                preferred = min(preferred, max(0, limits['memory_bytes']
                    - stage.resident_bytes - instance_overheads.get(stage.stage_id, 0)
                    - sum(extras[stage.stage_id].values())))
            capture[stage.stage_id] = preferred
        optional = sum((sum(extras[s.stage_id].values()) + capture[s.stage_id])
                       * replicas(s) for s in group) - assigned
        publishing = not reservation.scoped or bool(reservation.stages.intersection(ids))
        if publishing:
            optional += publication_extra
        share = min(Fraction(1), Fraction(remaining, optional)) if optional else Fraction(1)
        if publishing:
            publication_share = min(publication_share, share)
        for stage in group:
            capture_growth[stage.stage_id] = int(share * capture[stage.stage_id])
            demand = sum(extras[stage.stage_id].values())
            if demand:
                shares[stage.stage_id] = share

    selected = []
    for stage in stages:
        share = shares.get(stage.stage_id, 1)
        overrides = {}
        growth = capture_growth.get(stage.stage_id, 0)
        for occ, extra in extras[stage.stage_id].items():
            first = priority_growth.get(occ, 0)
            increment = first + int(share * (extra - first))
            if increment < extra:
                overrides[occ] = floors[occ] + increment
            growth += increment
        if growth:
            # Store the exact grant consumed by the existing worker codec guard.
            total = max(stage.resident_bytes, stage.profile.requests['memory_bytes']) + growth
            split = ({} if stage.work_buffer_bytes is None else
                     {'work_buffer_bytes': total - stage.instance_resident_bytes})
            stage = replace(stage, resident_bytes=total, **split, profile=replace(stage.profile,
                requests={**stage.profile.requests, 'memory_bytes': total}))
        if overrides:
            stage = replace(stage, kernel_memory_bytes=overrides)
        selected.append(stage)
    publication = reservation.bytes + int(publication_share * publication_extra)
    return tuple(selected), reservation.base + publication


def _model_profile(resource_role, bounds, concurrency, state, *, operation=None,
                   codec_workspace=True):
    # Native actors carry the same typed records as ordinary kernels. Their
    # codec copies must fit the original stage grant too; input+output alone
    # is not that peak. Keep one planner and every explicit worker constraint.

    profile = default_profile(operation, bounds=bounds, state=state,
        codec_workspace=codec_workspace, concurrency=concurrency)
    requests = dict(profile.requests)
    resources = getattr(getattr(operation, 'native_options', None), 'worker_resources', None) or {}
    if 'cpu' not in resources:
        requests['cpu_millis'] = 100
    if resource_role == 'gpu' and 'accelerators' not in requests:
        requests['accelerators'] = [{'type': 'gpu', 'count': 1}]
    return ResourceProfile(requests=requests, limits=profile.limits, requirements=profile.requirements)
