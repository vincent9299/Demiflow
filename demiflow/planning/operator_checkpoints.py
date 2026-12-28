"""Seal original logical edges and operator workspace declarations together."""
from dataclasses import replace

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.shared_actor_groups import shared_actor_groups


def _uses_demand_proof(graph, unit_limits):
    """Version directed-demand ingress, pending-token and finite-tail proofs."""
    return (all('format_capacity_bytes' in value for value in unit_limits.values())
        or all('row_payload_bytes' in value for value in unit_limits.values())
        and any(node.kernel.kind in ('LimitOp', 'take', 'iter_rows', 'iter_batches', 'run') for node in graph.nodes))


def _restore_memberships(graph, stages, exchanges):
    """One serial work restore holds its own units and exact foreign producers.

    Cold preparation releases that selection before advancing to another
    work. Completed carrier refs live in the original control account; they
    do not retain every decoded carrier in the operation workspace.
    """
    from demiflow.execution.contracts.operator_routes import operator_route_producers
    specs = {spec.edge_id: spec for spec in exchanges}
    result = []
    for stage in stages:
        own = set(stage.occurrences)
        incoming = [edge for edge in graph.edges if edge.consumer in own and edge.producer not in own]
        for partition in stage.partitions:
            members = {occ: {partition} for occ in own}
            for edge in incoming:
                members.setdefault(edge.producer, set()).update(operator_route_producers(specs[edge.edge_id], partition))
            result.append({occ: len(partitions) for occ, partitions in members.items()})
    return tuple(result)


def operator_workspace_kernel(kernel, limits, *, bounds, declared):
    """Keep consumer append room beside the admitted local producer window."""
    from demiflow.execution.contracts.operator_checkpoint_spec import operator_input_capacity
    from demiflow.execution.contracts.dataflow import MIN_TERMINAL_INDEX
    bounded = operator_input_capacity(kernel, limits)
    reduction = (kernel.configuration.get('codec_min_bytes', 0)
                 - bounded.configuration.get('codec_min_bytes', 0))
    memory = kernel.profile.requests['memory_bytes'] - reduction
    capacity = limits.get('format_capacity_bytes')
    if capacity is not None and kernel.configuration.get('terminal_memory'):
        # RecordBlocks retains the input's encoded frame and its original
        # resident metadata beside the first block/index. A measured terminal
        # cannot lose this append window to optional checkpoint buffer slack.
        memory = max(memory, min(declared.profile.requests['memory_bytes'],
                                 2 * capacity + MIN_TERMINAL_INDEX))
        return declared.with_memory_bytes(memory, sealed_bounds=bounds)
    return bounded.with_memory_bytes(memory, sealed_bounds=bounds) if (
        memory != bounded.profile.requests['memory_bytes']) else bounded


def initial_format_capacity(bounds):
    # Small business rows still carry independently bounded Record/control
    # metadata. Do not cap every codec trial at payload bytes alone. This is
    # only the first placement trial: the existing solver must reserve the
    # whole window and actual codecs still admit every allocation within it.
    return min(bounds.max_resident_bytes,
        max(bounds.max_row_bytes + bounds.max_batch_bytes, bounds.max_control_bytes))


def admit_operator_checkpoint_windows(graph, floor_graph, stages, exchanges, *, hosts, bounds, policy,
                                      sources, splits, constants_ref=None, source_domains=None, check_deadline=None,
                                      fixed_window=None, bounded_format=False):
    """Fit original unit windows and serial verification before optional slack.

    Only physical buffering decreases during this search. Business batches,
    state/row limits, logical topology and source partitions remain unchanged.
    A selected independent protocol never falls back to an old global cut.
    """
    from demiflow.execution.compiler_support.capabilities import (
        operator_checkpoint_unit_limits, operator_checkpoint_stage_memory,
        operator_checkpoint_verification_memory, operator_checkpoint_storage_requirement,
        operator_checkpoint_storage_floor,
    )
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    from .dataflow_place import (solve_residency, _share_exchange_storage,
                                _kernel_spill_reservation, _source_widths)
    from .dataflow_compositions import physical_instance_overhead
    groups = shared_actor_groups(graph)
    failure = None
    # Buffer trials change only the optional work windows. The inventory
    # below replaces those fields with the same complete ceiling, so its
    # physical shell proof is identical for a stage at that ceiling. Keep
    # this passive result only inside this one immutable layout search.
    shell_costs = {}
    # Prefer complete format proofs. Unknown callback output shapes can use
    # the original runtime's measured byte windows when their complete nominal
    # maxima do not fit. The same solver admits every window beside business;
    # no callback is sampled and no business row/state ceiling is changed.
    # A narrower scan has fewer live replicas. Spending that slack on the
    # nominal maximum format can overflow the driver's completion lane.
    # Use the original bounded codec trials for this optional layout.
    capacities = [None]
    capacity = initial_format_capacity(bounds)
    while capacity >= 4096:
        capacities.append(capacity)
        capacity //= 2
    floor_nodes = {node.occurrence_id: node for node in floor_graph.nodes}
    declared_kernels = {node.occurrence_id: node.kernel for node in graph.nodes}
    run_close = any(kernel.kind == 'run' for kernel in declared_kernels.values())
    unit_counts = {occ: len(stage.partitions) for stage in stages for occ in stage.occurrences}
    memberships = None
    stage_groups = {stage.stage_id: _stage_group_indices(stage, groups) for stage in stages}

    # One terminal must fit even at one active Work. Changing the row
    # window or codec cannot shrink its manifest and ordinary completion.
    terminal_too_large = (not graph.jobs and any(n.kind == 'terminal' for n in graph.nodes)
                          and operator_checkpoint_storage_floor(bounds=bounds) > bounds.max_spill_bytes)
    trials = 0

    def fit(capacity, rows):
        nonlocal failure, memberships, trials
        if check_deadline is not None:
            try:
                check_deadline()
            except DataflowError as error:
                reason = failure.code if failure is not None else 'no admission yet'
                error.add_note(f'Checkpoint window search completed {trials} trials, last refusal: {reason}')
                raise
        trials += 1
        limits = operator_checkpoint_unit_limits(graph, stages=stages, exchanges=exchanges,
            sources=sources, splits=splits, policy=policy, bounds=bounds, output_rows=rows,
            expansion_proof=True, payload_proof=True, demand_proof=True, close_proof=True,
            format_capacity_bytes=capacity, state_capacity_proof=capacity is not None,
            image_capacity_proof=capacity is not None, finite_replay_proof=capacity is not None,
            input_capacity_proof=capacity is not None, spool_index_proof=capacity is not None,
            value_dependency_proof=bool(graph.jobs) and capacity is not None,
            attempt_only_proof=capacity is not None, run_close_proof=run_close, progress_revision=5)
        if limits is None:
            return None
        if terminal_too_large:
            raise DataflowError('RESOURCE_INFEASIBLE',
                'Independent checkpoint storage cannot fit its original candidate and completion bounds')
        # Revision 4 uses the existing per-work restore lifetime for every
        # action. Older sealed budgets keep their original aggregate proof.
        per_work = (next(iter(limits.values())).get('progress_revision', 0) >= 4 or graph.jobs or run_close)
        if per_work and memberships is None:
            memberships = _restore_memberships(graph, stages, exchanges)
        operation = operator_checkpoint_verification_memory(limits, bounds=bounds,
            unit_counts=unit_counts, restore_memberships=memberships if per_work else None)
        if operation is None:
            failure = DataflowError('RESOURCE_INFEASIBLE',
                'Independent checkpoint verification cannot fit its original resident budget')
            return None
        proposed = []
        for stage in stages:
            saving, windows = 0, dict(stage.kernel_memory_bytes or {})
            for occurrence in stage.occurrences:
                kernel = floor_nodes[occurrence].kernel
                bounded = operator_workspace_kernel(kernel, limits[occurrence], bounds=bounds,
                    declared=declared_kernels[occurrence])
                reduction = kernel.profile.requests['memory_bytes'] - bounded.profile.requests['memory_bytes']
                if reduction:
                    windows[occurrence] = windows.get(occurrence, kernel.profile.requests['memory_bytes']) - reduction
                    saving += reduction
            additional = sum(operator_checkpoint_stage_memory([limits[occ] for occ in stage.occurrences],
                groups=stage_groups[stage.stage_id]).values())
            candidate = replace(stage, kernel_memory_bytes=windows or stage.kernel_memory_bytes)
            work = stage.work_buffer_bytes - saving + additional
            # A shared business stage can retain one state allowance while a
            # complete nominal checkpoint format still proves per-occurrence
            # ownership. Admit that same declaration floor here, before the
            # residency solver, instead of rejecting its later declaration.
            business = _operator_business_bytes(floor_nodes,
                candidate, bounds=bounds,
                shared_state=all('input_resident_bytes' in limits[occ] for occ in stage.occurrences))
            missing = max(0, business + additional - work)
            memory = max(stage.resident_bytes, stage.profile.requests['memory_bytes']) - saving + additional + missing
            proposed.append(replace(candidate, resident_bytes=memory,
                work_buffer_bytes=work + missing,
                profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': memory})))
        proposed = tuple(proposed)
        try:
            # Buffer choices must leave room for the real physical shell.
            # Otherwise a bare work can pass here, exhaust all optional slack,
            # and fail only when final composition adds its fixed inventory.
            charged = []
            for stage in proposed:
                # Optional slack can add a per-kernel window for every member.
                # Reserve that final DTO shape before maximizing this local
                # checkpoint window. Otherwise a nearly full candidate fits,
                # then its final window table adds a few KiB beyond the grant.
                # These maxima size metadata only; no such grant is emitted.
                ceiling = max(bounds.max_resident_bytes, stage.resident_bytes)
                key = stage.stage_id, ceiling
                if key not in shell_costs:
                    inventory = replace(stage, kernel_memory_bytes={occ: ceiling for occ in stage.occurrences},
                        resident_bytes=ceiling,
                        work_buffer_bytes=(None if stage.work_buffer_bytes is None else
                                           ceiling - stage.instance_resident_bytes),
                        profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': ceiling}))
                    shell_costs[key] = physical_instance_overhead(
                        graph, (inventory,), bounds=bounds, constants_ref=constants_ref)
                memory = stage.resident_bytes + shell_costs[key]
                charged.append(replace(stage, resident_bytes=memory,
                    work_buffer_bytes=memory - stage.instance_resident_bytes,
                    profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': memory})))
            residency = solve_residency(tuple(charged), exchanges, hosts=hosts, bounds=bounds,
                max_active_workers=policy.max_active_workers,
                max_cpu_millis=sealed_execution_ceilings(graph).get('cpu_millis'),
                publication_reservation=PublicationReservation(floor_graph, proposed, bounds,
                    operator_workspace_bytes=operation), source_domains=source_domains, source_snapshots=sources)
            # Most rejected windows already exceed memory. Compute the full
            # storage/codec proof only for a candidate that can be resident;
            # it still must pass before any layout is accepted or sealed.
            storage = operator_checkpoint_storage_requirement(limits, graph=graph, stages=stages,
                exchanges=exchanges, sources=sources, splits=splits, policy=policy, bounds=bounds,
                finite_tails=_uses_demand_proof(graph, limits),
                run_close_proof=run_close)
            if storage is None:
                # Unit and verification owners already proved this candidate.
                # A rejected storage window is a resource failure; preserve it
                # so placement can try its other bounded transport layouts.
                failure = DataflowError('RESOURCE_INFEASIBLE',
                    'Independent checkpoint storage cannot fit its original candidate and completion bounds')
                return None
            selected_exchanges = exchanges
            if any(edge.mode != 'memory_incremental' for edge in exchanges):
                # Incremental parking and finite handoff share the same run
                # storage as P. Fit both here before accepting these windows.
                from demiflow.execution.compiler_support.capabilities import (checkpoint_business_minimum,
                                                                              minimum_record_storage)
                ordinary = (bounds.max_spill_bytes - storage - checkpoint_business_minimum(bounds=bounds)
                    - _kernel_spill_reservation(proposed, residency.simultaneous_groups,
                        source_widths=_source_widths(proposed, sources)))
                if ordinary <= 0:
                    raise DataflowError('RESOURCE_INFEASIBLE', 'Durable work cannot retain original checkpoint material')
                selected_exchanges = _share_exchange_storage(exchanges, replace(bounds, max_spill_bytes=ordinary))
                minimum = minimum_record_storage(bounds=bounds)
                from demiflow.execution.contracts.operator_checkpoint_spec import operator_finite_frame_capacity
                producers = {edge.edge_id: edge.producer for edge in graph.edges}
                def minimum_extent(edge):
                    measured = operator_finite_frame_capacity(limits[producers[edge.edge_id]])
                    # Finite writers enforce the same sealed frame capacity
                    # before append. A maximum nominal scratch tail is not
                    # the minimum extent for one such original record. The
                    # whole finite input still obeys its actual storage cap.
                    return min(minimum, measured) if edge.mode == 'finite_sealed' and measured is not None else minimum
                if any(edge.mode != 'memory_incremental' and edge.storage_bytes < min(original.storage_bytes, minimum_extent(edge))
                       for original, edge in zip(exchanges, selected_exchanges)):
                    raise DataflowError('RESOURCE_INFEASIBLE', 'Finite work lacks its original minimum material extent')
                residency = solve_residency(tuple(charged), selected_exchanges, hosts=hosts, bounds=bounds,
                    max_active_workers=policy.max_active_workers,
                    max_cpu_millis=sealed_execution_ceilings(graph).get('cpu_millis'),
                    publication_reservation=PublicationReservation(floor_graph, proposed, bounds,
                        operator_workspace_bytes=operation), source_domains=source_domains, source_snapshots=sources)
        except DataflowError as error:
            if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                raise
            failure = error
            return None
        return proposed, selected_exchanges, residency, limits, operation, storage
    if fixed_window is not None:
        # Optional co-location must pay the full cost of the original buffer
        # under its new owners. Do not trade a smaller window for fewer Works.
        selected = fit(*fixed_window)
        if selected is None:
            if failure is not None:
                raise failure
            raise DataflowError('RESOURCE_INFEASIBLE', 'Cannot preserve the original operator save window')
        return selected
    # Rows and bytes describe retained buffers, never a save trigger.
    options = capacities[1:] if bounded_format else capacities
    for capacity, rows in ((capacity, rows) for capacity in options for rows in (128, 64, 32, 16, 8, 4, 2, 1)):
        if rows > bounds.max_pending_events:
            continue
        selected = fit(capacity, rows)
        if selected is None:
            continue
        if rows < 128:
            # Halving can leave almost half the admitted row buffer unused.
            # Refine only this successful bracket with the same complete
            # memory, cold-reader and storage proofs. The physical format
            # already accepts any bounded row count, including older plans.
            low_rows, high_rows = rows, min(2 * rows, 128, bounds.max_pending_events + 1)
            while high_rows - low_rows > 1:
                middle_rows = (low_rows + high_rows) // 2
                refined = fit(capacity, middle_rows)
                if refined is None:
                    high_rows = middle_rows
                else:
                    low_rows, selected = middle_rows, refined
            rows = low_rows
        if capacity is not None:
            # Halving finds a feasible bracket cheaply, but can strand almost
            # half the available codec window. Refine only this successful
            # row count, to the original 4 KiB search granularity. Each trial
            # repeats the full residency/storage proof; no runtime allocation
            # or row/state ceiling changes. The finite capacity bounds the
            # number of extra queries logarithmically.
            low, high = capacity, min(2 * capacity, capacities[1])
            while high - low > 4096:
                middle = low + ((high - low) // 8192) * 4096
                refined = fit(middle, rows)
                if refined is None:
                    high = middle
                else:
                    low, selected = middle, refined
        return selected
    if failure is not None:
        raise failure
    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent checkpoints lack complete original local owner proofs',
        context={'resource_scope': 'operator_checkpoint_layout'})


def compile_operator_checkpoint_dataflow(graph, snapshots, splits, *, execution, policy, hosts, bounds,
                                         constants_ref, source_domains=None, finite_spool_bound=None, node_groups=None,
                                         check_deadline=None):
    """Compile an explicit independent-protocol plan through original placement.

    This explicit internal entry shares the ordinary compiler default. It has
    no user runtime flag, alternate allocator or dual checkpoint authority.
    Unsupported owner adapters fail before any execution starts.
    """
    from .dataflow_place import compile_physical_dataflow
    return compile_physical_dataflow(graph, snapshots, splits, execution=execution, policy=policy,
        hosts=hosts, bounds=bounds, constants_ref=constants_ref, source_domains=source_domains,
        finite_spool_bound=finite_spool_bound, node_groups=node_groups, _operator_checkpoints=True,
        check_deadline=check_deadline)


def validate_operator_checkpoint_topology(graph, physical):
    """Authenticate exact logical ownership, including every fused internal edge.

    This identity check is also usable for read-only sealed history. It does
    not load programs, open sources, grant memory or activate a protocol.
    """
    spec = physical.operator_checkpoint
    if spec is None:
        return
    nodes = {node.occurrence_id: node for node in graph.nodes}
    from demiflow.execution.contracts.operator_checkpoint_spec import VALUE_DEPENDENCY_SCHEMA, VALUE_DEPENDENCY_SCHEMAS, ATTEMPT_ONLY_SCHEMA, ATTEMPT_ONLY_SCHEMAS, RUN_CLOSE_CAPACITY_SCHEMA, RUN_CLOSE_SCHEMAS
    from demiflow.execution.contracts.value_dependencies import reference_only_sources
    row_occurrences = set(nodes) - (reference_only_sources(graph)
        if spec['schema'] in VALUE_DEPENDENCY_SCHEMAS else set())
    if tuple(tuple(group) for group in spec.get('groups', ())) != shared_actor_groups(graph):
        raise DataflowError('FENCED', 'Atomic checkpoint groups differ from original shared actor ownership')
    if (set(spec['units']) != row_occurrences
            or graph.jobs and spec['schema'] not in VALUE_DEPENDENCY_SCHEMAS
            or not graph.jobs and spec['schema'] == VALUE_DEPENDENCY_SCHEMA):
        raise DataflowError('FENCED', 'Operator checkpoint specification omits original graph nodes')
    opaque = any(node.kernel.state == 'nonrecoverable' for node in graph.nodes)
    if (spec['schema'] != RUN_CLOSE_CAPACITY_SCHEMA and opaque != (spec['schema'] == ATTEMPT_ONLY_SCHEMA)
            or opaque and physical.recovery != 'attempt_only'):
        raise DataflowError('FENCED', 'Opaque state progress cannot authorize resumable execution')
    chunk_members = {occ for policy in physical.chunk_policies.values() for occ in policy.occurrences}
    for occurrence, template in spec['units'].items():
        node = nodes[occurrence]
        adapter = node.kind if node.kind in ('source', 'terminal') else 'kernel'
        scope = 'source' if adapter == 'source' else 'chunk' if occurrence in chunk_members else 'partition'
        if (template['scope_kind'] != scope or template['state_adapter'] != adapter
                or tuple(template['inputs']) != tuple(sorted(edge.edge_id for edge in graph.edges if edge.consumer == occurrence))
                or tuple(template['outputs']) != tuple(sorted(edge.edge_id for edge in graph.edges if edge.producer == occurrence))):
            raise DataflowError('FENCED', 'Operator checkpoint scope or logical edge differs from the sealed graph')


def bind_operator_checkpoint_spec(graph, physical, *, unit_limits, driver_workspace_bytes):
    """Bind complete 09/13 owner declarations to the immutable physical digest.

    Call only after placement has admitted these bytes beside business and
    fixed instance costs. This function cannot enlarge an existing grant or
    silently fall back to global cuts if a declaration is missing.
    """
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    declaration = operator_checkpoint_declaration(graph, stages=physical.stages,
        chunk_policies=physical.chunk_policies, unit_limits=unit_limits,
        driver_workspace_bytes=driver_workspace_bytes, bounds=physical.bounds)
    if (physical.control_layout is None
            or driver_workspace_bytes > physical.control_layout['operation_bytes']):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator verification lacks its original serial driver workspace')
    candidate = replace(physical, operator_checkpoint=declaration, plan_id='0' * 64)
    validate_operator_checkpoint_topology(graph, candidate)
    return replace(candidate, plan_id=compute_physical_digest(candidate))


def operator_checkpoint_declaration(graph, *, stages, chunk_policies, unit_limits, driver_workspace_bytes, bounds, run_close_proof=False):
    """Assemble passive unit/edge facts before sealing the final control layout.

    A v8 planning candidate can carry these owner declarations. It remains
    non-executable until the original v9 control/composition proof is sealed.
    """
    from demiflow.execution.contracts.operator_checkpoint_spec import (
        SCHEMA, GROUP_SCHEMA, EXPANSION_SCHEMA, PAYLOAD_SCHEMA, DEMAND_SCHEMA, CLOSE_SCHEMA,
        IMAGE_CAPACITY_SCHEMA, FINITE_REPLAY_SCHEMA, INPUT_CAPACITY_SCHEMA, SPOOL_INDEX_SCHEMA,
        VALUE_DEPENDENCY_SCHEMA, ATTEMPT_ONLY_SCHEMA, RUN_CLOSE_SCHEMA, RUN_CLOSE_CAPACITY_SCHEMA)
    from demiflow.execution.compiler_support.capabilities import operator_checkpoint_stage_memory
    from demiflow.execution.contracts.value_dependencies import reference_only_sources
    if set(unit_limits) != {node.occurrence_id for node in graph.nodes} - reference_only_sources(graph):
        raise DataflowError('FENCED', 'Operator checkpoint resources must cover every original occurrence')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    chunk_members = {occ for policy in chunk_policies.values() for occ in policy.occurrences}
    units, stage_limits = {}, {}
    groups = shared_actor_groups(graph)
    for stage in stages:
        limits = [unit_limits[occ] for occ in stage.occurrences]
        stage_limits[stage.stage_id] = operator_checkpoint_stage_memory(limits,
            groups=_stage_group_indices(stage, groups))
        # Kernel grants include fixed instances, already charged separately
        # from this work window by the original physical composition.
        business = _operator_business_bytes(nodes, stage, bounds=bounds,
            shared_state=all('input_resident_bytes' in value for value in limits))
        if stage.work_buffer_bytes is None or business + sum(stage_limits[stage.stage_id].values()) > stage.work_buffer_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Operator owners do not fit beside their original business windows')
        for occurrence in stage.occurrences:
            node = nodes[occurrence]
            adapter = node.kind if node.kind in ('source', 'terminal') else 'kernel'
            units[occurrence] = dict(stage_id=stage.stage_id,
                scope_kind='source' if adapter == 'source' else 'chunk' if occurrence in chunk_members else 'partition',
                state_adapter=adapter,
                inputs=sorted(edge.edge_id for edge in graph.edges if edge.consumer == occurrence),
                outputs=sorted(edge.edge_id for edge in graph.edges if edge.producer == occurrence),
                limits=unit_limits[occurrence])
    expansion = all('output_payload_bytes' in unit['limits'] for unit in units.values())
    payload = all('row_payload_bytes' in unit['limits'] for unit in units.values())
    if payload and not expansion:
        raise DataflowError('INVALID_CONTRACT', 'Closed payload proof requires complete original expansion limits')
    # Select v6 for directed-demand owner proofs. Other plans retain v5;
    # loading v1-v5 recomputes their unchanged historical arithmetic.
    demand = _uses_demand_proof(graph, unit_limits)
    close = demand and any(node.kernel.kind in ('iter_rows', 'iter_batches') for node in graph.nodes)
    measured = all('format_capacity_bytes' in unit['limits'] for unit in units.values())
    if measured and not payload:
        raise DataflowError('INVALID_CONTRACT', 'Measured capacity requires complete original operator proofs')
    finite_replay = all('replay_root_count' in unit['limits'] for unit in units.values())
    if finite_replay and not measured:
        raise DataflowError('INVALID_CONTRACT', 'Finite replay requires complete original image capacity')
    bounded_input = all('input_resident_bytes' in unit['limits'] for unit in units.values())
    if bounded_input and not finite_replay:
        raise DataflowError('INVALID_CONTRACT', 'Input capacity requires complete original producer windows')
    if graph.jobs and not (bounded_input and all('spool_index_roots' in unit['limits'] for unit in units.values())):
        raise DataflowError('INVALID_CONTRACT', 'Value dependencies require complete original local owner proofs')
    opaque = any(node.kernel.state == 'nonrecoverable' for node in graph.nodes)
    if opaque and not all('spool_index_roots' in unit['limits'] for unit in units.values()):
        raise DataflowError('INVALID_CONTRACT', 'Attempt-only progress requires complete original owner proofs')
    return dict(schema=(RUN_CLOSE_CAPACITY_SCHEMA if all('format_capacity_bytes' in unit['limits']
        for unit in units.values()) else RUN_CLOSE_SCHEMA) if run_close_proof else ATTEMPT_ONLY_SCHEMA if opaque else VALUE_DEPENDENCY_SCHEMA if graph.jobs else SPOOL_INDEX_SCHEMA if all('spool_index_roots' in unit['limits'] for unit in units.values()) else INPUT_CAPACITY_SCHEMA if bounded_input else FINITE_REPLAY_SCHEMA if finite_replay else IMAGE_CAPACITY_SCHEMA if measured else CLOSE_SCHEMA if close else DEMAND_SCHEMA if demand else PAYLOAD_SCHEMA if payload else EXPANSION_SCHEMA if expansion else GROUP_SCHEMA if groups else SCHEMA,
        units=units, stages=stage_limits, driver_workspace_bytes=driver_workspace_bytes,
        **(dict(groups=groups) if groups or expansion else {}))


def validate_operator_checkpoint_resources(graph, physical, *, completion_bound=True):
    """Recheck admitted coexistence when loading an executable sealed plan."""
    if physical.operator_checkpoint is None:
        return
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    spec = physical.operator_checkpoint
    from demiflow.execution.compiler_support.capabilities import (
        operator_checkpoint_unit_limits, operator_checkpoint_verification_memory,
        operator_checkpoint_storage_requirement, checkpoint_business_minimum,
    )
    actual = {occ: unit['limits'] for occ, unit in spec['units'].items()}
    from demiflow.execution.contracts.operator_checkpoint_spec import (
        EXPANSION_SCHEMAS, RESTORE_SCHEMAS, PAYLOAD_SCHEMAS, DEMAND_SCHEMAS, CLOSE_SCHEMAS,
        CAPACITY_SCHEMAS, STATE_CAPACITY_SCHEMAS, IMAGE_CAPACITY_SCHEMAS, FINITE_REPLAY_SCHEMAS,
        INPUT_CAPACITY_SCHEMAS, SPOOL_INDEX_SCHEMAS, VALUE_DEPENDENCY_SCHEMAS, ATTEMPT_ONLY_SCHEMA, ATTEMPT_ONLY_SCHEMAS, RUN_CLOSE_CAPACITY_SCHEMA, RUN_CLOSE_SCHEMAS)
    rows = {value['output_rows'] for value in actual.values()}
    if (len(rows) != 1 or any(value['output_segments'] % value['output_streams']
            for value in actual.values() if value['output_streams'])):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent local buffering requires its original complete owner proof')
    # Reuse admission's original owner query and base window. A source or
    # one-result row call has a smaller proven window; taking the smallest
    # unit's limit as the base would silently shrink a fixed-batch expander.
    capacities = {value.get('format_capacity_bytes') for value in actual.values()}
    if len(capacities) != 1 or (spec['schema'] in CAPACITY_SCHEMAS) != (None not in capacities):
        raise DataflowError('FENCED', 'Operator capacities differ from their original proof version')
    progress_revisions = {value.get('progress_revision', 0) for value in actual.values()}
    if len(progress_revisions) != 1:
        raise DataflowError('FENCED', 'Operator input progress mixes proof revisions')
    expected = operator_checkpoint_unit_limits(graph, stages=physical.stages, exchanges=physical.exchanges,
        sources=physical.sources, splits=physical.splits, policy=physical.policy, bounds=physical.bounds,
        # Zero is the original full-row proof, including plans sealed before
        # rename had a bounded encoding. Recompute every limit in either case.
        sealed_payload_bytes=next(iter(actual.values())).get('row_payload_bytes'),
        output_rows=next(iter(rows)), restore_proof=spec['schema'] in RESTORE_SCHEMAS,
        expansion_proof=spec['schema'] in EXPANSION_SCHEMAS, payload_proof=spec['schema'] in PAYLOAD_SCHEMAS,
        demand_proof=spec['schema'] in DEMAND_SCHEMAS, close_proof=spec['schema'] in CLOSE_SCHEMAS,
        format_capacity_bytes=next(iter(capacities)), state_capacity_proof=spec['schema'] in STATE_CAPACITY_SCHEMAS,
        image_capacity_proof=spec['schema'] in IMAGE_CAPACITY_SCHEMAS,
        finite_replay_proof=spec['schema'] in FINITE_REPLAY_SCHEMAS,
        input_capacity_proof=spec['schema'] in INPUT_CAPACITY_SCHEMAS,
        spool_index_proof=spec['schema'] in SPOOL_INDEX_SCHEMAS,
        value_dependency_proof=bool(graph.jobs) and spec['schema'] in VALUE_DEPENDENCY_SCHEMAS,
        attempt_only_proof=spec['schema'] in ATTEMPT_ONLY_SCHEMAS,
        run_close_proof=spec['schema'] in RUN_CLOSE_SCHEMAS,
        progress_revision=next(iter(progress_revisions)))
    if expected is None or expected != actual:
        raise DataflowError('FENCED', 'Operator unit windows differ from their original owner proofs')
    operation = operator_checkpoint_verification_memory(expected, bounds=physical.bounds,
        unit_counts={occ: len(stage.partitions) for stage in physical.stages for occ in stage.occurrences},
        restore_memberships=(_restore_memberships(graph, physical.stages, physical.exchanges)
            if next(iter(progress_revisions)) >= 4 or spec['schema'] in RUN_CLOSE_SCHEMAS
                or graph.jobs and spec['schema'] in VALUE_DEPENDENCY_SCHEMAS else None))
    storage = operator_checkpoint_storage_requirement(expected, graph=graph, stages=physical.stages,
        exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
        policy=physical.policy, bounds=physical.bounds, finite_tails=spec['schema'] in DEMAND_SCHEMAS,
        run_close_proof=spec['schema'] in RUN_CLOSE_SCHEMAS)
    if (operation is None or spec['driver_workspace_bytes'] != operation or storage is None
            or storage != physical.checkpoint_storage_bytes
            or physical.residency.required_spill_bytes + checkpoint_business_minimum(bounds=physical.bounds)
                > physical.bounds.max_spill_bytes):
        raise DataflowError('FENCED', 'Operator checkpoint storage or verification differs from its original owner proof '
            f'(storage={storage}/{physical.checkpoint_storage_bytes}, '
            f'verification={operation}/{spec["driver_workspace_bytes"]}, '
            f'spill={physical.residency.required_spill_bytes}+{checkpoint_business_minimum(bounds=physical.bounds)}'
            f'/{physical.bounds.max_spill_bytes})')
    reservation = PublicationReservation.from_physical(graph, physical)
    if (physical.control_layout is None and completion_bound
            or physical.control_layout is not None
                and reservation.operation_bytes > physical.control_layout['operation_bytes']):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator verification lost its original driver workspace')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    for stage in physical.stages:
        business = _operator_business_bytes(nodes, stage, bounds=physical.bounds,
            shared_state=spec['schema'] in INPUT_CAPACITY_SCHEMAS)
        if stage.work_buffer_bytes is None or business + sum(spec['stages'][stage.stage_id].values()) > stage.work_buffer_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Operator owners cannot borrow their live business windows')


def _operator_business_bytes(nodes, stage, *, bounds, shared_state):
    business = sum((stage.kernel_memory_bytes or {}).get(occ,
        nodes[occ].kernel.profile.requests.get('memory_bytes', 0)) for occ in stage.occurrences
        ) - stage.instance_resident_bytes
    if shared_state:
        from demiflow.execution.contracts.dataflow import shared_binding
        for occurrence in stage.occurrences:
            kernel = nodes[occurrence].kernel
            config = kernel.configuration
            binding = shared_binding(config, occurrence)
            # Match 04's original mandatory shared-actor co-location. Each
            # callback keeps its input/output grant, but the same default
            # mutable state allowance exists only once in this physical work.
            # Explicit grants, auxiliary state and thread-borrowed state have
            # no removable duplicate. Historical specifications keep theirs.
            if (binding and occurrence != binding['state_owner'] and 'codec_min_bytes' in config
                    and not config.get('shared_auxiliary_state', False)
                    and kernel.state != 'none' and not config.get('thread_attempt')):
                business -= bounds.max_state_bytes
    return business


def _stage_group_indices(stage, groups):
    result = []
    for group in groups:
        if set(group).intersection(stage.occurrences):
            if not set(group) <= set(stage.occurrences):
                raise DataflowError('FENCED', 'Original shared actor group crosses Worker stages')
            result.append(tuple(stage.occurrences.index(occ) for occ in group))
    return result
