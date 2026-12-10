"""Lower a training declaration into job value ports and finite ordinary row branches."""
from dataclasses import replace
from collections.abc import Mapping

from ..data.native_options import parse_native_options
from ..data.plan import CallableSpec, MapBatchesOp
from ..execution.contracts.dataflow import FitJobNode, FitJobStage, InputPort, KernelSpec, ProgramDeclaration, ValueEdge, thaw_json
from ..execution.contracts.dataflow_errors import DataflowError
from ..execution.contracts.value_dependencies import reference_only_sources
from .dataflow_budget import default_profile, terminal_budget
from .dataflow_configuration import fixed_dataset_source


FIT_CONFIGURATION_FIELDS = frozenset({'semantics', 'train_schema', 'monitor_schemas', 'media_fields',
                                      'retrain_id', 'parent'})


def _validate_selected_steps(steps, saved):
    if (type(steps) not in (list, tuple) or not steps
            or any(type(step) is not int or step <= 0 or step not in saved for step in steps)
            or len(set(steps)) != len(steps)):
        raise DataflowError('INVALID_CONTRACT', 'Model selection must name an original saved step')


def _validate_parent_selection(parent):
    _validate_selected_steps(parent.steps, parent.declaration.recipe.save_steps)
    if len(parent.steps) != 1:
        raise DataflowError('INVALID_CONTRACT', 'A parent model must select exactly one saved step')


def _fixed_input(capture, source, plan, path):
    child = capture.capture_chain(source, plan, path)
    node = capture.nodes[child]
    if (not plan.operations and node.kind == 'source'
            and fixed_dataset_source(node.kernel.configuration.get('fixed_dataset_source'))):
        return capture.nodes[child].occurrence_id
    if child not in capture.fixed_inputs:
        kernel = KernelSpec("fixed_dataset", None, {"kind": "fixed_dataset"}, (InputPort("main", "incremental", "none", None),),
                            "none", "journaled", "io", default_profile(None, bounds=capture.bounds),
                            capture.bounds.max_row_bytes, False)
        budget = terminal_budget(kernel, capture.nodes, child, bounds=capture.bounds,
            semantic={'kind': 'fixed_dataset'})
        kernel = replace(kernel, configuration=budget.configuration, profile=budget.profile)
        index = capture._add_node("terminal", kernel, {"kind": "fixed_dataset"}, {}, {}, None)
        if budget.codec_window is not None:
            capture.codec_windows[index] = budget.codec_window
        node = capture.nodes[index]
        capture.nodes[index] = replace(node, kernel=replace(node.kernel, configuration={
            **thaw_json(node.kernel.configuration), "sink_id": node.occurrence_id}))
        capture._add_edge(child, "main", index, "main")
        capture.fixed_inputs[child] = node.occurrence_id
    return capture.fixed_inputs[child]


def _fit(capture, decl, path):
    from ..data.training import ModelSelection
    from .dataflow_compile import _callable_code_identity, _hash, _plain
    if decl in capture.fit_ids:
        return capture.fit_ids[decl]
    if decl in capture.active_fits or len(path) > capture.bounds.max_depth:
        raise DataflowError("INVALID_CONTRACT", "recursive or excessively deep training dependency")
    capture.active_fits.add(decl)
    try:
        fixed = [(name, _fixed_input(capture, source, plan, path + (name,))) for name, source, plan in decl.inputs]
        parent = decl.parent
        if isinstance(parent, ModelSelection):
            _validate_parent_selection(parent)
        parent_job = _fit(capture, parent.declaration, path + ("parent",)) if isinstance(parent, ModelSelection) else None
        recipe = decl.recipe
        spec = CallableSpec.create(recipe.trainer)
        semantics = {k: _plain(getattr(recipe, k)) for k in ("parameters", "base_model_digest",
                     "environment_digest", "budget", "save_steps", "model_format", "topology")}
        configuration = {"semantics": semantics, "train_schema": _plain(recipe.train_schema),
                         "monitor_schemas": _plain(recipe.monitor_schemas), "media_fields": _plain(recipe.media_fields),
                         "retrain_id": decl.retrain_id,
                         "parent": None if parent_job else _plain(parent)}
        identity = _callable_code_identity(spec)
        capture._check_node_budget()
        occurrence = _hash(["dataflow-fit-v4", capture.action_id, len(capture.jobs)])
        job = FitJobNode(occurrence, _hash(["fit-semantic-v4", configuration, identity]), configuration, None)
        capture.jobs.append(job)
        if capture.report is not None:
            capture._bind_report(job, capture.report.operation(decl))
        capture.declarations.append((None, ProgramDeclaration(occurrence, spec, None, None, identity)))
        for role, producer in fixed:
            capture.value_edges.append(ValueEdge(producer, "dataset", occurrence, role, "fixed_dataset"))
        if parent_job:
            capture.value_edges.append(ValueEdge(parent_job, "manifest", occurrence, "parent", "model_manifest", parent.steps[0]))
        capture.fit_ids[decl] = occurrence
        return occurrence
    finally:
        capture.active_fits.remove(decl)


def _predictor_declaration(operation):
    from demiflow.execution.operator_bindings.dataflow_model_factory import prediction_cache_declaration
    predictor = operation.fit.recipe.predictor
    if operation.cache is not None and predictor.output_cardinality != 'one_to_one':
        raise DataflowError('INVALID_CONTRACT', 'Prediction cache requires the original fixed one-to-one batch')
    return prediction_cache_declaration(CallableSpec.create(predictor.factory), operation.cache)


def predict_batch_operation(operation):
    """The one map_batches operation a PredictOp lowers to; constructs nothing.

    Both graph capture and run preflight compile this same declaration, so a
    preflight never rejects a predictor that capture would accept.
    """
    from .dataflow_compile import _plain
    predictor = operation.fit.recipe.predictor
    spec, _ = _predictor_declaration(operation)
    return spec, MapBatchesOp(spec, predictor.batch_size, predictor.batch_format, False,
                         operation.native_options or parse_native_options(_plain(predictor.native_options), family="batch_transform"),
                         concurrency=operation.concurrency, node_concurrency=operation.node_concurrency,
                         concurrency_group=operation.concurrency_group, _execution_token=operation._execution_token,
                         batch_semantics=operation.batch_semantics, flush_interval=operation.flush_interval,
                         queue_depth=operation.queue_depth, catch=operation.catch, label=operation.label,
                         hard_timeout=operation.hard_timeout, request_policy=operation.request_policy)


def validate_predict_declaration(operation, *, bounds, batch=None):
    """Static run preflight of a PredictOp: its predictor batch kernel and step bound."""
    from .dataflow_compile import compile_kernel_spec, _plain
    if batch is None:
        _, batch = predict_batch_operation(operation)
    if len(operation.steps) > bounds.max_partitions:
        raise DataflowError("BUDGET_EXCEEDED", "selected model count exceeds partition bound")
    _validate_selected_steps(operation.steps, operation.fit.recipe.save_steps)
    from ..data.training import ModelSelection
    declaration, visited = operation.fit, set()
    while isinstance(declaration.parent, ModelSelection):
        if id(declaration) in visited:
            raise DataflowError('INVALID_CONTRACT', 'Model selection has a training dependency cycle')
        if len(visited) >= bounds.max_depth:
            raise DataflowError('BUDGET_EXCEEDED', 'Model selection exceeds training depth budget')
        visited.add(id(declaration))
        _validate_parent_selection(declaration.parent)
        declaration = declaration.parent.declaration
    kernel = compile_kernel_spec(batch, program_ref=None, bounds=bounds)
    _, cache_fields = _predictor_declaration(operation)
    if cache_fields:
        # The owner keeps callback predicates in this same original class
        # program; only its passive normalized configuration enters JSON.
        kernel = replace(kernel, configuration={**_plain(kernel.configuration), **cache_fields})
    return kernel, batch


def capture_predict(capture, operation, holdout, path):
    from .dataflow_compile import _plain, _callable_code_identity
    from ..data.training_schema import prediction_columns
    job = _fit(capture, operation.fit, path + ("fit",))
    recipe = operation.fit.recipe
    predictor = recipe.predictor
    spec, batch = predict_batch_operation(operation)
    identity = _callable_code_identity(spec)
    kernel, _ = validate_predict_declaration(operation, bounds=capture.bounds, batch=batch)
    configuration = _plain(kernel.configuration)
    # Cardinality is a distinct proof. A fixed predictor batch does not become
    # row-local, replay-equivalent or reusable merely because it preserves N.
    configuration['execution_contract']['output_cardinality'] = (
        'one' if predictor.output_cardinality == 'one_to_one' else 'unknown')
    branches = []
    for step in operation.steps:
        facts = {"predict_step": step, "predict_inputs": _plain(operation.inputs),
                 "predict_parameters": _plain(operation.parameters),
                 "predict_input_schema": prediction_columns(operation.inputs, predictor.input_schema),
                 "predict_model_format": recipe.model_format,
                 "predict_output_schema": _plain(predictor.output_schema)}
        member = replace(kernel, configuration={**configuration, **facts}, mergeable=False)
        index = capture._add_node("transform", member, _plain(member.configuration), {}, identity, None)
        if operation._execution_token is not None:
            # All selected steps belong to the same public declaration. The
            # original binder supplies one shared node cap across its branches.
            capture.control_tokens[index] = operation._execution_token
        capture._remember_codec_window(index, batch)
        occurrence = capture.nodes[index].occurrence_id
        capture.declarations.append((index, ProgramDeclaration(occurrence, spec, None, None, identity)))
        capture._add_edge(holdout, "main", index, "main")
        capture.value_edges.append(ValueEdge(job, "manifest", occurrence, "model", "model_manifest", step))
        branches.append(index)
    if len(branches) == 1:
        return branches[0]
    ports = tuple(InputPort(str(i), "finite_complete", "none", None) for i in range(len(branches)))
    semantic = {"kind": "union", "inputs": len(branches), "ordered": False}
    union = KernelSpec("union", None, semantic, ports, "none", "pure", "cpu",
                       default_profile(None, bounds=capture.bounds), capture.bounds.max_row_bytes, False)
    from .dataflow_compile import _with_operator_facts
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    # The synthetic union has no user callable, but its native adapter still
    # receives the same owner's explicit no-hook lifecycle projection.
    union = _with_operator_facts(union, facts=describe_operator(None, bounds=capture.bounds),
                                 bounds=capture.bounds)
    index = capture._add_node("relational", union, semantic, {}, {}, None)
    capture._remember_codec_window(index)
    for i, branch in enumerate(branches):
        capture._add_edge(branch, "main", index, str(i))
    return index


def validate_values(graph, nodes):
    from demiflow.execution.operator_bindings.passive_facts import prediction_consumer_supported

    jobs = {job.occurrence_id: job for job in graph.jobs}
    if len(jobs) != len(graph.jobs) or jobs.keys() & nodes.keys():
        raise DataflowError("INVALID_CONTRACT", "duplicate training occurrence")
    for job in graph.jobs:
        configuration = job.configuration
        if set(configuration) != FIT_CONFIGURATION_FIELDS:
            raise DataflowError("INVALID_CONTRACT", "fit configuration has missing or unknown fields")
        required = {"base_model_digest", "environment_digest", "parameters", "model_format",
                    "budget", "save_steps", "topology"}
        semantics = configuration['semantics']
        if not isinstance(semantics, Mapping) or set(semantics) != required:
            raise DataflowError("INVALID_CONTRACT", "fit semantics has missing or unknown fields")
        saved = semantics['save_steps']
        if (type(saved) not in (list, tuple) or not saved
                or any(type(step) is not int or step <= 0 for step in saved)
                or tuple(sorted(set(saved))) != tuple(saved)):
            raise DataflowError('INVALID_CONTRACT', 'fit semantics requires increasing saved steps')
        if not isinstance(configuration['monitor_schemas'], Mapping):
            raise DataflowError('INVALID_CONTRACT', 'fit monitor schemas must name input roles')
    connected = {}
    for edge in graph.value_edges:
        target = edge.consumer, edge.input_port
        if target in connected:
            raise DataflowError("INVALID_CONTRACT", "duplicate value input port")
        connected[target] = edge
        if edge.kind == "fixed_dataset":
            node = nodes.get(edge.producer)
            fixed = node and (node.kind == "source"
                               and fixed_dataset_source(node.kernel.configuration.get('fixed_dataset_source')) or
                               node.kind == "terminal" and node.kernel.kind == "fixed_dataset"
                               and node.kernel.configuration.get("sink_id") == node.occurrence_id)
            if not fixed or edge.consumer not in jobs:
                raise DataflowError("INVALID_CONTRACT", "fixed dataset edge requires an input publisher and fit")
        elif edge.producer not in jobs:
            raise DataflowError("INVALID_CONTRACT", "manifest producer must be a fit job")
    expected = {(job.occurrence_id, name) for job in graph.jobs
                for name in ("train", *job.configuration["monitor_schemas"])}
    if expected != {target for target, edge in connected.items() if edge.kind == "fixed_dataset"}:
        raise DataflowError("INVALID_CONTRACT", "fixed training ports differ from recipe")
    for node in graph.nodes:
        edge = connected.get((node.occurrence_id, "model"))
        step = node.kernel.configuration.get("predict_step")
        if step is not None and (not prediction_consumer_supported(node.kernel) or edge is None or edge.step != step):
            raise DataflowError("INVALID_CONTRACT", "prediction branch lacks exact model selection")
    for edge in graph.value_edges:
        if edge.kind != "model_manifest":
            continue
        producer = jobs[edge.producer]
        _validate_selected_steps((edge.step,), producer.configuration['semantics']['save_steps'])
        if edge.consumer in jobs and edge.input_port == "parent" and jobs[edge.consumer].configuration["parent"] is None:
            continue
        node = nodes.get(edge.consumer)
        if (not node or not prediction_consumer_supported(node.kernel) or edge.input_port != "model"
                or edge.step != node.kernel.configuration.get("predict_step")):
            raise DataflowError("INVALID_CONTRACT", "model value targets an incompatible consumer")
        if node.kernel.configuration.get('predict_model_format') != producer.configuration['semantics']['model_format']:
            raise DataflowError('INVALID_CONTRACT', 'Prediction model format differs from its fit producer')


def physical_values(graph, stages):
    jobs = tuple(FitJobStage("fit-" + job.occurrence_id, job.occurrence_id) for job in graph.jobs)
    owner = {occ: stage.stage_id for stage in stages for occ in stage.occurrences}
    owner.update((job.occurrence_id, job.stage_id) for job in jobs)
    owner.update((src, src) for src in reference_only_sources(graph))
    return jobs, tuple(replace(edge, producer=owner[edge.producer], consumer=owner[edge.consumer])
                       for edge in graph.value_edges)


def validate_model_delivery(physical):
    """Recheck model readiness and preserve complete-input barriers in cohorts."""
    from demiflow.execution.scheduler.residency import finite_phases, exchange_stage_owners
    phases = finite_phases(physical)
    cohorts = {stage: index for index, group in enumerate(phases) for stage in group}
    for exchange, producer, consumer in exchange_stage_owners(physical):
        if (exchange.mode == 'finite_sealed' and producer != consumer
                and cohorts[producer] == cohorts[consumer]):
            raise DataflowError('RESOURCE_INFEASIBLE',
                                'Model row cohort crosses an unproved complete-input barrier')
    return phases


def relax_model_exchanges(graph, stages, exchanges, residency, *, policy, bounds, hosts, source_domains,
                          protected_edges=(), source_snapshots=(), checkpoint_fit=None):
    """Prove model readiness separately from ordinary incremental row delivery.

    The original scheduler's passive dependency calculation detects a model
    waiting for its own live input cohort. The original residency solver then
    proves every row consumer can coexist. Failure keeps the complete finite
    candidate; no job executes and no model manifest is read here.
    """
    if not graph.jobs or policy.durability == 'durable':
        return stages, exchanges, residency
    from types import SimpleNamespace
    from .dataflow_place import solve_residency, _seal_whole_replica_targets
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    nodes = {node.occurrence_id: node for node in graph.nodes}
    logical = {edge.edge_id: edge for edge in graph.edges}
    jobs, values = physical_values(graph, stages)
    candidates = []
    for index, exchange in enumerate(exchanges):
        edge = logical[exchange.edge_id]
        target = nodes[edge.consumer].kernel
        port = next(port for port in target.inputs if port.name == edge.input_port)
        if (exchange.mode == 'finite_sealed' and port.requirement == 'incremental'
                and exchange.reason.startswith('finite_sealed/')
                and exchange.edge_id not in protected_edges
                and any(nodes[occ].kernel.configuration.get('predict_step') is not None
                        for occ in (edge.producer, edge.consumer))):
            candidates.append(index)
    for index in candidates[:64]:
        proposed = list(exchanges)
        proposed[index] = replace(exchanges[index], mode='memory_incremental', scope_id=None,
            storage_bytes=0, reason='model_value_ready;' + exchanges[index].reason)
        proposed = tuple(proposed)
        try:
            validate_model_delivery(SimpleNamespace(stages=stages, exchanges=proposed, jobs=jobs,
                                                    value_edges=values, chunk_policies={}))
            placed = solve_residency(stages, proposed, hosts=hosts, bounds=bounds,
                source_domains=source_domains, max_active_workers=policy.max_active_workers,
                max_cpu_millis=sealed_execution_ceilings(graph).get('cpu_millis'),
                publication_reservation=PublicationReservation(graph, stages, bounds), source_snapshots=source_snapshots)
            proposed_stages = _seal_whole_replica_targets(stages, placed, source_snapshots=source_snapshots)
            if checkpoint_fit is not None:
                checkpoint_fit(proposed_stages, proposed)
        except DataflowError as error:
            if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                raise
        else:
            stages = proposed_stages
            exchanges, residency = proposed, placed
    return stages, exchanges, residency


def validate_training_inputs(graph, physical, *, bounds):
    """Use sealed metadata only. The owner verifies actual materializations before fit."""
    from ..data.training_schema import validate_columns
    from demiflow.execution.compiler_support.dataflow_schema import node_schemas
    snapshots = {s.source_id: s for s in physical.sources} if physical is not None else {}
    by_id = {node.occurrence_id: node for node in graph.nodes}
    schemas = node_schemas(graph, physical, bounds=bounds)
    jobs = {job.occurrence_id: job for job in graph.jobs}
    inputs = {}
    for edge in graph.edges:
        inputs.setdefault(edge.consumer, []).append(edge.producer)
    roots = set()
    for edge in graph.value_edges:
        if edge.kind == "fixed_dataset":
            roots.add(edge.producer)
            job = jobs[edge.consumer]
            required = (job.configuration["train_schema"] if edge.input_port == "train"
                        else job.configuration["monitor_schemas"][edge.input_port])
            schema = schemas.get(edge.producer)
            if schema is not None:
                validate_columns(schema, required)
        elif edge.input_port == "model":
            holdout, = inputs[edge.consumer]
            roots.add(holdout)
            schema = schemas.get(holdout)
            if schema is not None:
                validate_columns(schema, by_id[edge.consumer].kernel.configuration["predict_input_schema"])
    if physical is not None:
        visited = set()
        while roots:
            key = roots.pop()
            if key in visited:
                continue
            visited.add(key)
            snapshot = snapshots.get(key)
            if snapshot and (not snapshot.finite or snapshot.replay in {"attempt_only", "lease_queue"}):
                raise DataflowError("UNSUPPORTED_CAPABILITY", "training inputs require a fixed finite dataset",
                                    context={"source_id": key})
            roots.update(inputs.get(key, ()))


def validate_fixed_dataset_sources(graph, snapshots):
    """Bind passive source capabilities to the original fixed physical facts."""
    by_id = {snapshot.source_id: snapshot for snapshot in snapshots}
    for node in graph.nodes:
        if node.kind != 'source':
            continue
        snapshot = by_id[node.occurrence_id]
        declared = node.kernel.configuration.get('fixed_dataset_source')
        actual = snapshot.immutable_identity.get('fixed_dataset_source')
        if ('fixed_dataset_source' not in node.kernel.configuration
                and 'fixed_dataset_source' not in snapshot.immutable_identity):
            continue
        if not fixed_dataset_source(declared) or not fixed_dataset_source(actual):
            raise DataflowError('INVALID_CONTRACT', 'Fixed dataset source declaration or snapshot is invalid')
        version = snapshot.immutable_identity.get('version')
        if (declared != actual or snapshot.kind != declared['reference_kind']
                or snapshot.finite is not True or snapshot.replay != 'seek'
                or type(version) is not int or version < 1):
            raise DataflowError('SOURCE_CHANGED', 'Fixed dataset source differs from its sealed capability')
