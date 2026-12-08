"""Resolve sealed job dependencies before admitting their row consumers."""
import time

from ..contracts.dataflow import thaw_record_value
from ..contracts.dataflow_errors import DataflowError
from ..contracts.training import FitRequest
from demiflow.execution.contracts.recovery_contract import identity
from ..seal.plan import load_sealed_dataflow
from demiflow.execution.pipeline.training_deployment import bind_action_deployment, resolve_training_deployment
from demiflow.execution.action_driver.training_runtime import FitRuntime
from demiflow.execution.outputs.training_publication import confirm_table_consumption, consumed_model_digest, read_consumed_fit, read_parent


class FitDependencies:
    def __init__(self, *, action, services, graph, physical, sealed, scheduler, check_stop, deadline,
                 independent_input=None):
        self.action, self.services = action, services
        self.graph, self.physical, self.sealed = graph, physical, sealed
        self.scheduler, self.check_stop = scheduler, check_stop
        self.deadline = deadline
        self.independent_input = independent_input
        self._check_deadline()
        self.deployment = resolve_training_deployment(action.context)
        _, _, code = load_sealed_dataflow(sealed, action_id=action.action_id,
                                           store=services.store, bounds=services.bounds)
        self.pins = code['programs']
        self._check_deadline()
        self.owners = {o: s.stage_id for s in physical.stages for o in s.occurrences}
        self.sources = set(graph.sources)
        self.controls, self.results, self.bindings = {}, {}, {}
        self.fixed = {}
        bind_action_deployment(action, self.deployment.project_id, self.deployment.binding)

    def _check_deadline(self):
        self.check_stop()
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Fit admission exceeded the original action deadline')

    def verify_initial_replay(self):
        """Prove existing jobs from sealed direct inputs before any row replay."""
        controls = {}
        for job in self.graph.jobs:
            edges = [edge for edge in self.graph.value_edges if edge.consumer == job.occurrence_id]
            # Materialized inputs and parent fits need their original row cut.
            if (job.configuration['parent'] is not None or not edges or
                    any(edge.kind != 'fixed_dataset' or edge.producer not in self.sources for edge in edges)):
                return False
            route = self.action.context.journal.source_binding(
                'fit-route-' + identity([self.action.action_id, job.occurrence_id]))
            if route is None:
                return False
            runtime = self._control(job, edges, None)
            runtime.verify_original_launch()
            controls[job.occurrence_id] = runtime
        self.controls.update(controls)
        return bool(controls)

    def _control(self, job, parents, image):
        self._check_deadline()
        conf = job.configuration
        schemas = {'train': conf['train_schema'], **conf['monitor_schemas']}
        fixed, parent = {}, thaw_record_value(conf['parent'])
        for edge in parents:
            if edge.kind == 'model_manifest':
                producer = self.controls[edge.producer]
                manifest = producer.selected_model(self.results[edge.producer], edge.step,
                                                   identity(self.pins[job.occurrence_id]))['manifest_digest']
                parent = {'manifest_digest': manifest, 'step': edge.step}
                continue
            schema = schemas[edge.input_port]
            media = conf['media_fields'].get(edge.input_port, ())
            key = (edge.producer, identity([dict(schema), list(media)]))
            if key not in self.fixed:
                self.fixed[key] = fix_input(edge.producer, schema, graph=self.graph, physical=self.physical,
                        action=self.action, image=image, services=self.services, check_stop=self.check_stop,
                        media=media, media_roots=self.deployment.binding.provider_options.get('media_roots', ()),
                        independent_input=self.independent_input)
            fixed[edge.input_port] = self.fixed[key]
        budget = conf['semantics']['budget']
        if 'max_epochs' in budget:
            epochs = budget['max_epochs']
            batch = conf['semantics']['topology'].get('effective_batch')
            examples = budget.get('examples_per_epoch', fixed['train'].rows)
            if any(type(v) is not int or v < 1 for v in (epochs, batch, examples)):
                raise ValueError("Epoch budget requires positive epochs, examples and effective batch")
            if budget['optimizer_updates'] > epochs * ((examples + batch - 1) // batch):
                raise ValueError("Training update budget is unreachable for the fixed dataset")
        binding = self.deployment.binding
        parent_snapshot = (read_parent(self.deployment.project_id, binding, **parent, check_stop=self.check_stop) if parent else None)
        semantics = {**thaw_record_value(conf['semantics']), 'trainer_digest': identity(self.pins[job.occurrence_id])}
        if binding.hosting == 'ProviderManaged':
            semantics.update(provider_scope=binding.provider_scope,
                             implementation_digest=binding.implementation_digest)
        request = FitRequest(self.deployment.project_id, fixed, semantics, retrain_id=conf['retrain_id'],
                             parent=parent_snapshot)
        provider = self.deployment.provider
        if binding.hosting == 'EngineManaged':
            from demiflow.execution.hosts.training_host import ManagedFitHost
            provider = ManagedFitHost(action=self.action, services=self.services, scheduler=self.scheduler,
                         sealed=self.sealed, occurrence=job.occurrence_id, binding=binding,
                         job_resources=self.services.job_resources, timeout_ms=self.services.policy.control_timeout_ms,
                         deadline=self.deadline)
        self._check_deadline()
        runtime = FitRuntime(self.action, job.occurrence_id, request, binding, provider)
        if parent:
            runtime.retain_parent(**parent)
        return runtime

    def ready(self, stage_ids, *, completed, image):
        for job in self.graph.jobs:
            key = job.occurrence_id
            if key in self.results:
                continue
            edges = [edge for edge in self.graph.value_edges if edge.consumer == key]
            if any(edge.producer not in self.results for edge in edges if edge.kind == 'model_manifest'):
                continue
            if any(self.owners[edge.producer] not in completed for edge in edges
                   if edge.kind == 'fixed_dataset' and edge.producer not in self.sources):
                continue
            if key not in self.controls:
                try:
                    self.controls[key] = self._control(job, edges, image)
                except DataflowError as error:
                    if error.code != 'CAPACITY_PENDING' or self.independent_input is None:
                        raise
                    return False
            result = self.controls[key].advance()
            if result is None:
                return False
            self.results[key] = result
            self.controls[key].hold_active()
        for edge in self.graph.value_edges:
            if edge.input_port != 'model' or self.owners[edge.consumer] not in stage_ids:
                continue
            if edge.producer not in self.results:
                raise DataflowError('INVALID_CONTRACT', 'Prediction scheduled before its fixed training inputs')
            model = self.controls[edge.producer].selected_model(self.results[edge.producer], edge.step,
                                                                identity(self.pins[edge.consumer]))
            digest = identity(model)
            if image and edge.consumer in (image.model_bindings or {}) and image.model_bindings[edge.consumer] != digest:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Prediction model changed across checkpoint recovery')
            self.action.context.journal.bind_source(self.action.context.fence,
                identity(['prediction', self.action.action_id, edge.consumer]), {'model_digest': digest})
            self.bindings[edge.consumer] = model
        return True

    def checkpoint_bindings(self, image):
        return {**(thaw_record_value(image.model_bindings) if image and image.model_bindings else {}),
                **{occ: identity(model) for occ, model in self.bindings.items()}}

    def verify_completed(self, image, *, completed_occurrences=None):
        edges = [e for e in self.graph.value_edges if e.input_port == 'model']
        recovered = (thaw_record_value(image.model_bindings) if image.model_bindings else {}) if image else None
        if recovered is None:
            if (self.physical.operator_checkpoint is None or completed_occurrences is None
                    or not {e.consumer for e in edges} <= completed_occurrences):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Final prediction lacks its original completed row units')
        elif set(recovered) != {e.consumer for e in edges}:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Final checkpoint prediction membership differs')
        confirmed = {}
        for edge in edges:
            if edge.producer not in confirmed:
                confirmed[edge.producer] = read_consumed_fit(self.action,edge.producer,
                    self.deployment.project_id,self.deployment.binding)
            result, manifest = confirmed[edge.producer]
            digest = consumed_model_digest(result,manifest,edge.step,identity(self.pins[edge.consumer]))
            original = self.action.context.journal.source_binding(
                identity(['prediction',self.action.action_id,edge.consumer]))
            if original != {'model_digest': digest} or recovered is not None and recovered[edge.consumer] != digest:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Final checkpoint model binding differs')

    def retain_table(self, uri, *, receipt=None):
        for job in self.graph.jobs:
            occurrence = job.occurrence_id
            selection = [{'step': e.step, 'predictor_digest': identity(self.pins[e.consumer]),
                          'prediction': e.consumer}
                         for e in self.graph.value_edges if e.producer == occurrence and e.input_port == 'model']
            if not selection:
                continue
            if receipt is not None:
                confirm_table_consumption(self.action, occurrence, self.deployment.binding, receipt)
                continue
            fixed_sources = {s.source_id: {'identity_digest':identity(thaw_record_value(s.immutable_identity)),
                                           'version':s.immutable_identity.get('version')}
                             for s in self.physical.sources}
            provenance = {'uri': uri, 'selection': selection, 'sources': fixed_sources,
                          'plan_id': self.physical.plan_id, 'dag_id': self.graph.dag_id}
            self.controls[occurrence].retain_table(self.action.action_id, provenance)

    def _output_selections(self, occurrence):
        node, = (node for node in self.graph.nodes if node.occurrence_id == occurrence)
        if node.kernel.kind != 'WriteOp':
            raise DataflowError('INVALID_CONTRACT', 'Model retention requires a sealed write occurrence')
        if node.kernel.configuration['target_kind'] not in ('lance_whole', 'lance_schema_merge', 'lance_batch'):
            return {}
        parents = {}
        for edge in self.graph.edges:
            parents.setdefault(edge.consumer, []).append(edge.producer)
        ancestors, pending = set(), [occurrence]
        while pending:
            self.check_stop()
            current = pending.pop()
            if current not in ancestors:
                ancestors.add(current)
                pending.extend(parents.get(current, ()))
        selected = {}
        for edge in self.graph.value_edges:
            if edge.input_port == 'model' and edge.consumer in ancestors:
                selected.setdefault(edge.producer, []).append(dict(step=edge.step,
                    predictor_digest=identity(self.pins[edge.consumer]), prediction=edge.consumer))
        return selected

    def retain_graph_output(self, occurrence, uri):
        """Keep only this sealed output's original upstream models before publication."""
        for fit, selection in self._output_selections(occurrence).items():
            provenance = dict(uri=uri, selection=selection, parent_action_id=self.action.action_id,
                write_occurrence=occurrence, plan_id=self.physical.plan_id, dag_id=self.graph.dag_id,
                sources={s.source_id: dict(identity_digest=identity(thaw_record_value(s.immutable_identity)),
                    version=s.immutable_identity.get('version')) for s in self.physical.sources})
            self.controls[fit].retain_table(occurrence, provenance, write_occurrence=occurrence)

    def confirm_graph_output(self, occurrence, receipt):
        """Confirm the original child-scope receipt without executing or importing a model."""
        for fit in self._output_selections(occurrence):
            confirm_table_consumption(self.action, fit, self.deployment.binding, receipt,
                                      write_occurrence=occurrence)

    def cancel(self):
        from .dataflow import _retain_cleanup_error
        failure = None
        for runtime in self.controls.values():
            try:
                runtime.cancel()
            except BaseException as exc:
                failure = _retain_cleanup_error(failure, exc, 'Fit cancellation also failed: ')
        if failure is not None:
            raise failure

    def drain_cancel(self, deadline):
        from .dataflow import _retain_cleanup_error
        pending = list(self.controls.values())
        while pending:
            remaining_controls, failure = [], None
            for runtime in pending:
                try:
                    if not runtime.cancel():
                        remaining_controls.append(runtime)
                except BaseException as exc:
                    remaining_controls.append(runtime)
                    failure = _retain_cleanup_error(failure, exc, 'Fit cancellation also failed: ')
            # Provider errors are not permission to replay its request. All
            # siblings got this round; retain every original runtime for close.
            if failure is not None:
                raise failure
            pending = remaining_controls
            if not pending:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError('UNKNOWN_EFFECT', 'Original fit cancellation still awaits provider confirmation')
            time.sleep(min(.05, remaining))

    def release(self):
        from .dataflow import _retain_cleanup_error
        failure = None
        for key in self.results:
            try:
                self.controls[key].release_active()
            except BaseException as exc:
                failure = _retain_cleanup_error(failure, exc, 'Fit release also failed: ')
        if failure is not None:
            raise failure


def fix_input(occurrence, columns, *, graph, physical, action, image, services, check_stop, media, media_roots,
              independent_input=None):
    from demiflow.execution.sources.training_inputs import source_proof, direct_training_input, prove_lance
    from demiflow.execution.checkpoint.fit_inputs import publish_training_input
    source = next((s for s in physical.sources if s.source_id == occurrence), None)
    proof = source_proof(graph, physical, occurrence)
    if source is not None:
        node = next(node for node in graph.nodes if node.occurrence_id == occurrence)
        return direct_training_input(source, columns,
            declaration=node.kernel.configuration.get('fixed_dataset_source'), proof=proof, bounds=services.bounds,
            check_stop=check_stop, media=media, media_roots=media_roots)
    uri, version = (independent_input(occurrence, proof) if independent_input is not None else
        publish_training_input(occurrence, proof, action=action, image=image,
            services=services, check_stop=check_stop))
    return prove_lance(uri, version, columns, source_digest=proof, bounds=services.bounds,
        check_stop=check_stop, media=media, media_roots=media_roots)
