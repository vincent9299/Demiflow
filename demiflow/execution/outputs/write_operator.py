"""Scoped graph writes over the original finite input and commit authority."""
from dataclasses import asdict, replace
import hashlib
from threading import Lock

from demiflow.execution.contracts.dataflow import ArtifactRef, NativeJournalCommand, NativeJournalReply, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition, UnresolvedCommit, document, identity

WRITE_SCHEMA = 'demiflow.write.v1'
_SCHEMA = WRITE_SCHEMA
_FIELDS = {'schema', 'scope', 'work_id', 'partition', 'invocation', 'ordinal', 'manifest', 'eoi'}


def whole_write_checkpoint_capability(spec):
    """Describe the original whole writer and its replayable input.

    The kernel retains the authenticated finite port and finish cursor. Target
    effects still reconcile through the original publication identity; this
    A selection's original bitset and predicate image belong to that cursor;
    only adapted predicate state may resume. No target is invoked by this query.
    """
    config = spec.configuration
    facts = config.get('execution_contract', {})
    state = (spec.state == 'none' and facts.get('state_ownership') == 'none'
        and facts.get('snapshot_mode') == 'none' or
        config.get('write_selection') and spec.state == 'adapter'
        and facts.get('state_ownership') == 'semantic_owner'
        and facts.get('snapshot_mode') == 'quiescent')
    return (spec.kind == 'WriteOp' and state and spec.effect == 'committing'
        and config.get('commit_scope') == 'whole'
        and config.get('completion_barrier') == 'authenticated_finite_input'
        and config.get('target_kind') in ('file', 'lance_whole', 'lance_schema_merge', 'datasink')
        and config.get('reference_kind') != 'material'
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'finite_complete'
        and not config.get('shared_actor')
        and config.get('callable_scope') != 'worker' and not config.get('task_batch_rows'))


def whole_work_id(plan_id, stage_id, partition):
    return identity(['demiflow.whole-write-work.v1', plan_id, stage_id, partition])


def _invocation(occurrence, work_id, ordinal):
    return identity([_SCHEMA, occurrence, work_id, ordinal])


def write_scope_id(action, occurrence, work_id, ordinal):
    return identity([_SCHEMA, action, occurrence, _invocation(occurrence, work_id, ordinal)])


def write_input_schema(node, *, target, bounds, selection, graph, physical):
    """Read the original sealed input structure for the publication decoder.

    Selected writes project columns after reading the full input. A target's
    narrower schema must therefore not stand in for unknown input structure.
    A source snapshot may already carry a schema that was unknown to passive
    compilation. Read that original sealed fact, never reopen the source or
    rewrite the graph. Truly unknown inputs retain the original target fallback.
    """
    from demiflow.execution.contracts.record_schema import KEY, decode
    configuration = node.kernel.configuration
    declared = decode(configuration[KEY], bounds=bounds) if KEY in configuration else None
    from demiflow.execution.compiler_support.dataflow_schema import node_schemas
    parents = [edge.producer for edge in graph.edges if edge.consumer == node.occurrence_id]
    if len(parents) != 1:
        raise DataflowError('INVALID_CONTRACT', 'Write schema requires its one original input')
    schema = node_schemas(graph, physical, bounds=bounds)[parents[0]]
    if declared is not None:
        if schema is not None and not declared.equals(schema, check_metadata=True):
            raise DataflowError('SOURCE_CHANGED', 'Write input schema differs from its original sealed declaration')
        return declared
    if schema is not None:
        return schema
    return getattr(target, 'schema', None) if not selection else None


def submit_write(spec, source, *, services, ordinal, finish=False, selected=None, selection_state=None):
    """Publish exactly the sealed whole input or original fixed batch and ordinal."""
    if type(ordinal) is not int or not 0 <= ordinal < 2 ** 63 or type(finish) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Write requires its original ordinal and finish fact')
    scope = spec.configuration['commit_scope']
    if scope == 'batch':
        from .write_batches import spool_batch
        if type(source) not in (tuple, list) or (not source) != finish:
            raise DataflowError('INVALID_CONTRACT', 'Only actual finite input finish may submit an empty batch')
        if selected is not None and (finish or type(selected) not in (tuple, list)
                or any(type(i) is not int or not 0 <= i < len(source) for i in selected)
                or list(selected) != sorted(set(selected))):
            raise DataflowError('INVALID_CONTRACT', 'Selection must name the original ordered fixed members')
        manifest = spool_batch(source, services=services, finish=finish, selected=selected,
                               selection_state=selection_state)
    elif scope == 'whole':
        if type(source) is not ArtifactRef or ordinal != 0 or finish or selected is not None:
            raise DataflowError('INVALID_CONTRACT', 'Whole write requires its original complete input manifest')
        manifest = source
    else:
        raise DataflowError('INVALID_CONTRACT', 'Write scope differs from the original declaration')
    return _submit_write(spec, manifest, services=services, ordinal=ordinal, scope=scope)


def sealed_write_options(config):
    """Keep exactly the original sealed options, including historical field shape."""
    return {key: config[key] for key in ('mode', 'commit_scope', 'request_policy',
        'on', 'when_not_matched', 'native_options') if key in config}


def submit_replayed_selection(spec, manifest, *, services, ordinal):
    """Reconcile the original selected batch returned by its membership bind.

    The caller restores that same manifest's predicate state first.12/15 still
    authenticate its original request key, ordered members and target receipt;
    a manifest reference alone cannot authorize a different write.
    """
    if (spec.kind != 'WriteOp' or spec.state != 'adapter'
            or spec.configuration.get('commit_scope') != 'batch'
            or not spec.configuration.get('write_selection')
            or type(ordinal) is not int or not 0 <= ordinal < 2**63
            or type(manifest) is not ArtifactRef or manifest.media_type != 'application/json'
            or manifest.size_bytes > services.bounds.max_control_bytes):
        raise DataflowError('INVALID_CONTRACT', 'Selected write replay lacks its original bounded batch')
    return _submit_write(spec, manifest, services=services, ordinal=ordinal, scope='batch')


def _submit_write(spec, manifest, *, services, ordinal, scope):
    assignment = services.assignment
    lease = assignment.lease
    if services.work is None:
        partition, = lease.partition_ids
    else:
        partition = services.work.partition_id
    work = whole_work_id(assignment.plan_id, lease.stage_id, partition)
    if scope == 'batch':
        work = getattr(services.journal, 'active_work_id', None) or work
    occurrence = spec.configuration['occurrence_id']
    invocation = _invocation(occurrence, work, ordinal)
    body = dict(schema=_SCHEMA, scope=scope, work_id=work, partition=partition,
                invocation=invocation, ordinal=ordinal, manifest=asdict(manifest), eoi=scope == 'whole')
    raw = document(body, services.bounds.max_control_bytes)
    ref = services.store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    operation = write_scope_id(assignment.action_id, occurrence, work, ordinal)
    reply = services.journal.native_request(NativeJournalCommand(operation, 'write',
        assignment.action_id, occurrence, hashlib.sha256(raw).hexdigest(), ref, None, None, {}))
    value = thaw_json(reply.value)
    if (reply.operation_id != operation or reply.value_ref is not None
            or type(value) is not dict or set(value) != {'status', 'receipt'}
            or value['status'] != 'acked' or type(value['receipt']) is not dict):
        raise DataflowError('UNKNOWN_EFFECT', 'Graph write has no original ACKed receipt')
    return reply


class GraphWriteService:
    """Bind one execution's checked write occurrence to its native target."""
    def __init__(self, execution, nodes, *, publication_bytes):
        self.execution = execution
        self.action = execution.request.action
        self.run = self.action.context
        self.store = execution.services.store
        self.bounds = replace(execution.services.bounds,
                              max_resident_bytes=publication_bytes)
        self._lock = Lock()
        self._targets = {}
        self._batches = {}
        self._custom_targets = {}
        self._started_targets = set()
        self._confirmed_targets = set()
        self._failed_targets = set()
        self._target_retained = 0
        # Native sinks that still own an unclosed staging handle. They stay
        # here, with that real handle, until close() below closes it.
        self._unclosed_sinks = []
        self.retain_output = None
        self.confirm_output = None
        graph = execution._graph
        physical = execution._physical
        self.batch_rows = min(self.run.limits['batch_rows'],
                              (physical.policy.native_limits or {}).get('batch_rows', self.run.limits['batch_rows']))
        for node in nodes:
            incoming = [edge for edge in graph.edges if edge.consumer == node.occurrence_id]
            hosts = [stage for stage in physical.stages if node.occurrence_id in stage.occurrences]
            if len(incoming) != 1 or len(hosts) != 1 or len(hosts[0].partitions) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Whole write requires one sealed input and one writer')
            edges = [spec for spec in physical.exchanges if spec.edge_id == incoming[0].edge_id]
            stage = hosts[0]
            if node.kernel.configuration['commit_scope'] == 'batch':
                if (len(edges) != 1 or edges[0].mode not in {'memory_incremental', 'durable_incremental'}
                        or len(edges[0].producer_partitions) != 1 or incoming[0].producer in stage.occurrences):
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Batch graph write requires one ordered input stream')
                from .write_batches import GraphWriteBatches
                self._targets[node.occurrence_id] = (node, stage, edges[0], None)
                self._batches[node.occurrence_id] = GraphWriteBatches(self, node, stage, edges[0])
                continue
            if (len(edges) != 1 or edges[0].mode != 'finite_sealed'
                    or edges[0].consumer_partitions != stage.partitions
                    or edges[0].routing not in {'forward', 'rebalance'}
                    or incoming[0].producer in stage.occurrences):
                raise DataflowError('INVALID_CONTRACT', 'Whole write has no separate authenticated finite input')
            predecessors = [part.stage_id for part in physical.stages
                            if incoming[0].producer in part.occurrences]
            if len(predecessors) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Whole write input has no sealed producer')
            self._targets[node.occurrence_id] = (node, stage, edges[0], predecessors[0])
            self._bind_whole_target(node, stage)

    def start(self):
        """One occurrence/attempt owner initializes each admitted custom target."""
        from demiflow.execution.pipeline.run_context import run_scope, payload_scope
        with run_scope(self.run), payload_scope(self.run, None,
                owner_limits={'memory_bytes': self.bounds.max_resident_bytes}):
            for occurrence, (node, stage, _, _) in self._targets.items():
                if node.kernel.configuration['target_kind'] != 'datasink':
                    continue
                work = whole_work_id(self.execution._physical.plan_id, stage.stage_id, stage.partitions[0])
                scope = write_scope_id(self.action.action_id, occurrence, work, 0)
                fact = self.run.journal.latest_execution_commit(scope)
                # Inspection of original output cannot replay business hooks.
                # A prepared recovery starts only if 13 actually authorizes a
                # publication; an unresolved attempt is inspection only.
                if fact is None or fact['status'] == 'pending':
                    self._start_target(node)

    def _start_target(self, node):
        occurrence = node.occurrence_id
        if occurrence in self._started_targets:
            return
        from demiflow.execution.pipeline.run_context import run_scope, payload_scope
        target, *_ = self._whole_target(node)
        self._started_targets.add(occurrence)
        with run_scope(self.run), payload_scope(self.run, None,
                owner_limits={'memory_bytes': self._measure_targets()}):
            target.on_write_start(None)
        self._measure_targets()

    def _measure_targets(self):
        from .target_residency import retained_targets
        self._target_retained = retained_targets(self._custom_targets,
            (self._started_targets, self._confirmed_targets, self._failed_targets),
            maximum=self.bounds.max_resident_bytes)
        return self.bounds.max_resident_bytes - self._target_retained

    def _owned_target(self, sink, node):
        if node.kernel.configuration['target_kind'] != 'datasink':
            return sink
        from .target_residency import OwnedTarget
        return OwnedTarget(sink, self._measure_targets, self.run,
                           start=lambda: self._start_target(node))

    def failed(self, error):
        """Notify unfinished writes once; preserve the actual primary exception."""
        from demiflow.execution.pipeline.run_context import run_scope, payload_scope
        with run_scope(self.run):
            for occurrence in self._started_targets - self._confirmed_targets - self._failed_targets:
                self._failed_targets.add(occurrence)
                try:
                    with payload_scope(self.run, None,
                            owner_limits={'memory_bytes': self._measure_targets()}):
                        self._custom_targets[occurrence][0].on_write_failed(error)
                    self._measure_targets()
                except BaseException as notification:
                    error.add_note('Write failure notification also failed: ' + str(notification))

    def _completed(self, node, fact, sink_id):
        """A notification consumes the original ACK; it never changes that fact."""
        occurrence = node.occurrence_id
        if occurrence not in self._started_targets or occurrence in self._confirmed_targets:
            return
        if fact['status'] != 'acked':
            raise DataflowError('UNKNOWN_EFFECT', 'Completion notification requires the original ACK')
        self._confirmed_targets.add(occurrence)
        from demiflow.data.datasink import WriteResult, validate_write_result
        from demiflow.execution.pipeline.run_context import run_scope, payload_scope
        data = fact['receipts'][sink_id]['data']
        if 'native' in data:
            data = data['native']['data']
        fields = {'written_rows', 'failed_rows', 'blocks_written', 'target', 'metadata'}
        result = WriteResult(written_rows=data.get('written_rows', data.get('rows')),
            failed_rows=data.get('failed_rows', 0), blocks_written=data.get('blocks_written', 0),
            target=data.get('target', ''),
            metadata={**data.get('metadata', {}), **{key: value for key, value in data.items() if key not in fields}})
        validate_write_result(result)
        try:
            with run_scope(self.run), payload_scope(self.run, None,
                    owner_limits={'memory_bytes': self._measure_targets()}):
                self._custom_targets[occurrence][0].on_write_complete(result)
                self._measure_targets()
        except BaseException as notification:
            notification.add_note('Completion notification failed after confirmed publication; original ACK is retained')
            raise

    def close(self):
        """Called only after original workers and publication consumers exit."""
        if self.execution._failure is not None:
            self.failed(self.execution._failure)
        self._custom_targets.clear()
        self._started_targets.clear()
        self._confirmed_targets.clear()
        self._failed_targets.clear()
        self._target_retained = 0
        self.close_unclosed_sinks()

    @property
    def close_pending(self):
        return bool(self._unclosed_sinks)

    def _close_sink(self, sink):
        """Keep the exact phase adapter if its physical close must be retried."""
        import sys
        original = sys.exception()
        try:
            sink.close()
        except BaseException as error:
            if not any(held is sink for held in self._unclosed_sinks):
                self._unclosed_sinks.append(sink)
            if original is not None:
                original.add_note('Original write adapter close is still pending: ' + str(error))
            else:
                raise

    def close_unclosed_sinks(self):
        """Pure close of staging handles a failed preparation left open.

        Nothing is prepared or published. A sink whose handle still cannot be
        closed remains held and its error is raised into the caller's
        existing cleanup report; the handle is never dropped unclosed.
        """
        errors = []
        for sink in list(self._unclosed_sinks):
            try:
                sink.close()
            except Exception as error:
                errors.append(error)
            else:
                self._unclosed_sinks.remove(sink)
        if errors:
            for error in errors[1:]:
                errors[0].add_note('Another write staging handle is also still open: ' + str(error))
            raise errors[0]

    def _exact_merge_source(self, node):
        """Use only the validated direct source edge and its fixed native query."""
        graph = self.execution._graph
        incoming = [edge for edge in graph.edges if edge.consumer == node.occurrence_id]
        if len(incoming) != 1 or incoming[0].producer not in graph.sources:
            return False
        source, = (item for item in self.execution._physical.sources
                   if item.source_id == incoming[0].producer)
        from demiflow.execution.sources.snapshots import exact_scan_rows
        return exact_scan_rows(source)

    def bounds_for(self, node):
        """Project one sealed occurrence inside the same serial publication grant."""
        from demiflow.execution.scheduler.dataflow_publication_budget import (
            with_publication_workspace, workspace_bytes,
        )
        kernel = with_publication_workspace(node.kernel, self.bounds.max_resident_bytes)
        available = workspace_bytes(kernel.configuration) - self._target_retained
        if available <= 0:
            raise DataflowError('BUDGET_EXCEEDED', 'Custom target leaves no publication conversion workspace')
        return replace(self.bounds, max_resident_bytes=available)

    def require_original_target_binding(self, occurrence, key):
        """An admitted write scope cannot reconstruct a missing target baseline."""
        if self.run.journal.source_binding(key) is not None:
            return
        from demiflow.execution.journal.dataflow_stage_facts import stream_scopes
        entries = stream_scopes(self.run.journal, self.run.fence, self.action.action_id,
            occurrence, max_commits=self.run.limits['max_commits'],
            max_control_bytes=self.bounds.max_control_bytes, schema=WRITE_SCHEMA, readonly=True)
        try:
            if next(entries, None) is not None:
                raise DataflowError('CORRUPT_ARTIFACT', 'Original write scope lost its target baseline')
        finally:
            entries.close()

    def batch_selection_replay(self, occurrence, binding):
        """Project the original selected batch on its existing membership reply.

        Called after15 authenticates work;15 must bind identical ordered
        members before returning the reference. Recovery preflight reconciles receipts;
        this read cannot authorize a new effect or advance any input progress.
        """
        from demiflow.execution.journal.dataflow_stage_facts import stream_scope
        from .write_batches import STATEFUL_BATCH_SCHEMA
        owner = self._batches.get(occurrence)
        if (owner is None or owner.node.kernel.state != 'adapter'
                or not owner.node.kernel.configuration.get('write_selection')):
            raise DataflowError('INVALID_CONTRACT', 'No original stateful batch write owner')
        key = write_scope_id(self.action.action_id, occurrence, binding['work_id'], binding['ordinal'])
        original = stream_scope(self.run.journal, self.action.action_id, key)
        if original is None:
            return None
        body, batch = original['request'], original['batch']
        owner._check_batch(batch)
        raw = document(batch, owner.bounds.max_control_bytes)
        reference = ArtifactRef(**body['manifest'])
        if (original['node_id'] != occurrence or batch['schema'] != STATEFUL_BATCH_SCHEMA
                or any(body[name] != binding[name] for name in ('work_id', 'partition', 'ordinal'))
                or batch['rows'] != len(binding['members'])
                or reference.media_type != 'application/json' or reference.size_bytes != len(raw)
                or reference.digest != hashlib.sha256(raw).hexdigest()):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original selected batch lacks its exact replay state')
        return reference

    def _bind_whole_target(self, node, stage):
        # The deterministic scope is still committed only after real whole EOI.
        # This original source binding fixes its target before paid upstream work.
        work = whole_work_id(self.execution._physical.plan_id, stage.stage_id, stage.partitions[0])
        scope = write_scope_id(self.action.action_id, node.occurrence_id, work, 0)
        config = thaw_json(node.kernel.configuration)
        binding = None  # Custom targets have no built-in native target baseline.
        if config['target_kind'] == 'file':
            from .file_sink import FileWriteTarget, bind_file_target
            self.require_original_target_binding(node.occurrence_id, scope + '-file-target')
            binding = bind_file_target(self.run, scope, FileWriteTarget.from_arguments(config['target']), mode=config['mode'])
        elif config['target_kind'] in {'lance_whole', 'lance_schema_merge'}:
            from .lance_sink import spec_from_identity, bind_lance_target
            self.require_original_target_binding(node.occurrence_id, scope + '-lance-target')
            binding = bind_lance_target(self.run, scope, spec_from_identity(config['target']))
        from .target_grants import check_write_grant
        check_write_grant(self.run, self.action.action_id, node.occurrence_id, binding,
                          kind=config['target_kind'])

    def request(self, command, record, *, lease, work_id=None, partition_id=None):
        body = dict(record)
        node, spec, producer_stage = self._authorized(command, body, lease, work_id, partition_id)
        bounds = self.bounds_for(node)
        with self._lock:
            self.run.check_stop()
            try:
                manifest = ArtifactRef(**body['manifest'])
            except (TypeError, ValueError) as exc:
                raise DataflowError('INVALID_CONTRACT', 'Graph write requires a finite manifest reference') from exc
            if body['scope'] == 'batch':
                self.execution._scheduler.admit_publication()
                try:
                    return self._batches[node.occurrence_id].request(command, body, manifest)
                except UnresolvedCommit as exc:
                    raise DataflowError('UNKNOWN_EFFECT', 'Original batch write effect cannot be established') from exc
            finite = self.execution._exchange.finite_seals.get(spec.channel_id)
            selection = None
            if node.kernel.configuration.get('write_selection'):
                from .write_projection import read_selection, selection_bits
                selection, manifest, _ = read_selection(manifest, store=self.store, bounds=bounds)
                # Authenticate the complete selection before any target is opened.
                for _ in selection_bits(selection, store=self.store, bounds=bounds):
                    self.run.check_stop()
            residency = ({} if self.execution._checkpoint is None else
                         self.execution._checkpoint.residency or {})
            completed = set(residency.get('completed_stages', ()))
            if residency.get('phase_complete'):
                completed.update(residency.get('active_stages', ()))
            phase_proof = (manifest == finite
                and residency.get('finite_seals', {}).get(spec.channel_id) == asdict(manifest)
                and producer_stage in completed)
            if not phase_proof and not self._confirmed_producers(manifest, spec, producer_stage, body['partition']):
                # A later output cut can retire that producer phase. It cannot
                # recreate first-publication admission, but an already prepared
                # original scope still owns its exact input and target identity.
                from demiflow.execution.journal.dataflow_stage_facts import stream_scope
                from demiflow.execution.storage.gc import validate_material_closure
                config = thaw_json(node.kernel.configuration)
                original = stream_scope(self.run.journal, self.action.action_id, command.operation_id)
                expected = dict(schema=_SCHEMA, node_id=node.occurrence_id, request=body,
                    target=config['target'], options=sealed_write_options(config))
                if config['target_kind'] == 'datasink' and original is not None and 'target_kind' in original:
                    expected['target_kind'] = 'datasink'
                fact = self.run.journal.latest_execution_commit(command.operation_id)
                if (original != expected or fact is None or fact['status'] == 'pending'
                        or fact['prepared'] is None):
                    raise DataflowError('FENCED', 'Graph write input has no ACKed complete finite handoff')
                original_input = self._manifest(manifest, spec, body['partition'], bounds=bounds)
                if selection is not None and selection['rows'] != original_input['total_rows']:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original write selection input range changed')
                validate_material_closure(self.run, bounds, (ArtifactRef(**body['manifest']),))
            self.execution._scheduler.admit_publication()
            return self._commit(command, body, node, spec, manifest, selection=selection)

    def _confirmed_producers(self, ref, spec, stage_id, partition):
        """Consume 13's confirmed producer facts and 11's existing finite proof."""
        if self.execution._operator_checkpoint is not None:
            import time
            from ..checkpoint.operator_finite import confirmed_finite_input
            from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
            physical = self.execution._physical
            size = physical.operator_checkpoint['driver_workspace_bytes']
            service = self.execution.services.journal_service
            with service.driver_operation_workspace(size) as capacity:
                with OperatorVerificationWorkspace(capacity=capacity, bounds=physical.bounds,
                        deadline=time.monotonic() + physical.bounds.timeout_ms / 1000).scope() as memory:
                    return confirmed_finite_input(ref, spec=spec, producer_stage=stage_id, target=partition,
                        action=self.action, ledger=self.execution._operator_checkpoint, store=self.store,
                        workspace=memory)
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, decode_wire
        from demiflow.execution.exchange.dataflow_channels import (
            finite_scope_members, read_completion_frontiers, channel_producer_completions,
        )
        from demiflow.execution.storage.gc import validate_material_closure

        image = self.execution._checkpoint._last_image or self.execution._restore_image
        if image is None:
            return False
        fact = self.run.journal.execution_commit(image.commit_id)
        if fact is None or fact['status'] != 'acked' or fact['action_id'] != self.action.action_id:
            return False
        physical, bounds = self.execution._physical, self.execution._physical.bounds
        if image.cut.plan_revision != physical.plan_revision:
            return False
        members = {member['partition_id']: member for member in finite_scope_members(
            ref, spec, target=partition, store=self.store, bounds=bounds)}
        if set(members) != set(spec.producer_partitions):
            return False
        for producer, member in members.items():
            work = compute_whole_work_id(self.action.action_id, physical.plan_revision, stage_id, producer)
            completion_ref = image.completed_work.get(work)
            if completion_ref is None:
                return False
            completion = decode_wire(b''.join(self.store.read(completion_ref, max_bytes=bounds.max_control_bytes)),
                                     type_name='WorkCompletion', bounds=bounds)
            if ((completion.run_id, completion.action_id, completion.plan_id, completion.plan_revision,
                 completion.stage_id, completion.partition_id, completion.work_id) !=
                    (self.run.ref.run_id, self.action.action_id, physical.plan_id, physical.plan_revision,
                     stage_id, producer, work) or completion.completion_reason != 'source_exhausted'):
                return False
            frontier = read_completion_frontiers(completion, physical=physical, store=self.store,
                                                 bounds=bounds).get(spec.channel_id)
            if frontier is None or not frontier['emitted_eoi']:
                return False
            finished = channel_producer_completions(frontier['channel_state'])
            if (len(finished) != 1 or finished[0].partition_id != producer
                    or asdict(finished[0].manifest_ref) != member['manifest_ref']
                    or finished[0].last_sequence != member['last_sequence']):
                return False
        validate_material_closure(self.run, bounds, (ref,))
        return True

    def _authorized(self, command, body, lease, work_id, partition_id):
        target = self._targets.get(command.node_id)
        if (target is None or lease is None or command.value_ref is not None
                or command.reservation is not None or command.options):
            raise DataflowError('FENCED', 'No sealed graph write authority for this request')
        node, stage, spec, producer_stage = target
        partition, = stage.partitions
        if work_id is not None and partition_id != partition:
            raise DataflowError('FENCED', 'Graph write differs from its authenticated work partition')
        ordinal = body.get('ordinal')
        scope = node.kernel.configuration['commit_scope']
        if scope == 'whole' or work_id is None:
            work_id = whole_work_id(self.execution._physical.plan_id, stage.stage_id, partition)
        if (set(body) != _FIELDS or body['schema'] != _SCHEMA or body['scope'] != scope
                or type(ordinal) is not int or not 0 <= ordinal < self.run.limits['max_commits']
                or scope == 'whole' and ordinal != 0 or body['eoi'] is not (scope == 'whole')
                or body['partition'] != partition or body['work_id'] != work_id
                or body['invocation'] != _invocation(node.occurrence_id, work_id, ordinal)
                or lease.stage_id != stage.stage_id
                or lease.partition_ids != stage.partitions
                or command.operation_id != write_scope_id(self.action.action_id, node.occurrence_id, work_id, ordinal)):
            raise DataflowError('FENCED', 'Graph write request differs from its sealed work')
        return node, spec, producer_stage

    def observe_eoi(self, edge, producer):
        for batch in self._batches.values():
            batch.observe_eoi(edge, producer)

    def preflight_recovery(self):
        """Settle original F scopes before E can retire candidate materials.

        This proves no input frontier and never manufactures a parent cut.
        Batch intents can replay their authenticated stored members through
        their original coordinator. Whole writes still require their original
        preparation or replayed input before a first prepare.
        """
        if not self.action.replaying:
            return
        from contextlib import closing
        from demiflow.execution.journal.dataflow_stage_facts import stream_scopes
        from demiflow.execution.pipeline.run_context import payload_scope, run_scope

        with self._lock, run_scope(self.run), payload_scope(self.run, None,
                owner_limits={'memory_bytes': self.bounds.max_resident_bytes}):
            for occurrence, (node, stage, _, _) in self._targets.items():
                self.run.check_stop()
                if node.kernel.configuration['commit_scope'] == 'batch':
                    self._batches[occurrence].preflight_recovery()
                    continue
                with closing(stream_scopes(self.run.journal, self.run.fence, self.action.action_id,
                        occurrence, max_commits=self.run.limits['max_commits'],
                        max_control_bytes=self.bounds.max_control_bytes, schema=WRITE_SCHEMA,
                        readonly=True)) as entries:
                    seen = False
                    for scope_id, declaration in entries:
                        if seen:
                            raise DataflowError('CORRUPT_ARTIFACT', 'Whole write has multiple original scopes')
                        seen = True
                        self._whole_scope_input(scope_id, declaration, node, stage)
                        fact = self.run.journal.latest_execution_commit(scope_id)
                        if fact is None or fact['prepared'] is None:
                            # Original request() must still authenticate the
                            # replayed finite input before any first prepare.
                            continue
                        self._inspect_whole(scope_id, declaration, fact, node, stage, recover=True)

    def verify_recovery(self, image):
        original = False
        for batch in self._batches.values():
            original = batch.verify_recovery(image) or original
        return original

    def writer_completion(self, image, stage):
        """Read the original writer's completion through 13's authenticated reader."""
        if image is None:
            return None
        from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        partition, = stage.partitions
        physical = self.execution._physical
        work = compute_whole_work_id(self.action.action_id, physical.plan_revision,
                                     stage.stage_id, partition)
        ref = image.completed_work.get(work)
        if ref is None:
            return None
        fact = self.run.journal.execution_commit(image.commit_id)
        origins = [item for item in image.contributions
                   if item.work_id == work and item.completion_ref == ref]
        if (fact is None or fact['status'] != 'acked' or fact['action_id'] != self.action.action_id
                or image.cut.plan_revision != physical.plan_revision or len(origins) != 1
                or ref not in (*image.material_roots, *image.evidence_refs)
                or ref.media_type != WORK_COMPLETION_MEDIA):
            raise DataflowError('CORRUPT_ARTIFACT', 'Writer completion lacks its original acknowledged boundary')
        value = self.execution._checkpoint._read_boundary_completion(origins[0])
        if (value.work_id, value.stage_id, value.partition_id) != (work, stage.stage_id, partition):
            raise DataflowError('CORRUPT_ARTIFACT', 'Writer completion belongs to another original work')
        return value

    def verify_completed(self, image, *, occurrence=None, completed_occurrences=()):
        """Inspect original ACKs using verified work or independent completion.

        ``completed_occurrences`` comes from 13's authenticated final unit heads.
        It requires the same complete publication history as a whole-work ACK;
        inspection never publishes or repairs a target.
        """
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        from demiflow.execution.journal.dataflow_stage_facts import stream_scopes

        requested = occurrence
        found = False
        for occurrence, (node, stage, spec, _) in self._targets.items():
            if requested is not None and occurrence != requested:
                continue
            partition, = stage.partitions
            work = compute_whole_work_id(self.action.action_id,
                self.execution._physical.plan_revision, stage.stage_id, partition)
            completion = self.writer_completion(image, stage)
            completed = (occurrence in completed_occurrences
                or completion is not None and completion.completion_reason == 'source_exhausted')
            kind = node.kernel.configuration['commit_scope']
            previous = None
            next_ordinal, finished, pending = 0, False, False
            entries = stream_scopes(self.run.journal, self.run.fence, self.action.action_id,
                occurrence, max_commits=self.run.limits['max_commits'],
                max_control_bytes=self.bounds.max_control_bytes, schema=WRITE_SCHEMA, readonly=True)
            try:
                for scope_id, declaration in entries:
                    body = declaration['request']
                    fact = self.run.journal.latest_execution_commit(scope_id)
                    if (body['scope'] != kind or type(body['ordinal']) is not int
                            or body['ordinal'] != next_ordinal or finished or pending):
                        raise DataflowError('CORRUPT_ARTIFACT', 'Write scopes lack one original ordered prefix')
                    next_ordinal += 1
                    if fact is None or fact['status'] != 'acked':
                        if completed:
                            raise DataflowError('CORRUPT_ARTIFACT', 'Completed writer has an unconfirmed original scope')
                        pending = True
                        continue
                    found = True
                    if kind == 'batch':
                        previous = self._batches[occurrence]._verify_finished_scope(scope_id,
                            declaration, fact, work_id=work, partition=partition, previous=previous)
                        finished = declaration['batch']['finish']
                    else:
                        self._inspect_whole(scope_id, declaration, fact, node, stage)
                        finished = True
                if completed and not finished:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Completed writer lacks its original confirmed finish')
            except DataflowError:
                raise
            except (KeyError, TypeError, ValueError) as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed write scope has invalid original evidence') from exc
            finally:
                entries.close()
        return found

    def _whole_scope_input(self, scope_id, declaration, node, stage):
        """Authenticate the original scope even before it has a prepared fact."""
        body = declaration['request']
        config = thaw_json(node.kernel.configuration)
        partition, = stage.partitions
        work = whole_work_id(self.execution._physical.plan_id, stage.stage_id, partition)
        options = sealed_write_options(config)
        expected = dict(schema=_SCHEMA, node_id=node.occurrence_id, request=body,
                        target=config['target'], options=options)
        if config['target_kind'] == 'datasink' and 'target_kind' in declaration:
            expected['target_kind'] = 'datasink'
        from demiflow.execution.contracts.record_selection import MEDIA as SELECTION_MEDIA
        from demiflow.execution.contracts.record_codec import SEAL_MEDIA_TYPE
        manifest = ArtifactRef(**body['manifest'])
        manifest_media = SELECTION_MEDIA if config.get('write_selection') else SEAL_MEDIA_TYPE
        if (declaration != expected or set(body) != _FIELDS or body['schema'] != _SCHEMA
                or body['scope'] != 'whole' or body['ordinal'] != 0 or type(body['ordinal']) is not int
                or body['eoi'] is not True or body['partition'] != partition or body['work_id'] != work
                or body['invocation'] != _invocation(node.occurrence_id, work, 0)
                or scope_id != write_scope_id(self.action.action_id, node.occurrence_id, work, 0)
                or manifest.media_type != manifest_media or manifest.size_bytes > self.bounds.max_control_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed whole write differs from its sealed declaration')
        return manifest

    def _inspect_whole(self, scope_id, declaration, fact, node, stage, *, recover=False):
        from demiflow.execution.checkpoint.commit import CommitCoordinator
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        from demiflow.execution.pipeline.run_context import RunAction, run_scope
        from demiflow.execution.outputs.sinks import resolve_native_target
        from .write_projection import NoEffectSink

        manifest = self._whole_scope_input(scope_id, declaration, node, stage)
        body, config = declaration['request'], thaw_json(node.kernel.configuration)
        options = sealed_write_options(config)
        position = fact['intent']['position']
        if (fact['action_id'] != scope_id or fact['sequence'] != 1
                or position != SourcePosition(body['work_id'], position.get('next_ordinal')).to_dict()):
            raise DataflowError('CORRUPT_ARTIFACT', 'Whole write intent differs from its original scope')
        target, sink_id, _, bounds, disk_bytes = self._whole_target(node)
        scope = RunAction(self.run, scope_id, declaration)
        prepared = fact['prepared']['sinks'].get(sink_id)
        from .object_sink import is_object_write_preparation, object_rows_for_write_scope
        row_prepared = prepared['rows'] if is_object_write_preparation(prepared) else prepared
        empty = type(row_prepared) is dict and row_prepared.get('schema') == 'demiflow.empty-write-selection.v1'
        if empty and (not config.get('write_selection') or config['mode'] in {'create', 'overwrite'}):
            raise DataflowError('CORRUPT_ARTIFACT', 'Whole write cannot substitute an empty selection receipt')
        sink = (NoEffectSink(scope, sink_id) if empty else
                resolve_native_target(scope, target, write_options=options, schema_merge_disk_bytes=disk_bytes,
                                      exact_merge_source=self._exact_merge_source(node)))
        sink = self._owned_target(sink, node)
        sink = object_rows_for_write_scope(self.action, scope, sink,
                                          prepared=prepared, status=fact['status'])
        try:
            with run_scope(self.run):
                coordinator = CommitCoordinator(scope)
                if recover and fact['status'] != 'acked':
                    from demiflow.execution.storage.gc import validate_material_closure
                    validate_material_closure(self.run, bounds, (manifest,))
                    fact, = coordinator.recover({sink_id: sink})
                coordinator.inspect_completed(fact, {sink_id: sink})
        except UnresolvedCommit as exc:
            raise DataflowError('UNKNOWN_EFFECT', 'Cannot establish original confirmed whole write') from exc
        except (OSError, ValueError, RecoveryContractError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed whole write receipt differs') from exc
        self._completed(node, fact, sink_id)

    def _whole_target(self, node):
        """Resolve only the sealed target; inspection never prepares a publication."""
        from demiflow.data.datasink import FileWriteTarget
        from demiflow.execution.outputs.lance_sink import spec_from_identity

        if node.occurrence_id in self._custom_targets:
            target, sink_id, options, _, disk_bytes = self._custom_targets[node.occurrence_id]
            return target, sink_id, options, self.bounds_for(node), disk_bytes
        config = thaw_json(node.kernel.configuration)
        disk_bytes = None
        bounds = self.bounds_for(node)
        if config['target_kind'] == 'file':
            target = FileWriteTarget.from_arguments(config['target'])
            sink_id = 'file'
        elif config['target_kind'] == 'lance_schema_merge':
            from demiflow.lance.schema_merge import SCHEMA_MERGE_RSS
            target = spec_from_identity(config['target'])
            bounds = replace(bounds, max_resident_bytes=bounds.max_resident_bytes - SCHEMA_MERGE_RSS)
            disk_bytes = bounds.max_spill_bytes
            sink_id = 'lance'
        elif config['target_kind'] == 'lance_whole':
            target = spec_from_identity(config['target'])
            sink_id = 'lance'
        elif config['target_kind'] == 'datasink':
            from demiflow.execution.seal.plan import CODE_PIN_MEDIA, _read_json, verify_dataflow_program
            pin = _read_json(self.store, self.execution._sealed.code_pin_ref,
                            max_bytes=bounds.max_control_bytes, media_type=CODE_PIN_MEDIA)
            if node.program_ref is None:
                raise DataflowError('INVALID_CONTRACT', 'Custom write has no original sealed target program')
            # Decode inside this original serial publication workspace and
            # the run's remaining absolute deadline, before constructing the
            # target. Retained targets have already reduced bounds_for(node).
            import time
            deadline = min(time.monotonic() + bounds.timeout_ms / 1000,
                self.run.started + self.run.limits['timeout_s'],
                time.monotonic() + self.run.deadline - time.time())
            program = verify_dataflow_program(node.program_ref,
                expected_pin=pin['programs'][node.occurrence_id], store=self.store, bounds=bounds,
                loading_bytes=bounds.max_resident_bytes, deadline=deadline)
            target = program.value
            if config.get('write_selection'):
                from demiflow.data.plan import CallableSpec
                from demiflow.execution.operator_bindings.write_selection import WriteSelection
                if (program.kind != 'callable' or type(target) is not CallableSpec
                        or target.target is not WriteSelection):
                    raise DataflowError('INVALID_CONTRACT', 'Write selector has no original target declaration')
                target = target.constructor_kwargs['target']
            elif program.kind != 'sink':
                raise DataflowError('INVALID_CONTRACT', 'Custom write has no original sink program')
            if target.recovery_identity() != config['target']:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Custom target differs from its sealed declaration')
            from demiflow.execution.outputs.sinks import custom_sink_id
            sink_id = custom_sink_id(target)
        else:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Graph write has no bound target adapter')
        options = sealed_write_options(config)
        result = target, sink_id, options, bounds, disk_bytes
        if config['target_kind'] == 'datasink':
            self._custom_targets[node.occurrence_id] = result
            self._measure_targets()
        return result

    def _commit(self, command, body, node, spec, ref, *, selection=None):
        from demiflow.execution.checkpoint.commit import CommitCoordinator
        from demiflow.execution.pipeline.run_context import RunAction, payload_scope, run_scope
        from demiflow.execution.outputs.sinks import resolve_native_target

        config = thaw_json(node.kernel.configuration)
        target, sink_id, options, bounds, disk_bytes = self._whole_target(node)
        if self.retain_output is not None and config['target_kind'] in {'lance_whole', 'lance_schema_merge'}:
            self.retain_output(node.occurrence_id, target.uri)
        scope_id = command.operation_id
        declaration = dict(schema=_SCHEMA, node_id=node.occurrence_id,
                           request=body, target=config['target'], options=options)
        if config['target_kind'] == 'datasink':
            declaration['target_kind'] = 'datasink'
        self.run.journal.bind_commit_scope(self.run.fence, scope_id, self.action.action_id, declaration)
        scope = RunAction(self.run, scope_id, declaration)
        limits = dict(memory_bytes=bounds.max_resident_bytes,
                      max_row_bytes=bounds.max_row_bytes, max_batch_bytes=bounds.max_batch_bytes)
        # This request may run on the original journal service thread. Bind
        # its already authenticated driver owner, never the worker's context.
        with run_scope(self.run), payload_scope(self.run, None, owner_limits=limits):
            from .write_projection import NoEffectSink
            sink = (NoEffectSink(scope, sink_id) if selection is not None and selection['selected'] == 0
                    and config['mode'] not in {'create', 'overwrite'}
                    else resolve_native_target(scope, target, write_options=options, schema_merge_disk_bytes=disk_bytes,
                                      exact_merge_source=self._exact_merge_source(node)))
            coordinator = CommitCoordinator(scope)
            native = sink
            sink = self._owned_target(sink, node)
            existing = self.run.journal.latest_execution_commit(scope_id)
            try:
                if existing is not None and existing['status'] != 'pending':
                    from .object_sink import object_rows_for_write_scope
                    sink = object_rows_for_write_scope(self.action, scope, sink,
                        prepared=existing['prepared']['sinks'][sink_id], status=existing['status'])
                    fact, = coordinator.recover({sink_id: sink})
                else:
                    manifest = self._manifest(ref, spec, body['partition'], bounds=bounds)
                    if selection is not None and selection['rows'] != manifest['total_rows']:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Write selection changed the original input size')
                    from demiflow.execution.outputs.sinks import publication_blocks
                    from .write_projection import selected_blocks, selection_bits
                    def input_blocks(read_bounds):
                        original = publication_blocks(manifest, store=self.store, bounds=read_bounds,
                            batch_rows=self.batch_rows,
                            publication_workspace=read_bounds.max_resident_bytes,
                            declared_schema=write_input_schema(node, target=target, bounds=read_bounds,
                                selection=selection is not None, graph=self.execution._graph,
                                physical=self.execution._physical),
                            publication_metadata=True, finite=True,
                            split_conversion_batches=config['target_kind'] in {'lance_whole', 'lance_schema_merge'})
                        return selected_blocks(original,
                            choices=selection_bits(selection, store=self.store, bounds=read_bounds)
                                    if selection is not None else None,
                            columns=(getattr(getattr(target, 'schema', None), 'names', None)
                                     if selection is not None else None), bounds=read_bounds)
                    from .object_sink import object_rows_for_write_scope, write_scope_deadline
                    # The whole input's own typed roots, before selection or
                    # column projection, are the material basis of this scope.
                    sink = object_rows_for_write_scope(self.action, scope, sink,
                        material_roots=tuple(ArtifactRef(**part['data_ref']) for part in manifest['partitions']),
                        bounds=bounds, deadline=write_scope_deadline(self.run, bounds),
                        status=existing['status'] if existing is not None else None)
                    blocks = input_blocks(bounds)
                    try:
                        fact = coordinator.commit(1, outputs={sink_id: (sink, blocks)},
                            position=SourcePosition(body['work_id'], manifest['total_rows']))
                    finally:
                        blocks.close()
            except UnresolvedCommit as exc:
                raise DataflowError('UNKNOWN_EFFECT',
                    'Original graph write effect cannot be established: ' + str(exc)) from exc
            finally:
                # This sink is rebuilt per commit. If its failed preparation
                # left a real handle unclosed, the service keeps the sink so
                # its own lifecycle close() finishes that close.
                if getattr(native, 'close_pending', False):
                    self._unclosed_sinks.append(native)
        if fact['status'] != 'acked':
            raise DataflowError('UNKNOWN_EFFECT', 'Graph write lacks its original ACK')
        self._completed(node, fact, sink_id)
        if self.confirm_output is not None and config['target_kind'] in {'lance_whole', 'lance_schema_merge'}:
            self.confirm_output(node.occurrence_id, fact['receipts'][sink_id])
        return NativeJournalReply(command.operation_id,
            {'status': 'acked', 'receipt': fact['receipts'][sink_id]}, None)

    def _manifest(self, ref, spec, partition, *, bounds):
        from demiflow.execution.exchange.dataflow_channels import finite_scope_members
        from demiflow.execution.storage.segments import block_totals

        parts = []
        total_rows = total_bytes = 0
        for producer in finite_scope_members(ref, spec, target=partition, store=self.store, bounds=bounds):
            root = ArtifactRef(**producer['manifest_ref'])
            rows = producer['last_sequence'] + 1
            observed, size = block_totals(self.store, root, bounds)
            if observed is not None and observed != rows:
                raise DataflowError('CORRUPT_ARTIFACT', 'Graph write input totals differ from the original finite seal')
            total_rows += rows
            total_bytes += size
            if (total_rows > bounds.max_output_rows
                    or total_bytes > min(spec.storage_bytes, bounds.max_spill_bytes)):
                raise DataflowError('BUDGET_EXCEEDED', 'Whole write input exceeds its original finite quota')
            parts.append(dict(partition_id=producer['partition_id'], data_ref=asdict(root), rows=rows, bytes=size))
        return dict(partitions=parts, total_rows=total_rows, total_bytes=total_bytes, columns=None)
