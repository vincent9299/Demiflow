"""Scoped graph writes over the original finite input and commit authority."""
from dataclasses import asdict, replace
from threading import Lock

from demiflow.execution.contracts.dataflow import ArtifactRef, NativeJournalCommand, NativeJournalReply, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition, UnresolvedCommit, document, identity

WRITE_SCHEMA = 'demiflow.write.v1'
_SCHEMA = WRITE_SCHEMA
_FIELDS = {'schema', 'scope', 'work_id', 'partition', 'invocation', 'ordinal', 'manifest', 'eoi'}


def whole_work_id(plan_id, stage_id, partition):
    return identity(['demiflow.whole-write-work.v1', plan_id, stage_id, partition])


def _invocation(occurrence, work_id, ordinal):
    return identity([_SCHEMA, occurrence, work_id, ordinal])


def write_scope_id(action, occurrence, work_id, ordinal):
    return identity([_SCHEMA, action, occurrence, _invocation(occurrence, work_id, ordinal)])


def submit_write_batch(spec, records, *, services, ordinal, finish=False):
    from .write_batches import spool_batch

    if type(ordinal) is not int or ordinal < 0 or spec.configuration['commit_scope'] != 'batch':
        raise DataflowError('INVALID_CONTRACT', 'Graph write invocation differs from its fixed batch scope')
    if (not records) != finish:
        raise DataflowError('INVALID_CONTRACT', 'Only the admitted input finish may submit an empty batch')
    manifest = spool_batch(records, services=services, finish=finish)
    return _submit_write(spec, manifest, services=services, ordinal=ordinal, scope='batch')


def submit_write(spec, manifest, *, services, ordinal):
    """Request publication after the kernel has authenticated its whole input."""
    if ordinal != 0 or spec.configuration['commit_scope'] != 'whole':
        raise DataflowError('INVALID_CONTRACT', 'Graph write invocation differs from its whole scope')
    return _submit_write(spec, manifest, services=services, ordinal=ordinal, scope='whole')


def _submit_write(spec, manifest, *, services, ordinal, scope):
    from demiflow.operator_llm.journal import request_key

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
        assignment.action_id, occurrence, request_key(body), ref, None, None, {}))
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
        graph = execution._graph
        physical = execution._physical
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

    def _bind_whole_target(self, node, stage):
        # The deterministic scope is still committed only after real whole EOI.
        # This original source binding fixes its target before paid upstream work.
        work = whole_work_id(self.execution._physical.plan_id, stage.stage_id, stage.partitions[0])
        scope = write_scope_id(self.action.action_id, node.occurrence_id, work, 0)
        config = thaw_json(node.kernel.configuration)
        binding = None  # Custom targets have no built-in native target baseline.
        if config['target_kind'] == 'file':
            from .file_sink import FileWriteTarget, bind_file_target
            binding = bind_file_target(self.run, scope, FileWriteTarget.from_arguments(config['target']), mode=config['mode'])
        elif config['target_kind'] in {'lance_whole', 'lance_schema_merge'}:
            from .lance_sink import spec_from_identity, bind_lance_target
            binding = bind_lance_target(self.run, scope, spec_from_identity(config['target']))
        from .target_grants import check_write_grant
        check_write_grant(self.run, self.action.action_id, node.occurrence_id, binding,
                          kind=config['target_kind'])

    def request(self, command, record, *, lease, work_id=None, partition_id=None):
        body = dict(record)
        node, spec, producer_stage = self._authorized(command, body, lease, work_id, partition_id)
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
            residency = self.execution._checkpoint.residency or {}
            completed = set(residency.get('completed_stages', ()))
            if residency.get('phase_complete'):
                completed.update(residency.get('active_stages', ()))
            if (manifest != finite or residency.get('finite_seals', {}).get(spec.channel_id) != asdict(manifest)
                    or producer_stage not in completed):
                raise DataflowError('FENCED', 'Graph write input has no ACKed complete finite handoff')
            self.execution._scheduler.admit_publication()
            return self._commit(command, body, node, spec, manifest)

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

    def verify_recovery(self, image):
        original = False
        for batch in self._batches.values():
            original = batch.verify_recovery(image) or original
        return original

    def _commit(self, command, body, node, spec, ref):
        from demiflow.data.datasink import FileWriteTarget
        from demiflow.execution.checkpoint.commit import CommitCoordinator
        from demiflow.execution.pipeline.run_context import RunAction, payload_scope
        from demiflow.execution.outputs.lance_sink import spec_from_identity
        from demiflow.execution.outputs.sinks import resolve_native_target

        config = thaw_json(node.kernel.configuration)
        disk_bytes = None
        bounds = self.bounds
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
            program = verify_dataflow_program(node.program_ref,
                expected_pin=pin['programs'][node.occurrence_id], store=self.store, bounds=bounds)
            target = program.value
            if program.kind != 'sink' or target.recovery_identity() != config['target']:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Custom target differs from its sealed declaration')
            from demiflow.execution.outputs.sinks import custom_sink_id
            sink_id = custom_sink_id(target)
        else:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Graph write has no bound target adapter')
        options = {key: config[key] for key in ('mode', 'commit_scope', 'request_policy')}
        scope_id = command.operation_id
        declaration = dict(schema=_SCHEMA, node_id=node.occurrence_id,
                           request=body, target=config['target'], options=options)
        self.run.journal.bind_commit_scope(self.run.fence, scope_id, self.action.action_id, declaration)
        scope = RunAction(self.run, scope_id, declaration)
        limits = dict(memory_bytes=bounds.max_resident_bytes,
                      max_row_bytes=bounds.max_row_bytes, max_batch_bytes=bounds.max_batch_bytes)
        with payload_scope(self.run, None, owner_limits=limits):
            sink = resolve_native_target(scope, target, write_options=options, schema_merge_disk_bytes=disk_bytes)
            coordinator = CommitCoordinator(scope)
            existing = self.run.journal.latest_execution_commit(scope_id)
            try:
                if existing is not None and existing['status'] != 'pending':
                    fact, = coordinator.recover({sink_id: sink})
                else:
                    manifest = self._manifest(ref, spec, body['partition'])
                    from demiflow.execution.outputs.sinks import publication_blocks
                    blocks = publication_blocks(manifest, store=self.store, bounds=bounds,
                        batch_rows=self.run.limits['batch_rows'],
                        publication_workspace=bounds.max_resident_bytes, publication_metadata=True, finite=True)
                    try:
                        fact = coordinator.commit(1, outputs={sink_id: (sink, blocks)},
                            position=SourcePosition(body['work_id'], manifest['total_rows']))
                    finally:
                        blocks.close()
            except UnresolvedCommit as exc:
                raise DataflowError('UNKNOWN_EFFECT', 'Original graph write effect cannot be established') from exc
        if fact['status'] != 'acked':
            raise DataflowError('UNKNOWN_EFFECT', 'Graph write lacks its original ACK')
        return NativeJournalReply(command.operation_id,
            {'status': 'acked', 'receipt': fact['receipts'][sink_id]}, None)

    def _manifest(self, ref, spec, partition):
        from demiflow.execution.exchange.dataflow_channels import finite_scope_members
        from demiflow.execution.storage.segments import block_totals

        parts = []
        total_rows = total_bytes = 0
        for producer in finite_scope_members(ref, spec, target=partition, store=self.store, bounds=self.bounds):
            root = ArtifactRef(**producer['manifest_ref'])
            rows = producer['last_sequence'] + 1
            observed, size = block_totals(self.store, root, self.bounds)
            if observed is not None and observed != rows:
                raise DataflowError('CORRUPT_ARTIFACT', 'Graph write input totals differ from the original finite seal')
            total_rows += rows
            total_bytes += size
            if (total_rows > self.bounds.max_output_rows
                    or total_bytes > min(spec.storage_bytes, self.bounds.max_spill_bytes)):
                raise DataflowError('BUDGET_EXCEEDED', 'Whole write input exceeds its original finite quota')
            parts.append(dict(partition_id=producer['partition_id'], data_ref=asdict(root), rows=rows, bytes=size))
        return dict(partitions=parts, total_rows=total_rows, total_bytes=total_bytes, columns=None)
