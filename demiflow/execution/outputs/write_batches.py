"""Ordered graph write batches using the original journal and target CAS."""
from dataclasses import asdict, replace
import hashlib

from demiflow.execution.contracts.dataflow import ArtifactRef, NativeJournalReply
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, SourcePosition, UnresolvedCommit, document, identity
from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA, RECORDS_MEDIA

BATCH_SCHEMA = 'demiflow.write-batch.v2'
STATEFUL_BATCH_SCHEMA = 'demiflow.write-batch.v3'
_FIELDS = {'schema', 'finish', 'rows', 'data_ref', 'selected'}


def write_batch_checkpoint_capability(spec):
    """Describe the original fixed write adapter without effects.

    Every input member is returned only after its original target receipt.
    A local quiet image retains the partial batch and its original ordinal;
    unfinished target commits remain governed by the existing write journal.
    Stateful selection uses its drained semantic owner and original batch
    journal; the latter retains the exact selection and post-selection state.
    """
    if spec.kind != 'WriteOp':
        return None
    config = spec.configuration
    facts = config.get('execution_contract', {})
    rows = config.get('batch_size')
    state = (spec.state == 'none' and facts.get('state_ownership') == 'none'
             and facts.get('snapshot_mode') == 'none')
    state |= (spec.state == 'adapter' and config.get('write_selection') is True
              and facts.get('state_ownership') == 'semantic_owner'
              and facts.get('snapshot_mode') == 'quiescent'
              and facts.get('lifecycle', {}).get('resolution') == 'static')
    if (spec.kind != 'WriteOp' or not state or spec.effect != 'committing'
            or config.get('commit_scope') != 'batch'
            or config.get('completion_barrier') != 'ordered_fixed_write'
            or config.get('target_kind') not in ('lance_batch', 'material_batch')
            or facts.get('batch_membership') != 'fixed'
            or len(spec.inputs) != 1 or spec.inputs[0].requirement != 'incremental'
            or type(rows) is not int or not 0 < rows < 2**63
            or type(config.get('concurrency', 1)) is not int or config.get('concurrency', 1) != 1
            or config.get('callable_scope') == 'worker' or config.get('task_batch_rows')
            or config.get('shared_actor') or config.get('flush_interval')):
        return None
    return dict(input_rows=rows, material_refs=int(config.get('reference_kind') == 'material'
        and config.get('output_ref') is not None))


def spool_batch(records, *, services, finish, selected=None, selection_state=None):
    """Persist original record frames, with no row conversion at the worker."""
    from demiflow.execution.contracts.dataflow import stage_resident_bytes
    from demiflow.execution.contracts.record_codec import frame_parts, retained_record_bytes

    bounds = services.bounds
    resident = stage_resident_bytes(services.assignment)
    retained = sum(retained_record_bytes(record, bounds) for record in records)

    def chunks():
        for record in records:
            services.check_stop()
            _, parts = frame_parts(record, bounds, retained=retained, resident_bytes=resident)
            try:
                yield from parts
            finally:
                parts.close()

    ref = None
    if records:
        media = MATERIAL_RECORDS_MEDIA if any(record.material_refs for record in records) else RECORDS_MEDIA
        ref = services.store.put(chunks(), max_bytes=bounds.max_batch_bytes, media_type=media)
    value = dict(schema=BATCH_SCHEMA, finish=finish, rows=len(records),
                        data_ref=asdict(ref) if ref is not None else None,
                        selected=selected)
    if selection_state is not None:
        value.update(schema=STATEFUL_BATCH_SCHEMA, selection_state=asdict(selection_state))
    raw = document(value, bounds.max_control_bytes)
    return services.store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')


class GraphWriteBatches:
    """Only original sealed membership and receipts choose the next CAS."""
    def __init__(self, service, node, stage, edge):
        from .lance_sink import spec_from_identity
        from demiflow.execution.contracts.dataflow import thaw_json

        self.service, self.node, self.stage, self.edge = service, node, stage, edge
        self.run, self.action = service.run, service.action
        self.store, self.bounds = service.store, service.bounds_for(node)
        from .write_operator import sealed_write_options
        self.options = sealed_write_options(thaw_json(node.kernel.configuration))
        self.producer_eoi = set()
        self.material = None
        if node.kernel.configuration['target_kind'] == 'material_batch':
            from .material_batches import MaterialBatchTarget
            self.material = MaterialBatchTarget(self)
            self.target, self.binding = self.material.target, None
            return
        self.target = spec_from_identity(thaw_json(node.kernel.configuration['target']))
        from .lance_sink import bind_lance_target
        from .target_grants import check_write_grant
        key = identity([self.action.action_id, node.occurrence_id, 'write-target'])
        service.require_original_target_binding(node.occurrence_id, key + '-lance-target')
        binding = bind_lance_target(self.run, key, self.target)
        self.binding = binding
        check_write_grant(self.run, self.action.action_id, node.occurrence_id, binding, kind='lance_batch')

    def observe_eoi(self, edge, producer):
        if edge == self.edge:
            self.producer_eoi.add(producer)

    def _input(self, body, ref):
        import json

        if ref.media_type != 'application/json' or ref.size_bytes > self.bounds.max_control_bytes:
            raise DataflowError('INVALID_CONTRACT', 'Invalid original write batch manifest reference')
        batch = json.loads(b''.join(self.store.read(ref, max_bytes=self.bounds.max_control_bytes)))
        self._check_batch(batch)
        if batch['finish']:
            if not set(self.edge.producer_partitions) <= self.producer_eoi:
                raise DataflowError('FENCED', 'Batch finish requires the original input EOI')
        else:
            self._verify_members(body, batch)
        return batch

    def _check_batch(self, batch):
        if (type(batch) is not dict
                or not (set(batch) == _FIELDS | {'selection_state'} and batch['schema'] == STATEFUL_BATCH_SCHEMA
                        or set(batch) == _FIELDS and batch['schema'] == BATCH_SCHEMA
                        or set(batch) == _FIELDS - {'selected'} and batch['schema'] == 'demiflow.write-batch.v1')
                or type(batch['finish']) is not bool or type(batch['rows']) is not int
                or not 0 <= batch['rows'] <= self.node.kernel.configuration['batch_size']
                or batch['finish'] != (batch['rows'] == 0)
                or batch['finish'] != (batch['data_ref'] is None)):
            raise DataflowError('INVALID_CONTRACT', 'Write batch manifest differs from its closed scope')
        selected = batch.get('selected')
        if selected is not None and (type(selected) is not list
                or any(type(index) is not int or not 0 <= index < batch['rows'] for index in selected)
                or selected != sorted(set(selected)) or batch['finish']):
            raise DataflowError('INVALID_CONTRACT', 'Write selection differs from its original fixed members')
        if batch['schema'] == STATEFUL_BATCH_SCHEMA:
            from .write_selection_replay import STATE_MEDIA
            ref = ArtifactRef(**batch['selection_state'])
            if (batch['finish'] or selected is None or self.node.kernel.state != 'adapter'
                    or not self.node.kernel.configuration.get('write_selection')
                    or ref.media_type != STATE_MEDIA or ref.size_bytes > self.bounds.max_state_bytes):
                raise DataflowError('INVALID_CONTRACT', 'Write selection state differs from its original owner')

    def _bound_members(self, body, batch):
        from demiflow.execution.contracts.dataflow_kinds import NATIVE_BATCH_SCHEMA, native_batch_key

        key = native_batch_key(action_id=self.action.action_id, node_id=self.node.occurrence_id,
            work_id=body['work_id'], partition=body['partition'], ordinal=body['ordinal'])
        binding = self.run.journal.source_binding(key)
        if (type(binding) is not dict or binding.get('schema') != NATIVE_BATCH_SCHEMA
                or binding.get('action') != self.action.action_id or binding.get('node') != self.node.occurrence_id
                or binding.get('work_id') != body['work_id']
                or binding.get('partition') != body['partition'] or binding.get('ordinal') != body['ordinal']
                or type(binding.get('members')) is not list or len(binding['members']) != batch['rows']):
            raise DataflowError('FENCED', 'Write batch has no original fixed membership')
        return binding['members']

    def _verify_members(self, body, batch):
        from demiflow.execution.contracts.record_codec import decode_document, decode_frame, line_limit, read_chunk_bytes
        from demiflow.execution.kernels.batch_membership import member
        from demiflow.execution.storage.gc import validate_material_closure
        from demiflow.execution.storage.streams import frame_stream

        members = self._bound_members(body, batch)
        ref = ArtifactRef(**batch['data_ref'])
        if ref.media_type not in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA) or ref.size_bytes > self.bounds.max_batch_bytes:
            raise DataflowError('INVALID_CONTRACT', 'Write batch data escaped its sealed batch byte limit')
        chunks = self.store.read(ref, max_bytes=self.bounds.max_batch_bytes, chunk_bytes=read_chunk_bytes(self.bounds))
        stream = frame_stream(chunks, self.bounds)
        try:
            for expected in members:
                self.run.check_stop()
                line = stream.readline(line_limit(self.bounds))
                raw, item = decode_frame(line, self.bounds, retained=stream.buffered_bytes)
                del line
                row = decode_document(raw, record_id=item['record_id'], sequence=item['sequence'],
                                      bounds=self.bounds, retained=stream.buffered_bytes)
                if member(row, self.bounds) != expected:
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Write batch changed original members or bytes')
            if stream.readline(line_limit(self.bounds)):
                raise DataflowError('INVALID_CONTRACT', 'Write batch contains unbound members')
        finally:
            stream.close()
        roots = (ref,) if batch.get('selection_state') is None else (ref, ArtifactRef(**batch['selection_state']))
        validate_material_closure(self.run, self.bounds, roots)

    def _next_target(self, version):
        target = replace(self.target, mode='append', expected_version=version)
        if self.target.mode == 'overwrite':
            from demiflow.lance.storage import open_lance_dataset
            from .write_schema import overwrite_schema
            original = open_lance_dataset(target.uri, version, target.storage_options).schema
            schema = (original if target.schema is None else
                      overwrite_schema(original, target.schema, self.run.limits))
            target = replace(target, schema=schema)
        return target

    def _effect(self, body, batch):
        if self.material is not None:
            return self.material.effect(body, batch)
        from .write_operator import write_scope_id
        from demiflow.execution.journal.dataflow_stage_facts import stream_scope
        from demiflow.lance.storage import open_lance_dataset, require_compatible_schema

        ordinal = body['ordinal']
        empty = batch.get('selected') == []
        if ordinal:
            previous = write_scope_id(self.action.action_id, self.node.occurrence_id,
                                      body['work_id'], ordinal - 1)
            fact = self.run.journal.latest_execution_commit(previous)
            if fact is None or fact['status'] != 'acked':
                raise DataflowError('FENCED', 'Previous fixed write batch is unconfirmed')
            prior_scope = stream_scope(self.run.journal, self.action.action_id, previous)
            prior_batch = prior_scope.get('batch') if type(prior_scope) is dict else None
            if type(prior_batch) is not dict or type(prior_batch.get('finish')) is not bool:
                raise DataflowError('CORRUPT_ARTIFACT', 'Previous ACK lacks its original batch declaration')
            if prior_batch['finish']:
                raise DataflowError('FENCED', 'A completed batch writer cannot admit another batch')
            native = fact['receipts'][self.node.occurrence_id]['data']['native']
            prior_data = fact['receipts'][self.node.occurrence_id]['data']
            reference = prior_data.get('reference')
            if native is not None:
                data = native['data']
                base = data.get('committed_version')
                reference = dict(uri=data.get('uri'), version=base)
            if reference is not None and (type(reference['version']) is not int or reference['uri'] != self.target.uri):
                raise DataflowError('FENCED', 'Previous batch has no original target version')
            needs_empty_target = (batch['finish'] and native is None
                                  and self.target.mode in {'create', 'overwrite'})
            if empty or batch['finish'] and not needs_empty_target:
                return None, reference, (previous, fact['commit_id'])
            effective = (self._next_target(reference['version'])
                         if native is not None else self.target)
            return effective, None, (previous, fact['commit_id'])
        base = self.binding['base_version']
        if base is not None:
            baseline = open_lance_dataset(self.target.uri, None)
            if baseline.version != base:
                raise DataflowError('UNKNOWN_EFFECT', 'Original fixed Lance batch target version changed')
            if self.target.mode == 'overwrite':
                from .write_schema import overwrite_schema
                if self.target.schema is not None:
                    overwrite_schema(baseline.schema, self.target.schema, self.run.limits)
            else:
                require_compatible_schema(self.target.schema, baseline.schema)
            if empty or batch['finish'] and self.target.mode == 'append':
                return None, dict(uri=self.target.uri, version=baseline.version), None
        if empty:
            return None, None, None
        return self.target, None, None

    def _adapter(self, declaration, scope_id):
        from .lance_sink import _BatchSink
        from demiflow.execution.pipeline.run_context import RunAction

        scope = RunAction(self.run, scope_id, declaration)
        return scope, _BatchSink(scope, declaration, store=self.store, bounds=self.bounds,
                                parent_action_id=self.action.action_id)

    def request(self, command, body, ref):
        from demiflow.execution.journal.dataflow_stage_facts import stream_scope
        from demiflow.execution.seal.program_identity import describe

        operation = command.operation_id
        sink_id = self.node.occurrence_id
        existing = stream_scope(self.run.journal, self.action.action_id, operation)
        if existing is None:
            batch = self._input(body, ref)
            spec, reference, previous = self._effect(body, batch)
            no_effect = None
            if spec is None:
                parent_scope, parent_commit = previous if previous is not None else (None, None)
                no_effect = dict(reason='finish' if batch['finish'] else 'empty_selection', previous_scope_key=parent_scope,
                    previous_commit_id=parent_commit, previous_sink_id=sink_id if parent_scope is not None else None)
            effective = spec or self.target
            declaration = dict(schema=body['schema'], node_id=sink_id, sink_id=sink_id, request=body,
                request_key=command.request_key, target=(self.material.declaration if self.material else describe(effective)),
                write_options=self.options,
                reference=reference, previous_scope=previous, no_effect=no_effect, batch=batch)
            self.run.journal.bind_commit_scope(self.run.fence, operation, self.action.action_id, declaration)
        else:
            if existing['request_key'] != command.request_key or existing['request'] != body:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Write batch does not match its original scope')
            declaration = existing
            batch = declaration['batch']
        fact = self._publish_original(declaration, operation)
        return NativeJournalReply(operation, {'status': 'acked', 'receipt': fact['receipts'][sink_id]}, None)

    def _publish_original(self, declaration, operation):
        """Use the original scope protocol with its authenticated stored batch."""
        from .sinks import publication_blocks
        from demiflow.execution.checkpoint.commit import CommitCoordinator
        from demiflow.execution.pipeline.run_context import payload_scope
        body, batch = declaration['request'], declaration['batch']
        sink_id = self.node.occurrence_id
        scope, sink = self._adapter(declaration, operation)
        if self.material is None and self.service.retain_output is not None:
            self.service.retain_output(self.node.occurrence_id, self.target.uri)
        coordinator = CommitCoordinator(scope)
        bounds = self.bounds
        limits = dict(memory_bytes=bounds.max_resident_bytes,
                      max_row_bytes=bounds.max_row_bytes, max_batch_bytes=bounds.max_batch_bytes)
        try:
            with payload_scope(self.run, None, owner_limits=limits):
                fact = self.run.journal.latest_execution_commit(operation)
                if fact is not None and fact['status'] != 'pending':
                    from .object_sink import object_rows_for_write_scope
                    sink = object_rows_for_write_scope(self.action, scope, sink,
                        prepared=fact['prepared']['sinks'][sink_id], status=fact['status'])
                    fact, = coordinator.recover({sink_id: sink})
                else:
                    target = batch['data_ref']
                    manifest = dict(partitions=[] if target is None else [
                        dict(partition_id=body['partition'], data_ref=target,
                             rows=batch['rows'], bytes=target['size_bytes'])], total_rows=batch['rows'],
                        total_bytes=0 if target is None else target['size_bytes'], columns=None)
                    def input_blocks(read_bounds):
                        from .write_operator import write_input_schema
                        selection = self.node.kernel.configuration.get('write_selection')
                        original = publication_blocks(manifest, store=self.store, bounds=read_bounds,
                            batch_rows=self.service.batch_rows,
                            publication_workspace=read_bounds.max_resident_bytes, publication_metadata=True,
                            declared_schema=write_input_schema(self.node, target=self.target,
                                bounds=read_bounds, selection=selection,
                                graph=self.service.execution._graph, physical=self.service.execution._physical))
                        from .write_projection import selected_blocks
                        members = None if batch.get('selected') is None else frozenset(batch['selected'])
                        choices = None if members is None else (index in members for index in range(batch['rows']))
                        return selected_blocks(original, choices=choices,
                            columns=self.target.schema.names if selection and self.material is None and self.target.schema is not None
                                    else None, bounds=read_bounds)
                    if self.material is not None:
                        from .material_batches import selected_material_rows
                        blocks = selected_material_rows(batch, sink=sink, partition=body['partition'])
                    else:
                        blocks = input_blocks(bounds)
                        if self.target.mode == 'overwrite' and sink.spec.mode == 'append' and sink.native is not None:
                            from .write_schema import complete_overwrite
                            write_schema = sink.spec.schema
                            def completed(source):
                                try:
                                    for block in source:
                                        yield complete_overwrite(block, write_schema, self.run.limits)
                                finally:
                                    source.close()
                            blocks = completed(blocks)
                    from .object_sink import object_rows_for_write_scope, write_scope_deadline
                    from demiflow.execution.contracts.dataflow import ArtifactRef
                    # This fixed batch's own typed root, before selection or
                    # column projection, is the material basis of this scope.
                    sink = object_rows_for_write_scope(self.action, scope, sink,
                        material_roots=() if target is None else (ArtifactRef(**target),),
                        bounds=bounds, deadline=write_scope_deadline(self.run, bounds),
                        status=fact['status'] if fact is not None else None)
                    try:
                        fact = coordinator.commit(1, outputs={sink_id: (sink, blocks)},
                                                 position=SourcePosition(body['work_id'], body['ordinal'] + 1))
                    finally:
                        blocks.close()
        finally:
            if self.material is not None:
                self.service._close_sink(sink)
        if fact['status'] != 'acked':
            raise UnresolvedCommit('Original batch write has no ACKed scope')
        if batch['finish'] and self.material is None and self.service.confirm_output is not None:
            self.service.confirm_output(self.node.occurrence_id, fact['receipts'][sink_id])
        return fact

    def _verify_finished_scope(self, scope, declaration, fact, *, work_id, partition, previous,
                               recover=False, replay_material=False):
        from .write_operator import _FIELDS as write_fields, _invocation, write_scope_id
        from demiflow.execution.checkpoint.commit import CommitCoordinator
        from demiflow.execution.seal.program_identity import describe

        occurrence = self.node.occurrence_id
        body = declaration['request']
        ordinal = body['ordinal']
        batch = declaration['batch']
        self._check_batch(batch)
        raw = document(batch, self.bounds.max_control_bytes)
        manifest = ArtifactRef(**body['manifest'])
        if (set(body) != write_fields or type(ordinal) is not int
                or body['schema'] != declaration['schema'] or body['scope'] != 'batch'
                or body['eoi'] is not False or body['work_id'] != work_id or body['partition'] != partition
                or body['invocation'] != _invocation(occurrence, work_id, ordinal)
                or manifest.media_type != 'application/json' or manifest.size_bytes != len(raw)
                or manifest.digest != hashlib.sha256(raw).hexdigest() or manifest.key != manifest.digest
                or scope != write_scope_id(self.action.action_id, occurrence, work_id, ordinal)
                or declaration['request_key'] != hashlib.sha256(document(body, self.bounds.max_control_bytes)).hexdigest()
                or fact is not None and (fact['action_id'] != scope or fact['sequence'] != 1
                    or fact['intent']['position'] != SourcePosition(work_id, ordinal + 1).to_dict())
                or declaration['sink_id'] != occurrence
                or declaration['previous_scope'] != (None if previous is None else list(previous[:2]))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed write scope differs from the original fixed batch')
        if self.material is not None:
            no_effect, reference, has_native = self.material.chain(batch, previous)
            version = previous[2] if previous is not None else None
            if (declaration['target'] != self.material.declaration or declaration['no_effect'] != no_effect
                    or declaration['reference'] != reference or declaration['write_options'] != self.material.options):
                raise DataflowError('CORRUPT_ARTIFACT', 'Completed material target differs from its original chain')
        else:
            no_effect = reference = None
            target = self.target
            version = self.binding['base_version'] if previous is None else previous[2]
            has_native = previous is not None and previous[3]
            if batch.get('selected') == [] or batch['finish'] and (has_native or target.mode == 'append'):
                reference = None if version is None else dict(uri=target.uri, version=version)
                no_effect = dict(reason='finish' if batch['finish'] else 'empty_selection',
                    previous_scope_key=None if previous is None else previous[0],
                    previous_commit_id=None if previous is None else previous[1],
                    previous_sink_id=None if previous is None else occurrence)
            elif has_native:
                target = self._next_target(version)
            if (declaration['target'] != describe(target) or declaration['no_effect'] != no_effect
                    or declaration['reference'] != reference or declaration['write_options'] != self.options):
                raise DataflowError('CORRUPT_ARTIFACT', 'Completed batch target differs from its sealed CAS chain')
        if not batch['finish']:
            if replay_material:
                self._verify_members(body, batch)
            else:
                self._bound_members(body, batch)
        if fact is None or fact['prepared'] is None:
            if not recover:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Completed write lacks a prepared scope')
            if fact is None or not replay_material:
                return scope, None, version, has_native
            # An existing intent owns this exact native request. Its original
            # stored batch has just passed membership/material verification;
            # settle it through the same coordinator before the run source
            # gate. No source input, parent cut or Worker reply is invented.
            fact = self._publish_original(declaration, scope)
        action, sink = self._adapter(declaration, scope)
        from .object_sink import object_rows_for_write_scope
        sink = object_rows_for_write_scope(self.action, action, sink,
            prepared=fact['prepared']['sinks'][occurrence], status=fact['status'])
        try:
            coordinator = CommitCoordinator(action)
            if recover and fact['status'] != 'acked':
                fact, = coordinator.recover({occurrence: sink})
            verified = coordinator.inspect_completed(fact, {occurrence: sink})
        except UnresolvedCommit as exc:
            raise DataflowError('UNKNOWN_EFFECT', 'Cannot establish original confirmed batch write') from exc
        except (OSError, ValueError, RecoveryContractError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed batch write receipt differs') from exc
        finally:
            if self.material is not None:
                self.service._close_sink(sink)
        native = verified['receipts'][occurrence]['data']['native']
        if no_effect is None:
            selected_rows = batch['rows'] if batch.get('selected') is None else len(batch['selected'])
            if self.material is not None:
                from demiflow.execution.contracts.write_material import material_reference
                if native is None or native['data']['rows'] != selected_rows:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original material receipt changed selected row count')
                material_reference(native['data'])
                version = native['data']
            else:
                if (native is None or native['data']['input_rows'] != selected_rows
                        or type(native['data']['committed_version']) is not int):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original target receipt differs from fixed batch row count')
                version = native['data']['committed_version']
            has_native = True
        elif (native is not None) != has_native:
            raise DataflowError('CORRUPT_ARTIFACT', 'No-effect scope changed the original publication chain')
        return scope, fact['commit_id'], version, has_native

    def preflight_recovery(self):
        """Settle original F intents from their exact material, preserving E progress."""
        from contextlib import closing
        from .write_operator import WRITE_SCHEMA
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        from demiflow.execution.journal.dataflow_stage_facts import stream_scopes

        partition, = self.stage.partitions
        work = compute_whole_work_id(self.action.action_id, self.service.execution._physical.plan_revision,
                                     self.stage.stage_id, partition)
        previous = None
        expected = 0
        finished = pending = False
        with closing(stream_scopes(self.run.journal, self.run.fence, self.action.action_id,
                self.node.occurrence_id, max_commits=self.run.limits['max_commits'],
                max_control_bytes=self.bounds.max_control_bytes, schema=WRITE_SCHEMA,
                readonly=True)) as entries:
            for scope, declaration in entries:
                self.run.check_stop()
                body = declaration['request']
                if (finished or pending or body['scope'] != 'batch'
                        or type(body['ordinal']) is not int or body['ordinal'] != expected):
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Original write preflight lacks an ordered prefix')
                fact = self.run.journal.latest_execution_commit(scope)
                unresolved = fact is not None and fact['status'] != 'acked'
                previous = self._verify_finished_scope(scope, declaration, fact, work_id=work,
                    partition=partition, previous=previous, recover=True, replay_material=unresolved)
                pending = previous[1] is None
                finished = declaration['batch']['finish']
                expected += 1

    def verify_recovery(self, image):
        """Reconcile original writes without advancing the parent recovery cut.

        A write may be ahead of that cut (D14.25-27). Its original material,
        members, scope and native receipt remain authoritative; ordinary replay
        must match them before its rows are delivered again.
        """
        from .write_operator import WRITE_SCHEMA
        from demiflow.execution.checkpoint.commit import CommitCoordinator
        from demiflow.execution.contracts import state_codec
        from demiflow.execution.contracts.dataflow import RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
        from demiflow.execution.journal.dataflow_stage_facts import stream_scopes
        from demiflow.execution.storage.streams import read_kernel_image

        if not self.action.replaying or image is not None and image.cut.final:
            return
        occurrence = self.node.occurrence_id
        partition, = self.stage.partitions
        participant = compute_participant_id(self.stage.stage_id, partition)
        work_id = compute_whole_work_id(self.action.action_id, self.service.execution._physical.plan_revision,
                                        self.stage.stage_id, partition)
        completion = image.completed_work.get(work_id) if image is not None else None
        if completion is not None and (
                image.schema not in (RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7)
                or not self.service.execution._checkpoint.is_latest_image(image)
                or not any(c.participant_id == participant and c.work_id == work_id
                           and c.completion_ref == completion for c in image.contributions)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed write lacks its original ACKed work proof')
        verified_completion = self.service.writer_completion(image, self.stage)
        if verified_completion is not None and verified_completion.completion_reason == 'terminal_satisfied':
            # Downstream satisfaction does not create a whole-input finish, nor
            # does it authorize replay of an unresolved later write scope.
            return self.service.verify_completed(image, occurrence=occurrence)
        restored_ordinal = 0
        ref = next((cut.operator_states.get(occurrence) for cut in image.contributions
                    if cut.participant_id == participant), None) if image else None
        if ref is not None and completion is None:
            raw = read_kernel_image(self.store, ref, self.bounds, occurrence=occurrence, partition=partition)
            state = state_codec.loads(raw, max_bytes=self.bounds.max_state_bytes)
            if (type(state) is not dict or state.get('schema_version') != 'demiflow-kernel-image-v3'
                    or state.get('occurrence_id') != occurrence or state.get('partition_id') != partition
                    or type(state.get('batch_ordinal')) is not int or state['batch_ordinal'] < 0):
                raise DataflowError('CORRUPT_ARTIFACT', 'Write recovery state differs from its original boundary')
            restored_ordinal = state['batch_ordinal']
        highest = -1
        finished = False
        previous = None
        pending = False
        confirmed = 0
        for scope, declaration in stream_scopes(self.run.journal, self.run.fence, self.action.action_id,
                occurrence, max_commits=self.run.limits['max_commits'], max_control_bytes=self.bounds.max_control_bytes,
                schema=WRITE_SCHEMA, write_scope='batch'):
            self.run.check_stop()
            fact = self.run.journal.latest_execution_commit(scope)
            ordinal = declaration['request']['ordinal']
            if completion is not None and (fact is None or fact['status'] != 'acked' or finished):
                if fact is not None and fact['status'] != 'acked' and fact['prepared'] is not None:
                    raise DataflowError('UNKNOWN_EFFECT', 'Completed write has an original batch without an ACK')
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Completed write has missing or trailing batch scopes')
            if finished or pending or ordinal != highest + 1:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Original batch scopes lack one contiguous prefix')
            previous = self._verify_finished_scope(scope, declaration, fact,
                work_id=work_id, partition=partition, previous=previous,
                recover=completion is None,
                replay_material=completion is None and ordinal >= restored_ordinal)
            pending = previous[1] is None
            confirmed += not pending and not declaration['batch']['finish']
            finished = declaration['batch']['finish']
            highest = ordinal
        if completion is not None:
            if not finished:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Completed batch write lacks its original confirmed finish')
            return highest >= 0
        if restored_ordinal > confirmed:
            raise DataflowError('CORRUPT_ARTIFACT', 'Parent recovery advances beyond original write confirmations')
        # This proves only that original write scopes can be replayed. It does
        # not synthesize processed input, an output cursor, a cut or whole EOI.
        return highest >= 0
