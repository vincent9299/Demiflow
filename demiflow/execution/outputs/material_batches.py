"""Approved material-producing targets on the original fixed WriteOp chain."""
from demiflow.data.datasink import Datasink
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import (
    RecoveryContractError, UnresolvedCommit, identity, validate_receipt,
)
from demiflow.execution.contracts.write_material import material_reference


def approved_material_target(value):
    """Resolve only the exact platform-approved passive destination format."""
    from demiflow.collect.document_library_target import document_target
    return document_target(value)


def material_sink(target, action, store, bounds, *, sink_id, rows, write_options):
    """Bind the trusted target to the same publication grant, never user flags."""
    from .sinks import resolve_native_target
    return resolve_native_target(action, target,
        write_options=write_options,
        material_store=store, material_bounds=bounds, selected_rows=rows, material_sink_id=sink_id)


class MaterialBatchTarget:
    """Target facts and original receipt links; GraphWriteBatches owns dispatch."""
    def __init__(self, owner):
        self.owner = owner
        self.target = approved_material_target(thaw_json(owner.node.kernel.configuration['target']))
        self.declaration = self.target.recovery_identity()
        from .write_operator import sealed_write_options
        self.options = sealed_write_options(thaw_json(owner.node.kernel.configuration))
        key = identity([owner.action.action_id, owner.node.occurrence_id, 'write-target']) + '-material-target'
        owner.service.require_original_target_binding(owner.node.occurrence_id, key)
        owner.run.journal.bind_source(owner.run.fence, key,
            dict(target=self.declaration, options=self.options))
        from .target_grants import check_write_grant
        check_write_grant(owner.run, owner.action.action_id, owner.node.occurrence_id, None, kind='material_batch')

    def effect(self, body, batch):
        """Empty/finish retain the last original ACK; selected rows keep one target."""
        from .write_operator import write_scope_id
        from demiflow.execution.journal.dataflow_stage_facts import stream_scope
        owner, previous, reference = self.owner, None, None
        if body['ordinal']:
            scope = write_scope_id(owner.action.action_id, owner.node.occurrence_id,
                                   body['work_id'], body['ordinal'] - 1)
            fact = owner.run.journal.latest_execution_commit(scope)
            if fact is None or fact['status'] != 'acked':
                raise DataflowError('FENCED', 'Previous fixed write batch is unconfirmed')
            prior = stream_scope(owner.run.journal, owner.action.action_id, scope)
            if (type(prior) is not dict or type(prior.get('batch')) is not dict
                    or prior['batch']['finish'] is not False or prior['target'] != self.declaration):
                raise DataflowError('FENCED', 'Previous material batch differs from its original target')
            native = fact['receipts'][owner.node.occurrence_id]['data']['native']
            reference = native['data'] if native is not None else None
            if reference is not None:
                material_reference(reference)
            previous = scope, fact['commit_id']
        if batch['finish'] or batch.get('selected') == []:
            return None, reference, previous
        return self.target, None, previous

    def chain(self, batch, previous):
        """Pure expected no-effect/reference tuple for the original ordered walk."""
        reference = previous[2] if previous is not None else None
        has_native = previous is not None and previous[3]
        no_effect = None
        if batch['finish'] or batch.get('selected') == []:
            no_effect = dict(reason='finish' if batch['finish'] else 'empty_selection',
                previous_scope_key=None if previous is None else previous[0],
                previous_commit_id=None if previous is None else previous[1],
                previous_sink_id=None if previous is None else self.owner.node.occurrence_id)
        return no_effect, reference if no_effect is not None else None, has_native


class MaterialBatchSink(Datasink):
    """The existing batch envelope around one approved material publication."""
    def __init__(self, scope, declaration, *, store, bounds, parent_action_id):
        self.scope, self.declaration = scope, declaration
        self.store, self.bounds, self.parent_action_id = store, bounds, parent_action_id
        self.sink_id = declaration['sink_id']
        self._inspection_sinks = []
        self.target = approved_material_target(declaration['target'])
        batch = declaration['batch']
        rows = batch['rows'] if batch.get('selected') is None else len(batch['selected'])
        self.native = (material_sink(self.target, scope, store, bounds, sink_id=self.sink_id, rows=rows,
            write_options=declaration['write_options'])
                       if declaration['no_effect'] is None else None)

    def prepare(self, rows, context):
        """Use original selected rows; no-effect never invokes the target factory."""
        if self.native is not None:
            from demiflow.execution.storage.owned_content import bind_external_publication_content

            def bind(content_store):
                return bind_external_publication_content(content_store, action=self.scope,
                    parent_action_id=self.parent_action_id, occurrence=self.declaration['node_id'],
                    target_identity=self.declaration['target'], artifact_store=self.store,
                    bounds=self.bounds)

            # The domain adapter creates its own exact declared content store.
            # This original per-prepare binding is never acquired by history
            # construction, inspection, or an empty/finish no-effect scope.
            self.native.bind_external_content(bind)
        return dict(native=self.native.prepare(rows, context) if self.native is not None else None,
                    **{key: self.declaration[key] for key in ('reference', 'request_key', 'no_effect')})

    def _validate(self, prepared):
        if (type(prepared) is not dict or set(prepared) != {'native', 'reference', 'request_key', 'no_effect'}
                or any(prepared[key] != self.declaration[key] for key in ('reference', 'request_key', 'no_effect'))
                or (prepared['native'] is None) != (self.native is None)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Material batch differs from original preparation')

    def _wrap(self, native, context):
        return dict(commit_id=context.commit_id, sink_id=self.sink_id, status='committed',
                    data=dict(native=native, **{key: self.declaration[key]
                                               for key in ('reference', 'request_key', 'no_effect')}))

    def _no_effect(self, prepared):
        effect, reference = prepared['no_effect'], prepared['reference']
        batch = self.declaration['batch']
        reason = 'finish' if batch['finish'] else 'empty_selection'
        if (type(effect) is not dict or set(effect) != {'reason', 'previous_scope_key',
                'previous_commit_id', 'previous_sink_id'} or effect['reason'] != reason
                or not batch['finish'] and batch.get('selected') != []):
            raise DataflowError('CORRUPT_ARTIFACT', 'Material no-effect did not select an empty range')
        previous = effect['previous_scope_key']
        if previous is None:
            if any(effect[key] is not None for key in ('previous_commit_id', 'previous_sink_id')) or reference is not None:
                raise DataflowError('CORRUPT_ARTIFACT', 'Material no-effect has a partial predecessor')
            return None
        fact = self.scope.context.journal.latest_execution_commit(previous)
        if (fact is None or fact['status'] != 'acked' or fact['commit_id'] != effect['previous_commit_id']
                or effect['previous_sink_id'] != self.sink_id or self.sink_id not in fact['receipts']):
            raise DataflowError('CORRUPT_ARTIFACT', 'Material no-effect lost original predecessor ACK')
        native = fact['receipts'][self.sink_id]['data']['native']
        if (native['data'] if native is not None else None) != reference:
            raise DataflowError('CORRUPT_ARTIFACT', 'Material no-effect changed the confirmed reference')
        if native is not None:
            self._inspect_original(native)
        return native

    def _inspect_original(self, native):
        if self._inspection_sinks:
            raise DataflowError('CAPACITY_PENDING', 'Original material inspection still owns its close obligation')
        from demiflow.execution.pipeline.run_context import RunAction
        from demiflow.execution.checkpoint.commit import commit_write_context
        from demiflow.execution.journal.dataflow_stage_facts import stream_scope
        material_reference(native['data'])
        original = self.scope.context.journal.execution_commit(native['commit_id'])
        action_id = native['data']['action_id']
        if (original is None or original['status'] != 'acked' or original['action_id'] != action_id
                or original['receipts'].get(self.sink_id, {}).get('data', {}).get('native') != native):
            raise DataflowError('CORRUPT_ARTIFACT', 'Material reference has no original publication ACK')
        declaration = stream_scope(self.scope.context.journal, self.parent_action_id, action_id)
        if declaration is None or declaration['target'] != self.declaration['target']:
            raise DataflowError('CORRUPT_ARTIFACT', 'Material reference changed its original target')
        action = RunAction(self.scope.context, action_id, declaration)
        prepared = original['prepared']['sinks'][self.sink_id]
        from .object_sink import is_object_write_preparation, object_rows_for_write_scope
        if is_object_write_preparation(prepared):
            parent = self.scope.context.journal.execution_action(self.parent_action_id)
            if parent is None:
                raise DataflowError('CORRUPT_ARTIFACT', 'Material objects lost their original parent')
            parent = RunAction(self.scope.context, self.parent_action_id, parent['declaration'])
            rows = MaterialBatchSink(action, declaration, store=self.store, bounds=self.bounds,
                                     parent_action_id=self.parent_action_id)
            self._inspection_sinks.append(rows)
            try:
                composite = object_rows_for_write_scope(parent, action, rows,
                    prepared=prepared, status=original['status'])
                composite.inspect_recorded(prepared, commit_write_context(action, native['commit_id']),
                                           original['receipts'][self.sink_id])
            finally:
                self._close_inspection(rows)
            return
        sink = material_sink(self.target, action, self.store, self.bounds,
                             sink_id=self.sink_id, rows=native['data']['rows'],
                             write_options=declaration['write_options'])
        self._inspection_sinks.append(sink)
        try:
            sink.inspect_recorded(prepared['native'],
                                  commit_write_context(action, native['commit_id']), native)
        finally:
            self._close_inspection(sink)

    def _close_inspection(self, sink):
        import sys
        original = sys.exception()
        try:
            sink.close()
        except BaseException as error:
            if original is None:
                raise
            original.add_note('Original material inspection close is still pending: ' + str(error))
        else:
            self._inspection_sinks.remove(sink)

    def inspect(self, prepared, context):
        """Only no-effect has deterministic lookup; target uncertainty stays unknown."""
        self._validate(prepared)
        if self.native is not None:
            raise UnresolvedCommit('Material target has no external publication lookup')
        return self._wrap(self._no_effect(prepared), context)

    def inspect_recorded(self, prepared, context, receipt):
        """Authenticate the recorded native result and original batch envelope."""
        self._validate(prepared)
        validate_receipt(receipt, context, self.sink_id)
        native = receipt['data'].get('native')
        if self.native is not None:
            self.native.inspect_recorded(prepared['native'], context, native)
        elif native != self._no_effect(prepared):
            raise DataflowError('CORRUPT_ARTIFACT', 'Recorded no-effect changed original native receipt')
        if self._wrap(native, context) != receipt:
            raise DataflowError('CORRUPT_ARTIFACT', 'Recorded material batch envelope differs')
        return receipt

    def commit(self, prepared, context):
        """Publish only through the coordinator's original first-dispatch grant."""
        self._validate(prepared)
        return (self._wrap(self.native.commit(prepared['native'], context), context)
                if self.native is not None else self.inspect(prepared, context))

    def abort(self, prepared, context):
        """Close the same target's owned resources without undoing publication."""
        self.close()

    def close(self):
        """Close actual native and historical inspection owners, retaining failures."""
        errors = []
        sinks = ([self.native] if self.native is not None else []) + self._inspection_sinks[:]
        for sink in sinks:
            try:
                sink.close()
            except BaseException as error:
                errors.append(error)
            else:
                if any(held is sink for held in self._inspection_sinks):
                    self._inspection_sinks.remove(sink)
        if errors:
            for error in errors[1:]:
                errors[0].add_note('Another original material close is still pending: ' + str(error))
            raise errors[0]


def selected_material_rows(batch, *, sink, partition):
    """Project original typed records without converting them through Arrow."""
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.contracts.record_codec import metadata_bytes
    if sink.native is None:
        return
    bounds, store = sink.bounds, sink.store
    forest = RecordBlocks(store, bounds, partition, check_stop=sink.scope.context.check_stop)
    members = batch.get('selected')
    # Already authenticated by GraphWriteBatches._check_batch/_verify_members.
    selected = None if members is None else frozenset(members)
    control = metadata_bytes(batch) + (0 if selected is None else 128 + 64 * len(selected))
    def codec_call(function, *args, retained_input=0, **kwargs):
        return function(*args, retained=control + retained_input + sink.native.retained_preparation_bytes, **kwargs)
    records = forest.records([dict(data_ref=batch['data_ref'])], codec_call=codec_call)
    count = 0
    try:
        for index, (row, _size, charge, held) in enumerate(records):
            count += 1
            if selected is None or index in selected:
                sink.native.retained_input = control + charge + held
                yield row
            del row
        if count != batch['rows']:
            raise DataflowError('CORRUPT_ARTIFACT', 'Material input changed its original fixed row count')
    finally:
        records.close()
        forest.close()
        sink.native.retained_input = 0
