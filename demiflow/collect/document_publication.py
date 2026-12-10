"""Document business publication inside the existing commit coordinator."""
from dataclasses import asdict
import os

from demiflow.data.datasink import Datasink
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import (
    RecoveryContractError, UnresolvedCommit, document, identity, validate_receipt,
)
from demiflow.execution.contracts.record_codec import (
    admit_row_copies, admit_workspace, json_encoding_shape, metadata_bytes, row_bytes,
)
from demiflow.execution.storage.record_leaf import ReservedRecordLeaf, read_record_leaf
from .document_library_target import (
    DocumentLibraryTarget, external_content_declarations, publish_document_batch,
    receipt_shape_bound, validate_document_receipt,
)
from .documents import DocumentError

PREPARED_SCHEMA = 'demiflow.document-publication.v1'
from demiflow.execution.contracts.write_material import MATERIAL_SCHEMA, material_reference


class DocumentPublicationSink(Datasink):
    """One approved original batch, with no external commit lookup.

    The caller owns the existing publication grant, original selected row
    count and scope. Preparation is serial. The original SQLite transaction
    publishes business receipts; existing Record frames preserve their exact
    order. Only the coordinator may reuse a recorded receipt. A missing one
    never authorizes another publication, including after a successful effect.
    """
    def __init__(self, target, action, store, bounds, *, sink_id, rows, retained_input=0):
        if (type(target) is not DocumentLibraryTarget or type(rows) is not int
                or not 0 < rows <= target.batch_rows or type(retained_input) is not int
                or retained_input < 0):
            raise DataflowError('INVALID_CONTRACT', 'Document publication requires original selected members')
        self.target, self.action, self.store, self.bounds = target, action, store, bounds
        self.sink_id, self.rows, self.retained_input = sink_id, rows, retained_input
        self.run = action.context
        # Original persisted JSON normalizes tuples (notably previous_scope)
        # to arrays. Keep exactly that declared shape for first-dispatch and
        # cold verification; object identity is not publication authority.
        admit_workspace(2 * json_encoding_shape(action.declaration)[0], bounds, retained=retained_input)
        self._scope = thaw_json(action.declaration)
        self._control_bytes = (json_encoding_shape(self._scope)[0]
                               + json_encoding_shape(target.recovery_identity())[0] + 8192)
        self._items = None
        self._prepared = self._receipt = self._context = None
        self._receipt_leaf = None
        self._pins = {}
        self._dispatched = False
        self._content_store = self._external_content = None

    def bind_external_content(self, bind):
        """Bind publication authority before preparation, leaving history reads cold.

        The common publication adapter supplies ``bind(store)`` from its
        original action, parent, occurrence and target. It returns the storage
        module's narrow ``make_reference(ObjectRef, size)`` callback. The domain
        adapter constructs only its exact declared content provider here; this
        method neither obtains a write grant nor mutates a business index.
        """
        from demiflow.objects import LocalObjectStore
        if self._context is not None or self._external_content is not None or not callable(bind):
            raise DataflowError('FENCED', 'Document content binding is outside original preparation')
        declaration, = external_content_declarations(self.target.recovery_identity())
        content_store = LocalObjectStore(self.target.library.object_directory)
        if content_store.recovery_identity() != declaration['store_identity']:
            raise DataflowError('FENCED', 'Document content provider changed its sealed directory')
        extra = json_encoding_shape(content_store.recovery_identity())[0]
        self._admit(extra)
        make_reference = bind(content_store)
        if not callable(make_reference):
            raise DataflowError('INVALID_CONTRACT', 'Document content binding has no original material maker')
        self._control_bytes += extra
        self._content_store, self._external_content = content_store, make_reference

    def _receipt_materials(self, receipt, *, retained):
        """Verify only the domain's two successful content references, then bind them."""
        from demiflow.objects import ObjectRef, _local_object_reader, inspect_local_content
        validate_document_receipt(receipt, self.target.max_receipt_bytes)
        if receipt['status'] != 'ok':
            return ()
        if self._external_content is None:
            raise DataflowError('FENCED', 'Document content has no original publication binding')
        materials = ()
        for key, maximum in (('document_ref', self.target.max_document_bytes),
                             ('raw_ref', self.target.max_bytes)):
            self.run.check_stop()
            self._admit(retained + metadata_bytes(materials) + 65536)
            reference = ObjectRef(**receipt[key])
            # Observe the exact regular-file extent under the original root;
            # the full original inspector authenticates hash/version next.
            # Neither an arbitrary receipt URI nor this size authorizes access.
            with self.store.file_slots(5):
                with _local_object_reader(reference.uri, root=self._content_store.directory,
                                          max_bytes=maximum) as stream:
                    size = os.fstat(stream.fileno()).st_size
                inspect_local_content(self._content_store, reference, expected_size=size,
                                      check_stop=self.run.check_stop)
            material = self._external_content(reference, size)
            if material not in materials:
                materials = (*materials, material)
            self._admit(retained + metadata_bytes(materials))
        return materials

    @property
    def retained_preparation_bytes(self):
        """Actual retained preparation in the same phase grant, without allocation."""
        return 0 if self._items is None else json_encoding_shape(self._items)[0]

    def _admit(self, amount):
        # This is only a check of the original phase grant, never a reservation
        # or a request for a new authority/amount.
        admit_workspace(amount, self.bounds, retained=self.retained_input + self._control_bytes)

    def _identity(self, context):
        return dict(schema=PREPARED_SCHEMA, run_id=context.run_id,
                    action_id=context.action_id, commit_id=context.commit_id,
                    sink_id=self.sink_id, rows=self.rows,
                    target=self.target.recovery_identity(), scope=self._scope)

    def _pin(self, ref, context, kind):
        owner = identity([context.run_id, context.action_id, context.commit_id, self.sink_id, kind])
        self.store.retain(ref, owner=owner)
        self._pins[kind] = ref, owner

    def prepare(self, rows, context):
        """Stage original document objects and typed prepared rows before publication."""
        if self._context is not None:
            raise RecoveryContractError('Document publication already owns its original input')
        if self._external_content is None:
            raise DataflowError('FENCED', 'Document preparation requires its original content binding')
        self._context = context
        prepared, retained, payload = [], 64, 0
        self._items = prepared
        iterator = iter(rows)
        try:
            for row in iterator:
                self.run.check_stop()
                if len(prepared) >= self.rows:
                    raise RecoveryContractError('Document input exceeded original selected membership')
                if type(row) is not dict:
                    raise DataflowError('INVALID_CONTRACT', 'Document publication input must be a row mapping')
                row_memory = json_encoding_shape(row)[0]
                self._admit(retained + row_memory)
                try:
                    item = self.target.library.prepare(row[self.target.request],
                        max_bytes=self.target.max_bytes, max_document_bytes=self.target.max_document_bytes,
                        memory_admission=lambda amount: self._admit(retained + row_memory + amount))
                except (DocumentError, KeyError) as error:
                    item = dict(kind='failure', receipt=dict(status='invalid_document',
                                reason=str(error), attempts=[]))
                validate_document_receipt(item['receipt'], self.target.max_receipt_bytes)
                native = admit_row_copies(item, self.bounds, resident_bytes=self.bounds.max_resident_bytes,
                    retained=self.retained_input + self._control_bytes + retained + row_memory)
                payload = max(payload, row_bytes(item, max_bytes=self.bounds.max_row_bytes))
                prepared.append(item)
                retained += native + 8
                del row
            if len(prepared) != self.rows:
                raise RecoveryContractError('Document input lost original selected membership')
        finally:
            close = getattr(iterator, 'close', None)
            if close is not None:
                close()
        self._items = prepared
        from demiflow.execution.storage.record_leaf import record_leaf_metadata_bound
        # Prepared receipts already fix both original content references. The
        # publication result preserves them; each leaf append enforces this
        # ceiling before writing. No generic control-sized row is allocated.
        shape = receipt_shape_bound(self.target.max_receipt_bytes)
        leaf_metadata = 0
        for item in prepared:
            refs = self._receipt_materials(item['receipt'], retained=retained)
            leaf_metadata = max(leaf_metadata, record_leaf_metadata_bound(
                origin=context.commit_id, rows=self.rows,
                payload_bytes=max(payload, shape['payload_bytes']), material_refs=refs, bounds=self.bounds))
            del refs
        with ReservedRecordLeaf(self.store, self.bounds, rows=self.rows, payload_bytes=payload,
                                origin=context.commit_id, retained=self.retained_input + self._control_bytes + retained,
                                metadata_limit=leaf_metadata) as leaf:
            for item in prepared:
                leaf.append(item, material_refs=self._receipt_materials(item['receipt'], retained=retained))
            prepared_ref = leaf.seal()
            self._pin(prepared_ref, context, 'prepared')
        descriptor = dict(self._identity(context), prepared_ref=asdict(prepared_ref))
        document(descriptor, self.bounds.max_control_bytes)
        # The entire future receipt frame extent is admitted before the first
        # external publication. The same inode will be promoted, without a copy.
        shape = receipt_shape_bound(self.target.max_receipt_bytes)
        receipt_leaf = ReservedRecordLeaf(self.store, self.bounds, rows=self.rows,
            payload_bytes=shape['payload_bytes'], origin=context.commit_id,
            retained=self.retained_input + self._control_bytes + retained, metadata_limit=leaf_metadata)
        receipt_leaf.__enter__()
        self._receipt_leaf, self._prepared = receipt_leaf, descriptor
        return descriptor

    def commit(self, prepared, context):
        """Dispatch once and preserve actual transaction results under the original owner."""
        if (self._dispatched or self._items is None or self._receipt_leaf is None
                or prepared != self._prepared or context != self._context):
            raise UnresolvedCommit('Document publisher has no original first-dispatch input')
        shape = receipt_shape_bound(self.target.max_receipt_bytes)
        self._admit(json_encoding_shape(self._items)[0] + self.rows * shape['resident_bytes']
                    + shape['codec_workspace'])
        self._dispatched = True  # Failure cannot recreate this qualification.
        receipts = publish_document_batch(self.target, self._items,
                                          check_stop=self.run.check_stop, admit=self._admit)
        retained = json_encoding_shape(self._items)[0] + json_encoding_shape(receipts)[0]
        self._admit(retained)
        self._receipt_leaf.retained = self.retained_input + self._control_bytes + retained
        for receipt in receipts:
            self.run.check_stop()
            self._receipt_leaf.append(receipt,
                material_refs=self._receipt_materials(receipt, retained=retained))
        material = self._receipt_leaf.seal()
        # Until the original reliable receipt is saved this owner survives
        # close/UNKNOWN. GC cannot interpret a returned value as an ACK.
        self._pin(material, context, 'receipt')
        result = dict(commit_id=context.commit_id, sink_id=self.sink_id, status='committed',
                      data=dict(schema=MATERIAL_SCHEMA, material_ref=asdict(material),
                                rows=self.rows, origin=context.commit_id, run_id=context.run_id,
                                action_id=context.action_id, sink_id=self.sink_id))
        validate_receipt(result, context, self.sink_id)
        self._receipt = result
        return result

    def inspect(self, prepared, context):
        """Reject external uncertainty; document identity is not commit identity."""
        raise UnresolvedCommit('Document publication has no external commit lookup')

    def inspect_recorded(self, prepared, context, receipt):
        """Authenticate original typed material without repeating any domain effect."""
        if (type(prepared) is not dict or set(prepared) != set(self._identity(context)) | {'prepared_ref'}
                or {key: value for key, value in prepared.items() if key != 'prepared_ref'} != self._identity(context)):
            raise RecoveryContractError('Document prepared scope differs from its original declaration')
        validate_receipt(receipt, context, self.sink_id)
        data = receipt['data']
        material_reference(data)
        if (data['rows'] != self.rows or data['origin'] != context.commit_id or data['run_id'] != context.run_id
                or data['action_id'] != context.action_id or data['sink_id'] != self.sink_id):
            raise RecoveryContractError('Document receipt material differs from its original scope')
        for key, reference in (('prepared', prepared['prepared_ref']), ('receipt', data['material_ref'])):
            ref = ArtifactRef(**reference)
            stream = read_record_leaf(self.store, self.bounds, ref, rows=self.rows, origin=context.commit_id,
                                      check_stop=self.run.check_stop, retained=self.retained_input + self._control_bytes)
            try:
                for record in stream:
                    admit_row_copies(record.inline, self.bounds, resident_bytes=self.bounds.max_resident_bytes,
                                     retained=self.retained_input + self._control_bytes)
                    value = thaw_record_value(record.inline)
                    validate_document_receipt(value['receipt'] if key == 'prepared' else value,
                                              self.target.max_receipt_bytes)
            finally:
                stream.close()
        return receipt

    def abort(self, prepared, context):
        """Close local staging; never undo or retry an uncertain business effect."""
        self.close()

    def close(self):
        """Release physical staging and transfer pins only to exact durable facts."""
        leaf, self._receipt_leaf = self._receipt_leaf, None
        try:
            if leaf is not None:
                leaf.__exit__(None, None, None)
        finally:
            self._items = None
        if self._context is None or not self._pins:
            return
        fact = self.run.journal.execution_commit(self._context.commit_id)
        prepared = (fact.get('prepared') or {}).get('sinks', {}).get(self.sink_id) if fact else None
        recorded = fact.get('receipts', {}).get(self.sink_id) if fact else None
        # The common batch wrapper stores these exact descriptors as `native`.
        if type(prepared) is dict and prepared.get('native') is not None:
            prepared = prepared['native']
        if type(recorded) is dict and type(recorded.get('data')) is dict and 'native' in recorded['data']:
            recorded = recorded['data']['native']
        for kind, proved in (('prepared', not self._dispatched or self._prepared is not None and prepared == self._prepared),
                             ('receipt', self._receipt is not None and recorded == self._receipt)):
            if proved and kind in self._pins:
                ref, owner = self._pins[kind]
                self.store.release(ref, owner=owner)
                del self._pins[kind]
