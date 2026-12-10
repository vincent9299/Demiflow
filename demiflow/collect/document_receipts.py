"""Read original document business receipts through trusted material dependencies."""
from dataclasses import asdict, replace

from demiflow.execution.contracts.dataflow import thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import (
    admit_row_copies, admit_workspace, json_encoding_shape, metadata_bytes,
)
from demiflow.execution.contracts.write_material import material_reference
from demiflow.execution.storage.record_leaf import read_record_leaf
from .document_library_target import receipt_shape_bound, validate_document_receipt


class ReadDocumentReceipt:
    """Ordinary map callback resolving one selected original publication receipt.

    ``column`` contains WriteOp's confirmed material/ordinal; ``output`` receives
    its original business value. Unselected/missing references leave the row
    unchanged. The trusted current-row dependency supplies storage authority;
    copying a reference dictionary into another Dataset does not grant access.
    Cross-run reads require explicit run_ref and its exact original WriteOp ACK.
    Each read authenticates the finite original leaf, with no unbounded cache.
    """
    def __init__(self, *, column, output, max_receipt_bytes=64*1024, run_ref=None):
        if any(type(value) is not str or not value for value in (column, output)):
            raise ValueError('Receipt column and output must be nonempty names')
        receipt_shape_bound(max_receipt_bytes)
        if run_ref is not None:
            from pathlib import Path
            from demiflow.execution.contracts.recovery_contract import RunRef, identifier
            if (type(run_ref) is not RunRef or type(run_ref.directory) is not str
                    or len(run_ref.directory) > 4096 or not Path(run_ref.directory).is_absolute()
                    or '..' in Path(run_ref.directory).parts):
                raise ValueError('Receipt run_ref must select an absolute original run directory')
            identifier(run_ref.run_id)
        self.run_ref = run_ref
        self.column, self.output, self.max_receipt_bytes = column, output, max_receipt_bytes
        self._binding = None

    def recovery_identity(self):
        """Only passive columns and the sealed receipt ceiling enter program identity."""
        return dict(column=self.column, output=self.output, max_receipt_bytes=self.max_receipt_bytes,
                    run_ref=None if self.run_ref is None else asdict(self.run_ref))

    def bind_materials(self, *, store, bounds, run_id, check_stop):
        """Install current admitted work services, without a second reader owner."""
        self._binding = store, bounds, run_id, check_stop

    def snapshot_state(self):
        """There is no cursor, business effect or retained cache between rows."""
        return {}

    def restore_state(self, state):
        """A new work rebinds services; old runtime objects are never restored."""
        if type(state) is not dict or state:
            raise DataflowError('CORRUPT_ARTIFACT', 'Receipt reader has no mutable semantic state')

    def __call__(self, row):
        from demiflow.execution.worker.row_scope import current_row_scope
        reference = row.get(self.column)
        if reference is None:
            return row
        if self._binding is None:
            raise DataflowError('FENCED', 'Receipt reader has no admitted work binding')
        store, bounds, run_id, check_stop = self._binding
        ref = material_reference(reference, row=True)
        scope = current_row_scope()
        if self.run_ref is not None:
            from time import monotonic
            from demiflow.execution.journal.run_reader import read_confirmed_write_material
            from demiflow.execution.storage.objects import readonly_run_store
            retained = json_encoding_shape(row)[0]
            check_stop()
            read_confirmed_write_material(self.run_ref, reference,
                max_bytes=min(1024**2, bounds.max_control_bytes),
                memory_admission=lambda amount: admit_workspace(amount, bounds, retained=retained),
                deadline=monotonic() + bounds.timeout_ms / 1000)
            original = readonly_run_store(self.run_ref.directory, store_id=ref.store_id, bounds=bounds)
            try:
                return self._read(row, reference, ref, original, bounds, check_stop)
            finally:
                original.close()
        if reference['run_id'] != run_id or scope is None or ref not in scope.material_refs:
            raise DataflowError('FENCED', 'Receipt reference lacks its original trusted material dependency')
        return self._read(row, reference, ref, store, bounds, check_stop)

    def _read(self, row, reference, ref, store, bounds, check_stop):
        shape = receipt_shape_bound(self.max_receipt_bytes)
        bounds = replace(bounds, max_row_bytes=min(bounds.max_row_bytes, shape['payload_bytes']))
        retained = json_encoding_shape(row)[0] + shape['resident_bytes']
        selected_materials = ()
        records = read_record_leaf(store, bounds, ref, rows=reference['rows'], origin=reference['origin'],
                                   check_stop=check_stop, retained=retained,
                                   retained_extra=lambda: metadata_bytes(selected_materials))
        result = None
        try:
            for index, record in enumerate(records):
                admit_row_copies(record.inline, bounds, resident_bytes=bounds.max_resident_bytes,
                                 retained=retained + metadata_bytes(selected_materials))
                value = thaw_record_value(record.inline)
                validate_document_receipt(value, self.max_receipt_bytes)
                if index == reference['index']:
                    result = value
                    selected_materials = record.material_refs
                del value, record
        finally:
            records.close()
        if result is None:
            raise DataflowError('CORRUPT_ARTIFACT', 'Receipt material lost its selected original ordinal')
        # The selected value and its original typed dependencies become usable
        # only after the entire leaf, including later members, authenticated.
        # Business fields and unselected receipts never create dependencies.
        from demiflow.execution.operator_bindings.material_result import add_material
        for material in selected_materials:
            add_material(material)
        return {**row, self.output: result}
