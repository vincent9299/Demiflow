"""Actual native Record roots in a suspended original business stack.

The existing physical index owns the parent/layout union. These holders own
only the original Python roots and their non-native descriptors; no second
input queue, IO permission or grant is created.
"""
from ..kernels.concurrent_calls import _CallHoldings
from ..kernels.operator import _SpoolHolding


class SuspendedRecords:
    def _init_record_roots(self, runner):
        workspace = getattr(runner.e, '_frame_workspace', None)
        self._record_holds = _CallHoldings(runner.bounds, runner.bounds.max_resident_bytes, workspace)
        self._record_values = {}
        self._record_sizes = {}

    def _set_records(self, name, value, *, many=False):
        records = tuple(value or ()) if many else (() if value is None else (value,))
        # These are returned outputs or already owned input Records. Even a
        # producer bound violation must preserve its actual roots for cleanup.
        self._record_values[name] = value
        try:
            self._record_holds.replace(name, records, actual_output=True)
        finally:
            if records:
                size = _SpoolHolding(self._record_holds.bounds)
                for record in records:
                    _, update = size.prepare(record)
                    size.commit(update, account=False)
                self._record_sizes[name] = size.size + 256 - (
                    size.block_bytes + size.backing_bytes
                    if self._record_holds.index.native_workspace is not None else 0)
            else:
                self._record_sizes.pop(name, None)

    @property
    def held_record_bytes(self):
        return self._record_holds.physical_size

    @property
    def record(self):
        return self._record_values.get('record')

    @record.setter
    def record(self, value):
        self._set_records('record', value)

    @property
    def record_bytes(self):
        return self._record_sizes.get('record', 0)

    @property
    def output(self):
        return self._record_values.get('output')

    @output.setter
    def output(self, value):
        self._set_records('output', value)

    @property
    def inputs(self):
        return self._record_values.get('inputs')

    @inputs.setter
    def inputs(self, value):
        self._set_records('inputs', value, many=True)

    @property
    def native_records(self):
        return self._record_values.get('native_records', ())

    @native_records.setter
    def native_records(self, value):
        self._set_records('native_records', value, many=True)


class SuspendedNative:
    """Original Arrow arrays/batches which have no Record descriptors yet."""
    def __init__(self, runner):
        self.bounds = runner.bounds
        self.workspace = getattr(runner.e, '_frame_workspace', None)
        self.values = {}
        self.revision = 0

    @property
    def retained_bytes(self):
        return (0 if self.workspace is not None else
                sum(facts.body_charge + facts.layout_bytes for facts in self.values.values()))

    def replace(self, values):
        from ..contracts.buffer_layout import NativeHoldingSnapshot, native_buffer_holding_facts
        from ..contracts.dataflow_errors import DataflowError
        incoming = {id(value): native_buffer_holding_facts(value, bounds=self.bounds) for value in values}
        exceeded = False
        if incoming and self.workspace is not None:
            self.revision += 1
            exceeded = self.workspace.account_native(self, NativeHoldingSnapshot(self.revision,
                tuple((str(key), facts) for key, facts in (self.values | incoming).items()), non_native_retained_bytes=0),
                bounds=self.bounds, actual=True)
        self.values = incoming
        if self.workspace is not None:
            self.revision += 1
            self.workspace.account_native(self, NativeHoldingSnapshot(self.revision,
                tuple((str(key), facts) for key, facts in self.values.items()), non_native_retained_bytes=0),
                bounds=self.bounds, actual=True)
        if exceeded:
            raise DataflowError('BUDGET_EXCEEDED', 'Actual suspended native output exceeds original physical window')

    def close(self):
        if self.values or self.revision:
            self.replace(())

    def __del__(self):
        # Failed construction may survive in an exception frame. The facts
        # pin these values until that owner actually disappears.
        if not getattr(self, 'revision', 0):
            return
        try:
            self.close()
        except BaseException:
            pass
