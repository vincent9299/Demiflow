"""Immutable in-memory forest capture; writing remains with the original store.

The caller serializes capture with business mutation and charges the retained
capture until its actual saver has finished. This object is neither a durable
checkpoint nor a new material pin. Original capture/journal ownership must keep
its referenced objects alive while the saver uses them.
"""
from dataclasses import dataclass, asdict, field

from demiflow.execution.contracts.dataflow import ArtifactRef, BlockPartition
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
from .segments import RecordBlocks, record_tail_storage_bound

_CAPTURE_FOREST_BYTES = 1024
_CAPTURE_ROOT_BYTES = 2048
_CAPTURE_BASE_BYTES = 512


@dataclass(frozen=True)
class FrozenForest:
    tag: BlockPartition | None
    # Immutable leaves: original ref, rows, bytes, height.
    roots: tuple[tuple[ArtifactRef, int, int, int], ...]
    rows: int
    size: int
    sealed: ArtifactRef | None


@dataclass(frozen=True)
class FrozenTail:
    tag: BlockPartition | None
    rows: int
    size: int
    materials: bool
    prefix: object  # Original charged scratch; no copied body or business cursor.


@dataclass(frozen=True)
class FrozenRecordBlocks:
    partition_id: str
    partitioned: bool
    budget: tuple | None
    columns: tuple[str, ...] | None
    layouts: tuple[tuple[str, int], ...]
    forests: tuple[FrozenForest, ...]
    rows: int
    size: int
    retained_bytes: int
    tail: FrozenTail | None = None
    native: tuple = ()  # Original immutable batch holders, each with its own close.
    kernel_scope: object = None  # Attribution only; saver still needs original capture authority.
    _native_revision: int = field(default=0, init=False, compare=False, repr=False)
    _native_wakeup: object = field(default=None, init=False, compare=False, repr=False)
    _native_account: object = field(default=None, init=False, compare=False, repr=False)
    _native_bounds: object = field(default=None, init=False, compare=False, repr=False)

    def __post_init__(self):
        for hold in self.native:
            hold.changed = self._native_changed
        object.__setattr__(self, '_native_revision', int(bool(self.native)))

    def _native_changed(self, hold):
        object.__setattr__(self, '_native_revision', self._native_revision + 1)
        if self._native_account is not None:
            self._native_account(self, self.native_holdings(bounds=self._native_bounds))
        if self._native_wakeup is not None:
            self._native_wakeup()

    def bind_native_wakeup(self, wakeup):
        """Use the existing instance wakeup after capture ownership changes."""
        if wakeup is not None and not callable(wakeup):
            raise DataflowError('INVALID_CONTRACT', 'Native wakeup must be callable')
        object.__setattr__(self, '_native_wakeup', wakeup)

    def bind_native_accounting(self, account, *, bounds):
        """Admit this capture's snapshot in its caller's original physical meter."""
        if not callable(account):
            raise DataflowError('INVALID_CONTRACT', 'Native account requires its original callback')
        account(self, self.native_holdings(bounds=bounds))
        object.__setattr__(self, '_native_account', account)
        object.__setattr__(self, '_native_bounds', bounds)

    def native_holdings(self, *, bounds):
        """Pin this capture's actual live native parents at a monotonic revision.

        A close during an active borrow retains that hold until the reader
        exits. The caller charges and drops this short snapshot in its original
        frame; captured bytes are never treated as a new storage authority.
        """
        from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot, native_buffer_holding_facts
        admit_workspace(self.retained_bytes + 512 + 256 * len(self.native), bounds)
        values = []
        for hold in self.native:
            with hold.state.lock:
                if hold.live and hold.state.batch is not None:
                    values.append((hold.hold_id, native_buffer_holding_facts(hold.state.batch, bounds=bounds)))
        return NativeHoldingSnapshot(self._native_revision, tuple(values))

    def close(self):
        failure = None
        try:
            if self.tail is not None:
                self.tail.prefix.close()
        except BaseException as exc:
            failure = exc
        for hold in self.native:
            try:
                hold.close()
            except BaseException as exc:
                if failure is None:
                    failure = exc
        if self._native_account is not None:
            try:
                self._native_account(self, self.native_holdings(bounds=self._native_bounds))
            except BaseException as exc:
                if failure is None:
                    failure = exc
        if failure is not None:
            raise failure


def forest_seal_storage_bound(*, bounds):
    """Maximum new SegmentForest index bytes from one accepted frozen capture.

    Capture charges 1024 per forest and 2048 per original root, plus its
    metadata. Sealing writes at most one index per forest. The one captured
    scratch tail may additionally merge through the original binary roots.
    Use the actual index JSON grammar and the closed ref field limits;
    unknown Unicode key/media values use JSON's longest six-byte escape.
    """
    import json
    from .segments import SCHEMA
    forests = min(bounds.max_partitions, max(0, (bounds.max_state_bytes - _CAPTURE_BASE_BYTES) // _CAPTURE_FOREST_BYTES))
    roots = min(forests * (bounds.max_depth + 1), max(0, (bounds.max_state_bytes - _CAPTURE_BASE_BYTES - _CAPTURE_FOREST_BYTES) // _CAPTURE_ROOT_BYTES))
    largest = (1 << 63) - 1
    entry = dict(ref=dict(digest='f' * 64, size_bytes=largest, store_id='s' * 128,
        key='\uffff' * 1024, media_type='\uffff' * 256), rows=largest, bytes=largest, height=largest)
    header = dict(schema=SCHEMA, height=largest, rows=largest, bytes=largest, children=[])
    encoded = lambda value: len(json.dumps(value, sort_keys=True, separators=(',', ':')).encode())
    seals = min(forests * bounds.max_control_bytes,
                forests * encoded(header) + roots * (encoded(entry) + 1))
    merges = min(bounds.max_depth + 1, roots)
    return seals + merges * min(bounds.max_control_bytes, encoded(header) + 2 * (encoded(entry) + 1))


def capture_record_blocks(blocks, *, bounds, capture_limit=None):
    """Freeze sealed roots and one bounded complete scratch prefix without I/O."""
    if not isinstance(blocks, RecordBlocks) or blocks.bounds != bounds:
        raise DataflowError('INVALID_CONTRACT', 'Block capture requires its original bounds and owner')
    if blocks._pending_resident or blocks._tail_appended or blocks._append_failed:
        raise DataflowError('CAPACITY_PENDING', 'Block capture awaits its current append boundary')
    if (bool(blocks._tail) != bool(blocks._tail_rows) or bool(blocks._tail_rows) != bool(blocks._tail_bytes)
            or blocks._tail_bytes > record_tail_storage_bound(bounds=bounds)):
        raise DataflowError('INVALID_CONTRACT', 'Block tail differs from its ordinary complete extent')
    if len(blocks.blocks) > bounds.max_partitions:
        raise DataflowError('BUDGET_EXCEEDED', 'Captured block count exceeds its original bound')
    if blocks.columns is not None and any(type(name) is not str for name in blocks.columns):
        raise DataflowError('INVALID_CONTRACT', 'Captured columns must be original string names')
    # Admit the copy before allocating its trees. The conservative per-entry
    # allowance includes new dataclasses, tuples and original typed ref values.
    roots = sum(len(forest.roots) for _, forest in blocks.blocks.values())
    if any(len(forest.roots) > bounds.max_depth + 1 for _, forest in blocks.blocks.values()):
        raise DataflowError('BUDGET_EXCEEDED', 'Captured forest exceeds its original depth bound')
    retained = (metadata_bytes([blocks.columns, tuple(blocks._layouts)])
                + _CAPTURE_FOREST_BYTES * len(blocks.blocks) + _CAPTURE_ROOT_BYTES * roots + _CAPTURE_BASE_BYTES
                + (512 if blocks._tail is not None else 0)
                + sum(hold.state.retained + 128 for hold in blocks._native_pending))
    if retained > bounds.max_state_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Block capture exceeds its original state window')
    if capture_limit is not None:
        if type(capture_limit) is not int or not 0 < capture_limit <= bounds.max_state_bytes:
            raise DataflowError('INVALID_CONTRACT', 'Capture subwindow exceeds its original state limit')
        if retained > capture_limit:
            raise DataflowError('CAPACITY_PENDING', 'Block capture exceeds its optional retained subwindow')
    blocks._index_call(admit_workspace, retained, bounds)
    forests = tuple(FrozenForest(tag,
        tuple((ArtifactRef(**entry['ref']), entry['rows'], entry['bytes'], entry['height'])
              for entry in forest.roots), forest.rows, forest.bytes, forest._sealed)
        for tag, forest in blocks.blocks.values())
    if (sum(f.rows for f in forests) + blocks._tail_rows + sum(h.state.rows for h in blocks._native_pending) != blocks.rows
            or sum(f.size for f in forests) + blocks._tail_bytes + sum(h.state.size for h in blocks._native_pending) != blocks.bytes):
        raise DataflowError('INVALID_CONTRACT', 'Captured forest totals differ from their original blocks')
    tail = None
    if blocks._tail is not None:
        tag = blocks.blocks[blocks._tail_key][0]
        tail = FrozenTail(tag, blocks._tail_rows, blocks._tail_bytes, blocks._tail_materials,
                          blocks._tail.retain_prefix(blocks._tail_bytes))
    native = []
    try:
        for hold in blocks._native_pending:
            native.append(hold.fork())
        result = FrozenRecordBlocks(blocks.partition_id, blocks.partitioned,
            None if blocks._capture_budget is None else tuple(sorted(blocks._capture_budget.items())),
            None if blocks.columns is None else tuple(blocks.columns), tuple(sorted(blocks._layouts)),
            forests, blocks.rows, blocks.bytes, retained, tail, tuple(native),
            getattr(blocks.store, '_kernel_scope', None))
        if blocks._native_account is not None:
            result.bind_native_accounting(blocks._native_account, bounds=bounds)
        result.bind_native_wakeup(blocks._native_wakeup)
        return result
    except BaseException:
        for hold in native:
            hold.close()
        if tail is not None:
            tail.prefix.close()
        raise



def restore_record_blocks(capture, *, services, frame_call, blocks_type):
    """Create an independent saver using an explicit original blocks class.

    ``blocks_type`` is RecordBlocks or a trusted services-based subclass such
    as 12's TerminalBlocks. No live runner, reader or mutable forest is read.
    The supplied services are the original registered capture's store view.
    """
    if type(capture) is not FrozenRecordBlocks or not issubclass(blocks_type, RecordBlocks):
        raise DataflowError('INVALID_CONTRACT', 'Block restore requires a frozen capture and explicit blocks type')
    budget = None if capture.budget is None else dict(capture.budget)
    if blocks_type is RecordBlocks:
        result = blocks_type(services.store, services.bounds, capture.partition_id,
            assignment=getattr(services, 'assignment', None), check_stop=getattr(services, 'check_stop', None),
            partitioned=capture.partitioned, budget=budget, frame_call=frame_call)
    else:
        result = blocks_type(services, capture.partition_id, partitioned=capture.partitioned,
                            budget=budget, frame_call=frame_call)
    try:
        if capture._native_account is not None:
            result.bind_native_accounting(capture._native_account, bounds=services.bounds)
        result.bind_native_wakeup(capture._native_wakeup)
        if capture.kernel_scope is not None:
            result.store = result.store.for_kernel_spill(capture.kernel_scope, bounds=services.bounds)
        for source in capture.forests:
            key = result._block(source.tag)
            forest = result.blocks[key][1]
            forest.roots = [dict(ref=asdict(ref), rows=rows, bytes=size, height=height)
                            for ref, rows, size, height in source.roots]
            forest.rows, forest.bytes, forest._sealed = source.rows, source.size, source.sealed
        result._layouts = set(capture.layouts)
        result.retain_columns(capture.columns)
        result._metadata_revision += 1
        result.rows, result.bytes = capture.rows, capture.size
        result._check_workspace(sum(h.state.retained for h in capture.native))
        for hold in capture.native:
            borrowed = hold.fork()
            try:
                result._admit_native_hold(borrowed)
            except BaseException:
                borrowed.close()
                raise
            borrowed.changed = result._native_changed
            result._native_pending.append(borrowed)
            result._native_changed(borrowed)
        result._metadata_revision += 1
        result._admit_metadata()
        if capture.tail is not None:
            tail = capture.tail
            result._tail_key = result._block(tail.tag)
            result._tail = tail.prefix.fork()
            result._tail_rows, result._tail_bytes = tail.rows, tail.size
            result._tail_materials = tail.materials
        return result
    except BaseException:
        result.close()
        raise
