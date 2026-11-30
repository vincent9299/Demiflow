"""Key selection semantics on fixed typed batches; no source or worker ownership."""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.relational_region import KEY_SET_WINDOW

# Conservative workspace for Arrow's membership hash, one probe's masks and
# position arrays, and the Python/Arrow metadata held per projected batch.
_HASH_BYTES_PER_ENTRY = 64
_PROBE_BYTES_PER_ROW = 64
_CHUNK_OVERHEAD_BYTES = 1024
_UINT64_LIMIT = 1 << 64


def _key_width(dtype):
    import pyarrow as pa
    return dtype.bit_width // 8 if isinstance(dtype, pa.DataType) and pa.types.is_integer(dtype) else None


def _valid_window(value):
    return type(value) is int and value > 0


def _workspace_bytes(key_bytes, *, right_rows, batch_rows, chunk_count, width):
    # During concat the original right keys and the combined build array may
    # coexist. Include a validity byte per value in the combined build bound.
    return (key_bytes + right_rows * (width + 1 + _HASH_BYTES_PER_ENTRY)
            + batch_rows * _PROBE_BYTES_PER_ROW + chunk_count * _CHUNK_OVERHEAD_BYTES)


def _buffers(*arrays):
    for array in arrays:
        for buffer in array.buffers():
            if buffer is not None:
                while buffer.parent is not None:
                    buffer = buffer.parent
                yield buffer.address, buffer.size


class BatchKeySelection:
    """Own only projected equality keys and their selection, never the right or left payloads."""
    @classmethod
    def admits(cls, left, right, *, max_resident_bytes=KEY_SET_WINDOW, sql=False):
        width = _key_width(left.dtype)
        if left.dtype != right.dtype or width is None or not _valid_window(max_resident_bytes):
            return False
        # The existing worker may still serve a sealed SQL-stage plan until its
        # planner and worker call sites move to the native selector.
        if sql:
            from demiflow.execution.contracts.relational_region import SQL_CHILD_RSS, selection_wire_bytes
            window = selection_wire_bytes(SQL_CHILD_RSS)
            return (max(left.count, right.count) <= window // 8
                    and (left.count + right.count) * 26 + 4096
                        + _CHUNK_OVERHEAD_BYTES * (left.chunk_bound + right.chunk_bound) <= window)

        for scan in (left, right):
            if (type(scan.count) is not int or scan.count < 0
                    or not _valid_window(scan.batch_rows)
                    or type(scan.chunk_bound) is not int or scan.chunk_bound < 0
                    or scan.chunk_bound * scan.batch_rows < scan.count):
                return False
        # Projected key values and validity on each side, plus the left's
        # original uint64 row IDs and their validity. Actual retained parent
        # buffers are checked separately when each scan produces a batch.
        key_bytes = left.count * (width + 10) + right.count * (width + 1)
        required = _workspace_bytes(key_bytes, right_rows=right.count,
            batch_rows=max(left.batch_rows, right.batch_rows),
            chunk_count=left.chunk_bound + right.chunk_bound, width=width)
        return required <= max_resident_bytes

    def __init__(self, *, dtype, max_resident_bytes=KEY_SET_WINDOW, sql=False):
        width = _key_width(dtype)
        if width is None or not _valid_window(max_resident_bytes):
            raise DataflowError('INVALID_CONTRACT', 'fixed keys require an integer type and a positive byte window')
        self.sql = sql
        self.dtype = dtype
        self.max_resident_bytes = max_resident_bytes
        self.columns = {'lkeys': [], 'rkeys': []}
        self.left_positions = []
        self._width = width
        self._buffers = set()
        self._retained_bytes = 0
        self._right_rows = 0
        self._largest_batch = 0
        self._selecting = False

    def append(self, side, fragment, offset, batch):
        import pyarrow as pa

        if self._selecting or type(side) is not str or side not in self.columns:
            raise DataflowError('INVALID_CONTRACT', 'invalid fixed-key append side or state')
        left = side == 'lkeys'
        if (not isinstance(batch, pa.RecordBatch) or batch.num_columns != (2 if left else 1)
                or batch.column(0).type != self.dtype
                or type(fragment) is not int or not 0 <= fragment < _UINT64_LIMIT
                or type(offset) is not int or not 0 <= offset < _UINT64_LIMIT
                or offset + batch.num_rows > _UINT64_LIMIT):
            raise DataflowError('INVALID_CONTRACT', 'invalid fixed-key batch or position')
        row_ids = None
        if left:
            row_ids = batch.column(1)
            if (batch.schema.names[1] != '_rowid' or row_ids.type != pa.uint64()
                    or row_ids.null_count):
                raise DataflowError('INVALID_CONTRACT', 'fixed left keys require original uint64 row IDs')
        key = batch.column(0)
        if not len(key):
            return
        if not self.sql:
            added = set(_buffers(key, row_ids) if left else _buffers(key)) - self._buffers
            retained = self._retained_bytes + sum(size for _, size in added)
            right_rows = self._right_rows + (0 if left else len(key))
            largest_batch = max(self._largest_batch, len(key))
            chunk_count = len(self.columns['lkeys']) + len(self.columns['rkeys']) + 1
            if _workspace_bytes(retained, right_rows=right_rows, batch_rows=largest_batch,
                                chunk_count=chunk_count, width=self._width) > self.max_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'fixed-key selection exceeds its resident workspace')
            self._buffers.update(added)
            self._retained_bytes, self._right_rows, self._largest_batch = retained, right_rows, largest_batch
        self.columns[side].append(key)
        if left:
            self.left_positions.append((fragment, offset, row_ids))

    def _sql_mask(self, query, check_stop):
        import pyarrow as pa
        from demiflow.execution.contracts.relational_region import SQL_CHILD_RSS
        from .relational_sql import exclusion_query

        tables = {side: pa.chunked_array(parts, type=self.dtype) for side, parts in self.columns.items()}
        total = len(tables['lkeys'])
        sql, key_functions = exclusion_query(self.dtype)
        bits = query(sql, tables=tables, max_pairs=total,
            rss_bytes=SQL_CHILD_RSS, check_stop=check_stop, selection=True,
            key_functions=key_functions)
        return pa.Array.from_buffers(pa.bool_(), total, [None, pa.py_buffer(bits)])

    def survivors(self, *, check_stop, skip, batch_size, query=None):
        import numpy as np
        import pyarrow as pa
        import pyarrow.compute as pc
        from .relational import key_membership

        if self._selecting or type(skip) is not int or skip < 0 or not _valid_window(batch_size):
            raise DataflowError('INVALID_CONTRACT', 'invalid fixed-key selection range or state')
        self._selecting = True
        try:
            check_stop()
            if self.sql:
                keep = self._sql_mask(query, check_stop)
                self.columns.clear()
            else:
                build = self.columns.pop('rkeys')
                right = pa.concat_arrays(build) if build else None
                del build
                keys = self.columns['lkeys']
            start = 0
            for i, (fragment, row_offset, row_ids) in enumerate(self.left_positions):
                check_stop()
                if self.sql:
                    mask = keep.slice(start, len(row_ids))
                elif right is not None:
                    mask = pc.invert(key_membership(keys[i], right))
                else:
                    mask = None
                index = pc.indices_nonzero(mask) if mask is not None else pa.array(
                    np.arange(len(row_ids), dtype=np.uint64))
                start += len(row_ids)
                if skip:
                    used = min(len(index), skip)
                    index = index.slice(used)
                    skip -= used
                for begin in range(0, len(index), batch_size):
                    check_stop()
                    local = index.slice(begin, batch_size)
                    yield pa.record_batch([pa.array(np.full(len(local), fragment, np.uint64)),
                        pc.add(local, pa.scalar(row_offset, type=pa.uint64())), pc.take(row_ids, local)],
                        names=['fragment_id', 'row_offset', 'row_id'])
                self.left_positions[i] = None
                if not self.sql:
                    keys[i] = None
            if skip:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'terminal exceeds replayed key selection')
        finally:
            self.columns.clear()
            self.left_positions.clear()
            self._buffers.clear()
