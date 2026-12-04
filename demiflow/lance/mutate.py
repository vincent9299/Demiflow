"""Keyed partial updates and explicit schema additions; no business field policies."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import logging
import sqlite3
import tempfile
from pathlib import Path

import pyarrow as pa

from demiflow._compat.error_transport import error_from_exception
from ..errors import InvalidLanceRequest, LanceWriteConflict, LanceWriteError
from .model import LanceWriteReceipt, LanceWriteSpec
from .storage import require_lance, schema_hash, lance_commit_conflict_error

_LOG = logging.getLogger(__name__)
# Independent native callers use explicit finite defaults. Engine callers pass
# the current publication grant and its original temporary-file reservation.
_KEY_DEFAULTS = dict(max_cache_bytes=8 * 1024**2, max_disk_bytes=256 * 1024**2,
                     max_key_bytes=1024**2, max_keys=200000)


@contextmanager
def _local_key_storage(maximum):
    """Standalone Lance tools own a finite local scratch file, without a Run."""
    with tempfile.TemporaryDirectory(prefix='demiflow-merge-keys-') as directory:
        path = Path(directory) / 'keys.sqlite'
        def reserve(size):
            if size > maximum:
                raise InvalidLanceRequest('Merge keys exceed their disk byte budget')
        yield path, reserve


_KEY_TAGS = {}


def _key_tag(dtype):
    """One byte per supported Arrow key type; equal bytes mean the same typed key."""
    if not _KEY_TAGS:
        for code, factory in enumerate((pa.int8, pa.int16, pa.int32, pa.int64, pa.uint8, pa.uint16,
                                        pa.uint32, pa.uint64, pa.string, pa.large_string, pa.binary), 1):
            _KEY_TAGS[factory()] = code
    code = _KEY_TAGS.get(dtype)
    if code is None:
        raise InvalidLanceRequest('Merge keys must be integer, string or binary columns')
    return code


def _encode_key(tags, values):
    """Canonical typed key bytes: tag, length and exact value of every component.

    Integers use one fixed signed big-endian width, text its UTF-8 and binary its
    own bytes, so the encoding is injective per declared type. It is neither a
    hash nor Python equality across types.
    """
    out = bytearray()
    for tag, value in zip(tags, values):
        if value is None:
            raise InvalidLanceRequest('Merge keys may not be null')
        if tag <= 8:
            raw = value.to_bytes(9, 'big', signed=True)
        elif tag <= 10:
            raw = value.encode('utf-8')
        else:
            raw = bytes(value)
        out += bytes((tag,)) + len(raw).to_bytes(4, 'big') + raw
    return bytes(out)


class _UniqueMergeKeys:
    """Typed exact keys in a byte-bounded SQLite B-tree; no unbounded row set.

    Each scalar is checked in Arrow before boxing. Page growth is reserved
    before SQLite can allocate it, including B-tree split space. The original
    owner deletes the physical file before releasing its grant. With a payload
    schema the same table also keeps each source row's new-column values as
    one bounded Arrow IPC message and whether a target key matched it.
    """
    def __init__(self, *, payload_schema=None, max_cache_bytes=_KEY_DEFAULTS['max_cache_bytes'],
                 max_disk_bytes=_KEY_DEFAULTS['max_disk_bytes'],
                 max_key_bytes=_KEY_DEFAULTS['max_key_bytes'],
                 max_keys=_KEY_DEFAULTS['max_keys'], storage=None, max_resident_bytes=None,
                 null_error='Patch merge keys must be unique and non-null',
                 duplicate_error='Patch merge keys must be unique and non-null', full_error=None):
        values = (max_cache_bytes, max_disk_bytes, max_key_bytes, max_keys)
        if any(type(n) is not int or n <= 0 for n in values):
            raise InvalidLanceRequest('Merge key budgets must be positive integers')
        if max_cache_bytes < 8192 or max_disk_bytes < 8192:
            raise InvalidLanceRequest('Merge key cache/disk cannot hold SQLite minimum pages')
        if payload_schema is not None and (not isinstance(payload_schema, pa.Schema) or not len(payload_schema)):
            raise InvalidLanceRequest('Merge payload index requires its declared Arrow schema')
        self.cache, self.maximum, self.key_limit, self.key_count = values
        if max_resident_bytes is not None and (type(max_resident_bytes) is not int or max_resident_bytes <= 0):
            raise InvalidLanceRequest('Merge key resident grant must be positive integer bytes')
        self.resident = max_resident_bytes
        self.payload_schema = payload_schema
        self._null_error, self._duplicate_error = null_error, duplicate_error
        self._full_error = full_error or (lambda: InvalidLanceRequest('Merge keys exceed their disk byte budget'))
        self._tags = None
        self.count = 0
        self.connection = None
        self.directory = None
        self._storage = (storage or _local_key_storage)(max_disk_bytes)
        self.path, self.reserve = self._storage.__enter__()
        try:
            self.reserve(8192)
            self.connection = sqlite3.connect(str(self.path), check_same_thread=False)
            self.connection.execute('PRAGMA journal_mode=OFF')
            self.connection.execute('PRAGMA synchronous=OFF')
            self.connection.execute('PRAGMA temp_store=MEMORY')
            self.connection.execute('PRAGMA mmap_size=0')
            self.connection.execute('PRAGMA page_size=4096')
            self.connection.execute('PRAGMA cache_size=-' + str(max_cache_bytes // 1024))
            self.connection.execute('PRAGMA max_page_count=2')
            if payload_schema is None:
                self.connection.execute('CREATE TABLE keys (value BLOB PRIMARY KEY) WITHOUT ROWID')
            else:
                self.connection.execute('CREATE TABLE keys (value BLOB PRIMARY KEY, payload BLOB NOT NULL, '
                                        'matched INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID')
        except BaseException:
            self.close()
            raise

    def check(self, table, columns):
        """Admit every row of one Arrow table/batch, one bounded key at a time."""
        self._check_batch(table, columns)

    def _check_batch(self, batch, columns):
        columns = list(columns)
        keys = batch.select(columns)
        tags = tuple(_key_tag(field.type) for field in keys.schema)
        if self._tags is None:
            self._tags = tags
        elif tags != self._tags:
            raise InvalidLanceRequest('Merge key types changed between batches')
        payload = None
        if self.payload_schema is not None:
            payload = batch.select(self.payload_schema.names)
            if not payload.schema.equals(self.payload_schema, check_metadata=False):
                raise InvalidLanceRequest('Merge payload differs from its declared Arrow schema')
        for index in range(batch.num_rows):
            if self.count >= self.key_count:
                raise InvalidLanceRequest('Merge keys exceed their key count budget')
            # slice owns no copied payload. Primitive key buffers/box headers,
            # canonical bytes and SQLite bind copy coexist within this byte cap.
            row = keys.slice(index, 1)
            peak = 8 * row.nbytes + 512 * len(columns) + 1024
            if peak > self.key_limit or peak > self.cache:
                raise InvalidLanceRequest('Merge key exceeds its admitted byte window')
            retained = batch.get_total_buffer_size() + self.cache
            if self.resident is not None and retained + peak > self.resident:
                raise InvalidLanceRequest('Merge keys and retained input exceed publication memory')
            key = tuple(row[name][0].as_py() for name in columns)
            if any(value is None for value in key):
                raise InvalidLanceRequest(self._null_error)
            raw = _encode_key(tags, key)
            if peak + 2 * len(raw) > min(self.key_limit, self.cache):
                raise InvalidLanceRequest('Encoded merge key exceeds its admitted byte window')
            if self.resident is not None and retained + peak + 2 * len(raw) > self.resident:
                raise InvalidLanceRequest('Encoded merge keys and retained input exceed publication memory')
            stored = len(raw)
            values = (raw,)
            if payload is not None:
                item = payload.slice(index, 1)
                # The IPC message, its source slice and the SQLite bind copy coexist.
                bound = 4 * item.nbytes + 1024 + 256 * len(self.payload_schema)
                if peak + bound > min(self.key_limit, self.cache):
                    raise InvalidLanceRequest('Merge payload row exceeds its admitted byte window')
                if self.resident is not None and retained + peak + 2 * len(raw) + bound > self.resident:
                    raise InvalidLanceRequest('Merge payload and retained input exceed publication memory')
                if isinstance(item, pa.Table):
                    item = item.combine_chunks().to_batches()[0] if item.num_rows else pa.RecordBatch.from_pylist([], schema=item.schema)
                message = item.serialize().to_pybytes()
                if len(message) > self.key_limit:
                    raise InvalidLanceRequest('Merge payload row exceeds its admitted byte window')
                stored += len(message)
                values = (raw, message)
            pages, = self.connection.execute('PRAGMA page_count').fetchone()
            # B-tree depth is bounded by the finite disk page ceiling. Allow
            # splits along that path plus the overflow pages of this one key.
            growth = (32 + (4 * stored + 4095) // 4096) * 4096
            admitted = min(self.maximum // 4096 * 4096, pages * 4096 + growth)
            self.reserve(admitted)
            self.connection.execute('PRAGMA max_page_count=' + str(admitted // 4096))
            try:
                self.connection.execute('INSERT INTO keys VALUES (?)' if payload is None
                                        else 'INSERT INTO keys (value, payload) VALUES (?, ?)', values)
            except sqlite3.IntegrityError as error:
                raise InvalidLanceRequest(self._duplicate_error) from error
            except sqlite3.OperationalError as error:
                if getattr(error, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL:
                    raise self._full_error() from error
                raise
            self.count += 1

    def payload_rows(self, keys, *, max_bytes):
        """Stored IPC payloads in the caller's key order; None where no source row has that key.

        A hit marks its source row matched. Exact typed keys are compared; a miss
        never produces data.
        """
        if self.payload_schema is None or self.connection is None:
            raise InvalidLanceRequest('Merge payload lookup requires an open payload index')
        if type(max_bytes) is not int or max_bytes <= 0:
            raise InvalidLanceRequest('Merge payload lookup requires a positive byte bound')
        keys = list(keys)
        if len(keys) > 512:
            raise InvalidLanceRequest('Merge payload lookup exceeds its 512 key group')
        if self._tags is None:
            return [None] * len(keys)
        encoded = [_encode_key(self._tags, key) for key in keys]
        used = sum(map(len, encoded)) + 64 * len(encoded)
        if used > max_bytes:
            raise InvalidLanceRequest('Merge payload lookup keys exceed the admitted byte window')
        marks = ','.join('?' * len(encoded))
        sizes = dict(self.connection.execute(
            'SELECT value, length(payload) FROM keys WHERE value IN (' + marks + ')', encoded))
        for size in sizes.values():
            if size > self.key_limit:
                raise InvalidLanceRequest('Stored merge payload exceeds its sealed row bound')
        # Result bytes, their SQLite row copies and the lookup keys coexist.
        used += 2 * sum(sizes.values()) + 96 * len(sizes)
        if used > max_bytes:
            raise InvalidLanceRequest('Merge payload window exceeds the admitted byte budget')
        if not sizes:
            return [None] * len(keys)
        hits = list(sizes)
        marks = ','.join('?' * len(hits))
        found = dict(self.connection.execute(
            'SELECT value, payload FROM keys WHERE value IN (' + marks + ')', hits))
        self.connection.execute('UPDATE keys SET matched=1 WHERE matched=0 AND value IN (' + marks + ')', hits)
        return [found.get(raw) for raw in encoded]

    def mark_matched(self, keys):
        """Record that these exact target keys exist, without reading any payload."""
        if self.payload_schema is None or self.connection is None:
            raise InvalidLanceRequest('Merge key matching requires an open payload index')
        keys = list(keys)
        if len(keys) > 512:
            raise InvalidLanceRequest('Merge key matching exceeds its 512 key group')
        if self._tags is None or not keys:
            return
        encoded = [_encode_key(self._tags, key) for key in keys]
        self.connection.execute('UPDATE keys SET matched=1 WHERE matched=0 AND value IN ('
                                + ','.join('?' * len(encoded)) + ')', encoded)

    def unmatched_rows(self):
        """Exact count of source rows no target key has looked up."""
        if self.payload_schema is None or self.connection is None:
            raise InvalidLanceRequest('Unmatched merge rows require an open payload index')
        count, = self.connection.execute('SELECT count(*) FROM keys WHERE matched=0').fetchone()
        return count

    def close(self):
        try:
            if self.connection is not None:
                connection, self.connection = self.connection, None
                connection.close()
        finally:
            # The owner's storage exit deletes the file and then releases its
            # grant; a failed connection close cannot skip that exit.
            storage, self._storage = self._storage, None
            if storage is not None:
                storage.__exit__(None, None, None)


def _key_options(limits):
    if limits is None:
        return _KEY_DEFAULTS
    memory = min(limits['memory_bytes'], limits['max_batch_bytes'])
    return dict(max_cache_bytes=min(_KEY_DEFAULTS['max_cache_bytes'], memory // 4),
                max_disk_bytes=min(_KEY_DEFAULTS['max_disk_bytes'], limits['max_scratch_bytes']),
                max_key_bytes=min(limits['max_row_bytes'], memory // 4),
                max_keys=limits['max_output_rows'], max_resident_bytes=limits['memory_bytes'])


def _has_special_storage(field):
    """Column rewrites cannot carry blobs; unknown extensions stay native-auto."""
    metadata = field.metadata or {}
    if (metadata.get(b'lance-encoding:blob') == b'true'
            or b'ARROW:extension:name' in metadata
            or isinstance(field.type, pa.BaseExtensionType)):
        return True
    return any(_has_special_storage(field.type.field(i))
               for i in range(field.type.num_fields))


def _merge_write_mode(spec, target_schema, patch_schema, source_rows, target_rows):
    """Keep omitted payload out of known, update-only partial patches.

    Row density alone cannot bound the cost of reading untouched wide columns.
    Sparse patches also use column files, accepting fragment-level write
    amplification in exchange for avoiding that payload. Unknown/filtered
    streams retain native auto; key validation still precedes commit.
    """
    if (spec.when_not_matched != 'error' or source_rows is None or not target_rows
            or not 0 < source_rows <= target_rows
            or not set(spec.on) < set(patch_schema.names) < set(target_schema.names)):
        return 'auto'
    if any(_has_special_storage(field) or _has_special_storage(target_schema.field(field.name))
           for field in patch_schema):
        return 'auto'
    return 'rewrite_columns'


class _VersionGuard:
    """Check the actual manifest commit, including native automatic rebases."""
    def __init__(self, version):
        self.version = version
        self.conflict = None

    @contextmanager
    def __call__(self, version):
        if version != self.version + 1:
            self.conflict = LanceWriteConflict(
                f'Lance mutation expected version {self.version}, attempted commit {version}')
            raise self.conflict
        yield


def _open(spec, *, commit_lock=None):
    ds = require_lance().dataset(spec.uri, storage_options=dict(spec.storage_options) or None,
                                commit_lock=commit_lock)
    if spec.expected_version is not None and ds.version != spec.expected_version:
        raise LanceWriteConflict(f'Lance mutation expected version {spec.expected_version}, current is {ds.version}')
    return ds


# A standalone caller's whole-target key scan uses this finite local scratch;
# engine callers pass the publication's own scratch grant instead.
_TARGET_KEY_DISK = 8 * 1024**3
_TARGET_KEY_BATCH_ROWS = 1024


def _target_key_options(limits):
    """The target key domain is bounded by bytes on disk, not by the source row cap."""
    import sys
    options = dict(_key_options(limits))
    options['max_keys'] = sys.maxsize
    options['max_disk_bytes'] = _TARGET_KEY_DISK if limits is None else limits['max_scratch_bytes']
    return options


def _target_keys(ds, keys, *, limits=None, check_stop=None, key_storage=None,
                 index_options=None, batch_rows=None, window=None, observe=None):
    """Prove every target key is non-null and unique by scanning only the key columns.

    The fixed dataset's own scanner feeds the bounded typed key index; no SQL
    engine is involved. Cost is O(target rows) and no wide payload is read. The
    target version is checked again by the commit CAS.
    """
    for key in keys:
        if key not in ds.schema.names:
            raise InvalidLanceRequest(f'Merge key absent from target: {key}')
        field = ds.schema.field(key)
        if not (pa.types.is_integer(field.type) or pa.types.is_string(field.type)
                or pa.types.is_large_string(field.type) or pa.types.is_binary(field.type)):
            raise InvalidLanceRequest('Merge keys must be integer, string or binary columns')
    rows = batch_rows if batch_rows is not None else (
        _TARGET_KEY_BATCH_ROWS if limits is None
        else max(1, min(_TARGET_KEY_BATCH_ROWS, limits.get('batch_rows', _TARGET_KEY_BATCH_ROWS))))
    if window is None and limits is not None:
        window = min(limits['memory_bytes'], limits['max_batch_bytes'])
    options = dict(null_error='Target merge keys contain nulls',
                   duplicate_error='Target merge keys are not unique')
    options.update(_target_key_options(limits) if index_options is None else index_options)
    seen = _UniqueMergeKeys(**options, storage=key_storage)
    try:
        scanner = ds.scanner(columns=list(keys), batch_size=rows, batch_readahead=1, fragment_readahead=1)
        for batch in scanner.to_batches():
            if check_stop is not None:
                check_stop()
            if window is not None and batch.get_total_buffer_size() > window:
                raise InvalidLanceRequest('Target merge key batch exceeds the admitted byte window')
            seen.check(batch, keys)
            if observe is not None:
                # The batch's keys are now proven typed, non-null and unique.
                observe(batch)
        return seen.count
    finally:
        seen.close()


def _type_nulls(array, target):
    """Give inferred null leaves their target type before Arrow's safe cast.

    Arrow can mis-size null children while casting nested list<struct> arrays.
    Preserve their lengths explicitly; non-null values still use checked casts.
    """
    if array.type == target:
        return array
    if pa.types.is_null(array.type):
        return pa.nulls(len(array), type=target)
    if pa.types.is_struct(array.type) and pa.types.is_struct(target):
        fields = {f.name: f.type for f in target}
        children = [_type_nulls(array.field(f.name), fields.get(f.name, f.type)) for f in array.type]
        return pa.StructArray.from_arrays(children, names=[f.name for f in array.type], mask=array.is_null())
    if (pa.types.is_list(array.type) or pa.types.is_large_list(array.type)) and (
            pa.types.is_list(target) or pa.types.is_large_list(target)):
        cls = pa.LargeListArray if pa.types.is_large_list(array.type) else pa.ListArray
        return cls.from_arrays(array.offsets, _type_nulls(array.values, target.value_type), mask=array.is_null())
    return array


def _cast_patch(table, schema):
    if len(table.column_names) != len(schema.names) or set(table.column_names) != set(schema.names):
        raise InvalidLanceRequest('Every patch batch must contain exactly the declared columns')
    if table.schema == schema:
        return table
    columns = [pa.chunked_array([_type_nulls(chunk, field.type).cast(field.type, safe=True)
                                for chunk in table[field.name].chunks], type=field.type)
               for field in schema]
    return pa.Table.from_arrays(columns, schema=schema)


def merge_lance(spec, batches, *, _source_row_count=None, limits=None, key_storage=None, check_stop=None):
    """Prepare from the already computed batches, then publish with one version CAS."""
    if spec.schema is not None and set(spec.schema.names) - set(_open(spec).schema.names):
        prepared = _prepare_added_columns_merge(spec, batches, limits=limits,
            check_stop=check_stop, _source_row_count=_source_row_count)
    else:
        prepared = _prepare_merge(spec, batches, _source_row_count=_source_row_count,
                                  limits=limits, key_storage=key_storage, check_stop=check_stop)
    return _commit_merge(spec, prepared)


@dataclass(frozen=True)
class _PreparedMerge:
    transaction: object
    read_version: int
    schema_hash: str
    input_rows: int
    updated_rows: int
    inserted_rows: int
    ignored_rows: int
    target_rows_after: int | None = None
    schema_changed: bool = False
    schema_preparation: object = None
    release_preparation: object = None


def _prepare_added_columns_merge(spec, batches, *, limits, check_stop, _source_row_count=None):
    """Prepare new columns through the same isolated clone as graph writes."""
    import os
    import sys
    import time
    from .schema_merge import (added_columns, run_schema_merge_preparation,
                               local_merge_uri, SCHEMA_MERGE_RSS)
    from .write import _normalize_tables
    from demiflow.execution.pipeline.run_context import current_run
    from demiflow.execution.hosts.preparation_staging import owned_preparation_stage

    stop = check_stop or (lambda: None)
    stop()
    target = _open(spec)
    added_columns(spec, target.schema)
    # Standalone native tools already own a finite local index grant. The
    # declared limits, when supplied, may only narrow that native workspace.
    disk = _KEY_DEFAULTS['max_disk_bytes'] if limits is None else limits['max_scratch_bytes']
    rows_limit = _KEY_DEFAULTS['max_keys'] if limits is None else limits['max_output_rows']
    memory = SCHEMA_MERGE_RSS + (8 << 20) if limits is None else limits['memory_bytes']
    batch_rows = 512 if limits is None else min(512, limits['batch_rows'])
    output_bytes = disk // 4 if limits is None else min(disk // 4, limits['max_output_bytes'])
    timeout = 60 if limits is None else limits['timeout_s']
    if memory < SCHEMA_MERGE_RSS + (4 << 20) or disk < 4 << 20:
        raise InvalidLanceRequest('Added-column merge lacks its original finite preparation grant')
    run = current_run()
    owner = (owned_preparation_stage(run, disk) if run is not None
             else _standalone_merge_stage(local_merge_uri(spec.uri).parent))
    directory, lease = owner.__enter__()
    try:
        source, rows, encoded = directory / 'source.arrow', 0, 0
        with source.open('xb') as stream:
            for table in _normalize_tables(batches):
                stop()
                if not table.schema.equals(spec.schema, check_metadata=True):
                    raise InvalidLanceRequest('Added-column source differs from its fixed patch schema')
                rows += table.num_rows
                encoded += table.nbytes
                if rows > rows_limit or encoded > output_bytes:
                    raise InvalidLanceRequest('Added-column input exceeds its original row/byte grant')
                bound = 2 * table.get_total_buffer_size() + 65536
                if bound > memory - SCHEMA_MERGE_RSS or stream.tell() + bound > disk // 2:
                    raise InvalidLanceRequest('Added-column IPC exceeds its preparation grant before allocation')
                with pa.ipc.new_stream(stream, spec.schema) as writer:
                    writer.write_table(table)
            if not stream.tell():
                with pa.ipc.new_stream(stream, spec.schema):
                    pass
            stream.flush()
            os.fsync(stream.fileno())
        if _source_row_count is not None and rows != _source_row_count:
            raise InvalidLanceRequest('Added-column source count differs from the original sealed input')
        stage = directory / 'prepared'
        stage.mkdir()
        facts = run_schema_merge_preparation(spec, source=source, source_rows=rows, stage=stage,
            diagnostics=directory / 'diagnostics', disk_bytes=disk - source.stat().st_size,
            max_output_rows=rows_limit, batch_rows=batch_rows, timeout_s=timeout,
            check_stop=stop, scratch_root=directory, inherited_fds=(lease,))
        def release():
            owner.__exit__(None, None, None)
        return _PreparedMerge(None, facts['base'], facts['schema_hash'], facts['rows'],
            facts['updated'], 0, facts['rows'] - facts['updated'], facts['target_rows'], True,
            (facts, stage, stop), release)
    except BaseException:
        owner.__exit__(*sys.exc_info())
        raise


@contextmanager
def _standalone_merge_stage(parent):
    """Preserve the native stage if its child has not physically exited."""
    import fcntl
    import os
    import shutil
    from demiflow.execution.hosts.native_preparation import PreparationExitUnknown
    directory = Path(tempfile.mkdtemp(prefix='demiflow-merge-', dir=parent))
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW)
    complete = True
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield directory, fd
    except PreparationExitUnknown:
        complete = False
        raise
    finally:
        try:
            if complete:
                shutil.rmtree(directory)
        finally:
            os.close(fd)


def _prepare_merge(spec, batches, *, _source_row_count=None, limits=None, key_storage=None, check_stop=None):
    """Stream and validate one patch into an uncommitted native transaction.

    Source keys enter the bounded native index; payload batches stay streamed.
    Missing keys/invalid patches fail before commit. Native staging files may remain
    after a failed validation, but no target version is published by that failure.
    """
    from .write import _normalize_tables
    lance = require_lance()
    ds = _open(spec)
    _target_keys(ds, spec.on, limits=limits, check_stop=check_stop, key_storage=key_storage)
    tables = iter(_normalize_tables(batches))
    first = next(tables, None)
    names = (spec.schema.names if spec.schema is not None else first.schema.names if first is not None
             else [*spec.on, *(spec.update_columns or ())])
    columns = set(names)
    if not set(spec.on) <= columns or not columns <= set(ds.schema.names):
        raise InvalidLanceRequest('Patch requires all merge keys and only existing target columns')
    if spec.update_columns is not None and columns != set(spec.on) | set(spec.update_columns):
        raise InvalidLanceRequest('Patch columns differ from the declared update_columns')
    # Dataset row execution may infer int64/string/list<null>; align values to
    # existing target types using Arrow's checked cast, never evolve the schema.
    patch_schema = spec.schema if spec.schema is not None else pa.schema([ds.schema.field(k) for k in names])
    for field in patch_schema:
        if field.type != ds.schema.field(field.name).type:
            raise InvalidLanceRequest(f'Patch column type differs from target: {field.name}')
    seen, validation = _UniqueMergeKeys(**_key_options(limits), storage=key_storage), []
    count = 0

    def checked():
        nonlocal count
        from itertools import chain
        try:
            for table in chain(() if first is None else (first,), tables):
                if check_stop is not None:
                    check_stop()
                if table.schema != patch_schema:
                    from demiflow.execution.contracts.record_codec import cast_allocation
                    if (len(table.column_names) != len(patch_schema.names)
                            or set(table.column_names) != set(patch_schema.names)):
                        raise InvalidLanceRequest('Every patch batch must contain exactly the declared columns')
                    allocation = cast_allocation(table.select(patch_schema.names), patch_schema)
                    # Nullable-leaf normalization, its temporary validity masks
                    # and the final checked cast can coexist with the source.
                    # Input bytes alone cannot bound null or narrow-type casts.
                    memory = limits['memory_bytes'] if limits is not None else 32 * 1024**2
                    if table.get_total_buffer_size() + 3 * allocation > memory:
                        raise InvalidLanceRequest('Patch cast and its input exceed publication memory')
                table = _cast_patch(table, patch_schema)
                seen.check(table, spec.on)
                count += table.num_rows
                yield from table.to_batches()
        except Exception as exc:
            # Preserve errors from pulling the original bounded input as well
            # as key/schema checks across the native Arrow C stream boundary.
            validation.append(exc)
            raise

    builder = ds.merge_insert(list(spec.on)).when_matched_update_all()
    target_rows = ds.count_rows()
    write_mode = _merge_write_mode(spec, ds.schema, patch_schema,
                                  _source_row_count, target_rows)
    _LOG.info('Lance merge write_mode=%s source_rows=%s target_rows=%s',
              write_mode, _source_row_count, target_rows)
    if write_mode != 'auto':
        builder = builder.write_mode(write_mode)
    if spec.when_not_matched == 'insert':
        builder = builder.when_not_matched_insert_all()
    try:
        transaction, stats = builder.execute_uncommitted(pa.RecordBatchReader.from_batches(patch_schema, checked()))
    except Exception:
        if validation:
            raise validation[0]
        raise
    finally:
        seen.close()
    if _source_row_count is not None and count != _source_row_count:
        raise InvalidLanceRequest('Staged merge row count differs from the prepared source')
    updated, inserted = stats['num_updated_rows'], stats['num_inserted_rows']
    ignored = count - updated - inserted
    if ignored < 0:
        raise InvalidLanceRequest('Merge matched more target rows than source keys')
    if ignored and spec.when_not_matched == 'error':
        raise InvalidLanceRequest(f'{ignored} patch keys are absent from the target')
    return _PreparedMerge(transaction, ds.version, schema_hash(ds.schema), count, updated, inserted, ignored,
                          target_rows_after=target_rows + inserted, schema_changed=False)


def _commit_merge(spec, prepared):
    """Only the original writer commits, including results from isolated workers."""
    if prepared.schema_preparation is not None:
        from .schema_merge import publish_schema_merge
        facts, stage, stop = prepared.schema_preparation
        try:
            return publish_schema_merge(spec, facts, stage=stage, check_stop=stop)
        finally:
            # Published sidecars have their own target links, including unknown
            # outcomes. Only this private clone is retired after actual exit.
            prepared.release_preparation()
    lance = require_lance()
    guard = _VersionGuard(prepared.read_version)
    updated, inserted, count = prepared.updated_rows, prepared.inserted_rows, prepared.input_rows
    counts = dict(updated_rows=updated, inserted_rows=inserted, ignored_rows=prepared.ignored_rows)
    version = prepared.read_version
    if updated or inserted or prepared.schema_changed:
        try:
            committed = lance.LanceDataset.commit(
                spec.uri, prepared.transaction, commit_lock=guard, max_retries=0,
                storage_options=dict(spec.storage_options) or None)
            version = committed.version
        except Exception as exc:
            if guard.conflict:
                raise guard.conflict from exc
            if isinstance(exc, lance_commit_conflict_error()):
                raise LanceWriteConflict(str(exc)) from exc
            return LanceWriteReceipt(spec.content_hash, spec.uri, spec.expected_version,
                None, count, None, prepared.schema_hash, 'indeterminate', error_from_exception(exc))
    elif _open(spec).version != prepared.read_version:
        raise LanceWriteConflict('Lance target changed during a no-op merge')
    return LanceWriteReceipt(spec.content_hash, spec.uri, spec.expected_version,
        version, count, updated + inserted, prepared.schema_hash, 'committed', merge_stats=counts)


def add_lance_columns(uri, columns, *, expected_version=None, storage_options=None):
    """Add explicitly declared nullable top-level fields, initially null.

    This is a metadata-only native schema operation. Existing fields cannot be
    replaced or silently widened. Populate the new fields with a subsequent merge.
    Return the actual committed version; conflicts and uncertain commits are explicit.
    """
    spec = LanceWriteSpec(uri, expected_version=expected_version, storage_options=storage_options)
    if not isinstance(columns, pa.Schema) or not len(columns):
        raise InvalidLanceRequest('add_lance_columns requires a nonempty Arrow schema')
    if len(set(columns.names)) != len(columns.names) or any(not f.nullable for f in columns):
        raise InvalidLanceRequest('New column names must be unique and all fields nullable')
    original = _open(spec)
    if set(columns.names) & set(original.schema.names):
        raise InvalidLanceRequest('add_lance_columns cannot replace existing columns')
    guard = _VersionGuard(original.version)
    ds = require_lance().dataset(spec.uri, version=original.version, commit_lock=guard,
                                storage_options=dict(spec.storage_options) or None)
    identity = hashlib.sha256(json.dumps({**spec.to_dict(), 'kind': 'add_columns',
        'columns': schema_hash(columns)}, sort_keys=True).encode()).hexdigest()
    try:
        ds.add_columns(columns)
    except Exception as exc:
        if guard.conflict:
            raise guard.conflict from exc
        if isinstance(exc, lance_commit_conflict_error()):
            raise LanceWriteConflict(str(exc)) from exc
        raise LanceWriteError(LanceWriteReceipt(identity, spec.uri, expected_version, None,
            0, None, schema_hash(original.schema), 'indeterminate', error_from_exception(exc))) from exc
    return LanceWriteReceipt(identity, spec.uri, expected_version, ds.version,
                             0, 0, schema_hash(ds.schema), 'committed')
