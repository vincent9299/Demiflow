"""Incremental source snapshots, splits and reader assembly (lane S, C04).

Freeze source version/membership without copying the whole source into the
driver, plan bounded splits with stable cursors, and assemble the frozen reader
registry. One-shot sources persist before downstream effects; re-readable
sources keep a stable seek cursor. Identity formulas follow IDENTITY.md §7.
"""
from __future__ import annotations


import hashlib
import io
import json
import os
import pickle
import sys
import tempfile
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping

from demiflow.data.datasource import Datasource
from demiflow.data.sources import DatasourceSource, FileSource, ItemsSource, IterableSource, LanceSource, MaterializedSource, RangeSource, SourcePlan, SqlSource
from demiflow.lance.model import LanceScanSpec
from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds, Record, RuntimePolicy, RuntimeServices, SourceCursor, SourceReader, SourceSnapshot, SourceSplit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_record_value, CONTROL_INT_MAX
from demiflow.execution.contracts.recovery_contract import document, identity

_RECORD_MEDIA_TYPE = "application/vnd.demiflow.record.v3"
_MANIFEST_MEDIA_TYPE = "application/vnd.demiflow.source-manifest.v3"
_REPLAY_KINDS = ("seek", "durable_spool", "attempt_only")
_SOURCE_KINDS = {"ItemsSource": "items", "RangeSource": "range", "FileSource": "file",
                 "SqlSource": "sql", "LanceSource": "lance", "MaterializedSource": "materialized",
                 "IterableSource": "iterable", "task": "datasource"}
_FIXED_DATASET_SOURCE = MappingProxyType({
    'schema': 'demiflow.fixed_dataset_source.v1', 'reference_kind': 'lance'})


def declared_fixed_dataset_source(source: SourcePlan, *, bounds: Bounds) -> Mapping | None:
    """Describe a complete, directly provable connector without opening its data.

    Only the exact ordinary Lance scan has this capability today. Transformed
    scans, search and unknown reader subclasses require ordinary materialization.
    The descriptor proves no data/version; snapshotting pins that separately.
    """
    if not isinstance(source, SourcePlan) or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Fixed dataset declaration requires a source and Bounds')
    if type(source) is not LanceSource:
        return None
    from demiflow.lance.model import LanceVectorSearchSpec
    query = source.query
    if not isinstance(query, (LanceScanSpec, LanceVectorSearchSpec)):
        raise DataflowError('INVALID_CONTRACT', 'Fixed dataset source has an invalid query declaration')
    if type(query) is not LanceScanSpec:
        return None
    if query.columns or query.projection or query.filter is not None or query.limit is not None:
        return None
    if query.version is not None and (type(query.version) is not int or query.version < 1):
        raise DataflowError('INVALID_CONTRACT', 'Fixed dataset source has an invalid version')
    if len(document(dict(_FIXED_DATASET_SOURCE))) > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Fixed dataset declaration exceeds the control bound')
    return _FIXED_DATASET_SOURCE


def validate_fixed_dataset_snapshot(snapshot: SourceSnapshot, *, declaration) -> None:
    """Check the original complete connector/version facts before direct consumption."""
    fixed = snapshot.immutable_identity
    if (not isinstance(declaration, Mapping) or declaration != _FIXED_DATASET_SOURCE
            or fixed.get('fixed_dataset_source') != declaration
            or snapshot.kind not in ('lance', 'LanceSource')
            or snapshot.finite is not True or snapshot.replay != 'seek'
            or fixed.get('kind') != 'LanceSource'
            or type(fixed.get('version')) is not int or fixed['version'] < 1):
        raise DataflowError('INVALID_CONTRACT', 'Fixed dataset source lacks its original complete version proof')
    query = fixed.get('query')
    required = {'kind', 'uri', 'version', 'columns', 'filter', 'limit', 'storage_options'}
    if (not isinstance(query, Mapping) or query.get('kind') != 'scan'
            or not required <= query.keys()
            or query.keys() - required - {'projection', 'batch_size', 'batch_readahead', 'fragment_readahead'}
            or query.get('columns') not in ((), []) or query.get('projection')
            or query.get('filter') is not None or query.get('limit') is not None
            or query.get('version') is not None and (type(query['version']) is not int
                                                     or query['version'] != fixed['version'])
            or not isinstance(query.get('storage_options'), Mapping)
            or not isinstance(query.get('uri'), str) or not query['uri']):
        raise DataflowError('INVALID_CONTRACT', 'Fixed dataset source is not its original complete scan')


def exact_scan_rows(snapshot: SourceSnapshot) -> bool:
    """Whether original fixed source rows can support exact-key publication.

    This is a passive query of an already authenticated source snapshot. An
    unfiltered scan may have a finite prefix limit; projection, filtering,
    search and unknown connectors provide no such proof. The caller must
    separately prove its input is the unchanged direct source edge. This fact
    neither grants data access nor bypasses the writer's key validation.
    """
    if type(snapshot) is not SourceSnapshot:
        return False
    fixed = snapshot.immutable_identity
    if (snapshot.kind not in ('lance', 'LanceSource') or not snapshot.finite
            or snapshot.replay != 'seek' or fixed.get('kind') != 'LanceSource'
            or type(fixed.get('version')) is not int or fixed['version'] < 1):
        return False
    query = fixed.get('query')
    required = {'kind', 'uri', 'version', 'columns', 'filter', 'limit', 'storage_options'}
    if (not isinstance(query, Mapping) or not required <= query.keys()
            or query.keys() - required - {'projection', 'batch_size', 'batch_readahead', 'fragment_readahead'}
            or query['kind'] != 'scan' or not isinstance(query['uri'], str) or not query['uri']
            or not isinstance(query['storage_options'], Mapping)
            or query['columns'] not in ((), []) or query.get('projection')
            or query['filter'] is not None):
        return False
    return ((query['version'] is None or type(query['version']) is int
             and query['version'] == fixed['version'])
            and (query['limit'] is None or type(query['limit']) is int and query['limit'] > 0))


def _canonical_kind(kind):
    # Only new snapshots emit semantic kinds. Existing stored snapshots remain
    # byte-for-byte unchanged and are interpreted through the explicit map.
    return _SOURCE_KINDS.get(kind, kind)



def _content_digest(value: Any) -> str:
    from demiflow.execution.sources.literal_source import items_fingerprint
    return items_fingerprint(value)[0]


def _json_digest(value: Any) -> str:
    from demiflow.execution.contracts.dataflow import thaw_record_value
    return hashlib.sha256(document(thaw_record_value(value))).hexdigest()


def _options_digest(options: Mapping[str, Any]) -> str:
    if any(type(value).__module__ == 'pyarrow._csv'
           and type(value).__name__ in {'ReadOptions', 'ParseOptions', 'ConvertOptions'}
           for value in options.values()):
        # These native declarations were unsupported by the v3 compiler.
        # Reuse their complete semantic projection; stdlib pickle cannot carry
        # a local/partial callback's module captures. Old JSON/SQL option bytes
        # continue through the original branch below without any migration.
        from demiflow.execution.seal.program_identity import describe
        return _json_digest(describe(dict(options)))
    return _content_digest(dict(options))


def _factory_identity(factory: Any) -> dict[str, Any]:
    """Factory semantic identity through the 06 program identity authority.

    Reuses program_identity.describe (source/code identity, defaults,
    kwdefaults and closure contents) and its canonical digest. The factory is
    never called or pickled. A closure over a live handle 06 cannot describe is
    rejected rather than given a weaker name-only identity.
    """
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.seal.program_identity import describe
    name = getattr(factory, "__qualname__", None) or getattr(factory, "__name__", None) or type(factory).__name__
    try:
        described = describe(factory)
    except RecoveryContractError as exc:
        raise DataflowError('INVALID_CONTRACT', 'Iterable factory has no stable program identity: ' + str(exc)) from exc
    return {"callable": name, "identity": identity(["iterable-factory-v2", described])}


def verified_materialized_count(source, *, recheck=None):
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    if type(source.handle) is not StoredMaterializedHandle:
        return None
    rows = source.handle.verified_row_count(recheck=recheck)
    if source.row_count is not None and source.row_count != rows:
        return None
    return rows


def _source_facts(source: SourcePlan) -> dict[str, Any]:
    """Canonical, Json-safe semantic facts used for identity and matching."""
    if isinstance(source, ItemsSource):
        from demiflow.execution.sources.literal_source import items_fingerprint
        return {"kind": "ItemsSource", "count": len(source.items),
                "items_digest": items_fingerprint(source.items)[0]}
    if isinstance(source, RangeSource):
        from .chunk_metadata import source_control_integer
        return {"kind": "RangeSource", "count": source_control_integer(source.count, 'Range count')}
    if isinstance(source, FileSource):
        return {"kind": "FileSource", "format": source.format,
                "paths": list(source.paths), "options_digest": _options_digest(source.options)}
    if isinstance(source, SqlSource):
        return {"kind": "SqlSource", "sql": source.sql,
                "options_digest": _options_digest(source.options)}
    if isinstance(source, LanceSource):
        return {"kind": "LanceSource", "query": source.query.to_dict()}
    if isinstance(source, MaterializedSource):
        # Arrow/pandas/NumPy constructors carry a bounded handle, but their
        # optional SourcePlan row-count hint may be absent. Absence is not EOF.
        # A declaration hint cannot truncate an already materialized input.
        # Reuse the stored owner's existing proof when present; historical
        # handles without that optional optimization retain their normal read.
        count = verified_materialized_count(source)
        if count is None:
            count = getattr(source.handle, 'row_count', None)
        if type(count) is not int or count < 0:
            raise DataflowError('INVALID_CONTRACT', 'Materialized source needs a finite row count')
        if source.row_count is not None and (type(source.row_count) is not int or source.row_count != count):
            raise DataflowError('INVALID_CONTRACT', 'Materialized row count differs from its original handle')
        return {"kind": "MaterializedSource", "row_count": count,
                "handle_digest": (_json_digest(source.handle.recovery_reference)
                                  if getattr(source.handle, "recovery_reference", None) is not None
                                  else _content_digest(source.handle))}
    if isinstance(source, IterableSource):
        return {"kind": "IterableSource", "factory": _factory_identity(source.factory)}
    if isinstance(source, DatasourceSource):
        return {"kind": "DatasourceSource",
                "datasource_digest": _content_digest(source.datasource.snapshot_identity())}
    raise DataflowError("INVALID_CONTRACT", f"unsupported source plan: {type(source).__name__}")


def _source_ordinal(source: SourcePlan, action: Any) -> int:
    """Stable source position in the action declaration's ordered sources.

    The occurrence index is assigned by the compiler's stable traversal; the
    declaration preserves that order so the snapshot can bind the same index.
    """
    declaration = getattr(action, "declaration", None)
    facts = _source_facts(source)
    if isinstance(declaration, Mapping):
        sources = declaration.get("sources")
        if isinstance(sources, (list, tuple)):
            for index, entry in enumerate(sources):
                if isinstance(entry, Mapping) and dict(entry) == facts:
                    return index
    return 0


def _hash_file(stream, *, chunk_bytes, check_stop):
    digest = hashlib.sha256()
    size = 0
    while True:
        if check_stop is not None:
            check_stop()
        chunk = stream.read(chunk_bytes)
        if not chunk:
            return size, digest.hexdigest()
        size += len(chunk)
        digest.update(chunk)
        del chunk


def _file_entry(path: str) -> dict[str, Any]:
    """Hash one regular file on one descriptor, rejecting change while reading.

    The descriptor's version stamp is taken before and after the hash; the
    path must still name that same file afterwards. Two checks are not an
    external write lock, but a change observed during the read is refused.
    """
    resolved = Path(path)
    if not resolved.is_file():
        raise DataflowError("INVALID_CONTRACT", f"source file is missing: {path}")
    with resolved.open("rb") as stream:
        before = os.fstat(stream.fileno())
        import stat as _stat
        if not _stat.S_ISREG(before.st_mode):
            raise DataflowError("INVALID_CONTRACT", f"source path is not a regular file: {path}")
        size, digest = _hash_file(stream, chunk_bytes=1024 * 1024, check_stop=None)
        after = os.fstat(stream.fileno())
    try:
        current = os.stat(resolved)
    except FileNotFoundError as exc:
        raise DataflowError("SOURCE_CHANGED", f"source file changed while hashing: {path}") from exc
    if (_version_stamp(before) != _version_stamp(after) or _version_stamp(after) != _version_stamp(current)
            or size != after.st_size):
        raise DataflowError("SOURCE_CHANGED", f"source file changed while hashing: {path}")
    entry = {"path": str(resolved), "size": size, "sha256": digest,
             "mtime_ns": after.st_mtime_ns, "inode": after.st_ino}
    if not resolved.is_absolute():
        entry['read_path'] = str(resolved.absolute())
    return entry


def _version_stamp(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


class _FixedCsvFile(io.FileIO):
    """Keep parser reads on the descriptor whose contents were verified."""

    _label = 'CSV source file'

    def __init__(self, path):
        super().__init__(path, 'rb')
        self._sealed_stat = os.fstat(self.fileno())

    def check_version(self):
        if _version_stamp(os.fstat(self.fileno())) != _version_stamp(self._sealed_stat):
            raise DataflowError('SOURCE_CHANGED', f'{self._label} changed: {self.name}')

    def readinto(self, buffer):
        self.check_version()
        count = super().readinto(buffer)
        self.check_version()
        return count

    def read(self, size=-1):
        # FileIO implements read/readall in C without routing through readinto.
        # gzip, image and Arrow readers use these entry points directly.
        self.check_version()
        value = super().read(size)
        self.check_version()
        return value

    def readall(self):
        self.check_version()
        value = super().readall()
        self.check_version()
        return value


class _FixedSourceFile(_FixedCsvFile):
    """Same-descriptor input for every non-CSV file format."""

    _label = 'source file'


def open_verified_file(path, entry, *, chunk, admit, check_stop):
    """Open one sealed manifest file and prove its content on that same FD.

    The returned unbuffered stream is positioned at 0 and re-checks its version
    stamp around every read, so a decoder only ever reads the bytes whose size
    and sha256 were just proven against the snapshot. A single reusable chunk
    is the only hashing buffer; it is admitted before allocation.
    """
    size, digest = entry.get('size'), entry.get('sha256')
    if type(size) is not int or size < 0 or type(digest) is not str or len(digest) != 64:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'File manifest entry lacks its fixed size/content identity')
    try:
        stream = _FixedSourceFile(path)
    except (FileNotFoundError, IsADirectoryError, NotADirectoryError) as exc:
        raise DataflowError('SOURCE_CHANGED', f'source file is missing: {path}') from exc
    try:
        if stream._sealed_stat.st_size != size or not os.path.samestat(stream._sealed_stat, os.stat(path)):
            raise DataflowError('SOURCE_CHANGED', f'source file changed: {path}')
        admit(chunk + sys.getsizeof(b''))
        buffer = bytearray(chunk)
        view = memoryview(buffer)
        hasher, total = hashlib.sha256(), 0
        try:
            while True:
                check_stop()
                count = stream.readinto(view)
                if not count:
                    break
                total += count
                if total > size:
                    break
                hasher.update(view[:count])
        finally:
            view.release()
            del buffer
        if total != size or hasher.hexdigest() != digest:
            raise DataflowError('SOURCE_CHANGED', f'source file changed: {path}')
        stream.seek(0)
        stream.check_version()
        return stream
    except BaseException:
        stream.close()
        raise


class _AuthenticatedCsvInput(io.RawIOBase):
    """Offer only blocks present in the previously verified whole-file digest."""

    _DIGEST_BYTES = hashlib.sha256().digest_size

    def __init__(self, stream, *, bounds, resident, check_stop):
        self._stream = stream
        self._block = b''
        self._position = 0
        self._consumed_digest = hashlib.sha256()
        available = resident - bounds.max_row_bytes
        self._block_bytes = min(1024 * 1024, bounds.max_batch_bytes, available // 16)
        index_memory = min(64 * 1024, bounds.max_control_bytes, available // 16)
        if self._block_bytes < 1 or index_memory < self._DIGEST_BYTES:
            raise DataflowError('BUDGET_EXCEEDED', 'CSV verification leaves no input workspace')
        file_size = stream.raw._sealed_stat.st_size
        count = (file_size + self._block_bytes - 1) // self._block_bytes
        index_bytes = count * self._DIGEST_BYTES
        self.workspace_bytes = min(file_size, self._block_bytes) + min(index_bytes, index_memory)
        if index_bytes > max(index_memory, bounds.max_spill_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'CSV fingerprint index exceeds input workspace')
        self._fingerprints = tempfile.SpooledTemporaryFile(max_size=index_memory, mode='w+b')
        try:
            if index_bytes > index_memory:
                self._fingerprints.rollover()
            digest = hashlib.sha256()
            size = 0
            while True:
                if check_stop is not None:
                    check_stop()
                chunk = stream.read(self._block_bytes)
                if not chunk:
                    break
                size += len(chunk)
                if size > file_size:
                    raise DataflowError('SOURCE_CHANGED', f'CSV source file changed: {stream.name}')
                digest.update(chunk)
                # Save cumulative boundary proofs while hashing the file once.
                self._fingerprints.write(digest.digest())
                del chunk
            if size != file_size:
                raise DataflowError('SOURCE_CHANGED', f'CSV source file changed: {stream.name}')
            stream.seek(0)
            self._fingerprints.seek(0)
            self.size, self.digest = size, digest.hexdigest()
        except BaseException:
            self.close()
            raise

    def readable(self):
        return True

    def check_version(self):
        self._stream.raw.check_version()

    def readinto(self, buffer):
        target = memoryview(buffer).cast('B')
        if not target:
            return 0
        if self._position == len(self._block):
            self._block = b''
            self._position = 0
            token = self._fingerprints.read(self._DIGEST_BYTES)
            chunk = self._stream.read(self._block_bytes if token else 1)
            if not token and not chunk:
                return 0
            self._consumed_digest.update(chunk)
            if not token or self._consumed_digest.digest() != token:
                raise DataflowError('SOURCE_CHANGED', f'CSV source file changed: {self._stream.name}')
            self._block = chunk
        count = min(len(target), len(self._block) - self._position)
        end = self._position + count
        target[:count] = memoryview(self._block)[self._position:end]
        self._position = end
        return count

    def close(self):
        if not self.closed:
            try:
                fingerprints = getattr(self, '_fingerprints', None)
                if fingerprints is not None:
                    fingerprints.close()
            finally:
                try:
                    self._stream.close()
                finally:
                    super().close()


def _csv_file_entry(path, *, source, bounds, check_stop):
    resolved = Path(path)
    if not resolved.is_file():
        raise DataflowError("INVALID_CONTRACT", f"source file is missing: {path}")
    from demiflow.execution.sources.csv_source import fixed_csv_columns, fixed_csv_options
    options = fixed_csv_options(source)
    columns = None
    with _FixedCsvFile(resolved) as raw, io.BufferedReader(raw) as stream:
        stat = raw._sealed_stat
        if options is None:
            size, digest = _hash_file(
                stream, chunk_bytes=min(1024 * 1024, bounds.max_batch_bytes, bounds.max_resident_bytes),
                check_stop=check_stop)
        else:
            verified = _AuthenticatedCsvInput(stream, bounds=bounds, resident=bounds.max_resident_bytes,
                                              check_stop=check_stop)
            size, digest = verified.size, verified.digest
            with io.BufferedReader(verified) as original:
                columns = fixed_csv_columns(path, options=options, stream=original,
                    record_bytes=bounds.max_control_bytes,
                    workspace_bytes=min(bounds.max_batch_bytes, bounds.max_resident_bytes - verified.workspace_bytes),
                    check_stop=check_stop)
    entry = {"path": str(resolved), "size": size, "sha256": digest,
             "mtime_ns": stat.st_mtime_ns, "inode": stat.st_ino}
    if not resolved.is_absolute():
        # Keep the original spelling in include_paths and pin the worker's read location.
        entry['read_path'] = str(resolved.absolute())
    return entry, columns


def _put_manifest(store: Any, payload: Any, bounds: Bounds) -> ArtifactRef:
    raw = document(payload)
    if len(raw) > bounds.max_control_bytes:
        raise DataflowError("BUDGET_EXCEEDED", "source manifest exceeds control byte budget")
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=_MANIFEST_MEDIA_TYPE)


def _lance_version(source: LanceSource) -> int:
    from demiflow.lance.read import _dataset_version
    from demiflow.lance.storage import open_lance_dataset

    query = source.query
    dataset = open_lance_dataset(query.uri, query.version, query.storage_options)
    return _dataset_version(dataset)


def _datasource_kind(datasource: Datasource) -> str:
    """Classify a custom Datasource; retired queue/delivery adapters are refused.

    D03/D15 removed business queues from the new engine, which never calls
    Datasource.acknowledge. An adapter overriding it carries a claim/delivery
    obligation (queue or its history import) the runtime would silently drop,
    so it is rejected here instead of being read as an ordinary task source.
    """
    if type(datasource).acknowledge is not Datasource.acknowledge:
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                            'Queue/delivery Datasource adapters are retired; use an ordinary Pipeline source')
    return "task"


def snapshot_source(
    source: SourcePlan, *, action: Any, store: Any, bounds: Bounds,
    policy: RuntimePolicy, source_id: str | None = None,
) -> SourceSnapshot:
    """Freeze version/membership with bounded metadata; never list the whole source."""
    if type(policy) is not RuntimePolicy:
        raise DataflowError('INVALID_CONTRACT', 'Source snapshot requires its original runtime policy')
    from demiflow.execution.compiler_support.capabilities import validate_source_request_policy
    validate_source_request_policy(getattr(source, 'request_policy', None))
    action_id = getattr(action, "action_id", None)
    if not isinstance(action_id, str) or not action_id:
        raise DataflowError("INVALID_CONTRACT", "snapshot requires a bound action_id")
    ordinal = _source_ordinal(source, action)
    source_id = source_id or identity(["dataflow-occurrence-v3", action_id, ordinal])
    facts = _source_facts(source)
    fixed_dataset = declared_fixed_dataset_source(source, bounds=bounds)
    manifest_ref: ArtifactRef | None = None

    from .chunk_metadata import source_control_integer
    if isinstance(source, ItemsSource):
        kind, replay, finite = "ItemsSource", "seek", True
        source_control_integer(facts['count'], 'Items count')
        immutable = facts
        from demiflow.execution.sources.literal_source import literal_reference, stage_literal
        reference = literal_reference(source, bounds)
        if reference is not None:
            manifest_ref = stage_literal(source, reference, source_id=source_id,
                                         store=store, bounds=bounds)
    elif isinstance(source, RangeSource):
        if isinstance(source.count, bool) or not isinstance(source.count, int) or source.count < 0:
            raise DataflowError("INVALID_CONTRACT", "range count must be a nonnegative integer")
        kind, replay, finite = "RangeSource", "seek", True
        immutable = facts
    elif isinstance(source, FileSource):
        kind, replay, finite = "FileSource", "seek", True
        declared = None
        if source.format == 'csv':
            check_stop = getattr(getattr(action, 'context', None), 'check_stop', None)
            entries = []
            for path in source.paths:
                entry, declared = _csv_file_entry(path, source=source, bounds=bounds, check_stop=check_stop)
                entries.append(entry)
        else:
            entries = [_file_entry(path) for path in source.paths]
        source_control_integer(len(entries), 'File count')
        manifest_ref = _put_manifest(store, {"files": entries}, bounds)
        immutable = {"kind": "FileSource", "format": source.format,
                     "file_count": len(entries), "manifest_digest": manifest_ref.digest,
                     "options_digest": _options_digest(source.options)}
        from .native_output import file_native_output_declaration
        native_output = file_native_output_declaration(source, entries, bounds=bounds)
        if native_output is not None:
            immutable['native_output_bound'] = native_output
        else:
            from .native_output import file_checkpoint_output_declaration
            checkpoint_output = file_checkpoint_output_declaration(source, entries, bounds=bounds)
            if checkpoint_output is not None:
                immutable['checkpoint_output_bound'] = checkpoint_output
        if declared is not None:
            import pyarrow as pa
            from demiflow.execution.contracts.record_schema import encode, KEY
            immutable[KEY] = encode(pa.schema([(name, pa.string()) for name in declared]), bounds=bounds)
    elif isinstance(source, SqlSource):
        kind, finite = "SqlSource", True
        snapshot_id = source.options.get("snapshot_id")
        keyset = source.options.get("keyset")
        # A DB-API query has no protocol for reopening a fixed database view
        # or seeking a complete ordered key. Text options cannot grant that.
        if snapshot_id is not None or keyset:
            raise DataflowError('UNSUPPORTED_CAPABILITY',
                'SQL snapshot/keyset recovery needs a proven connector; ordinary DB-API has no seek capability')
        replay = 'attempt_only' if policy.required_recovery == 'attempt_only' else 'durable_spool'
        immutable = {"kind": "SqlSource", "sql": source.sql,
                     "snapshot_id": snapshot_id if isinstance(snapshot_id, str) else None,
                     "keyset": list(keyset) if isinstance(keyset, (list, tuple)) else None,
                     "options_digest": _options_digest(source.options)}
    elif isinstance(source, LanceSource):
        kind, replay, finite = "LanceSource", "seek", True
        version = _lance_version(source)
        immutable = {"kind": "LanceSource", "version": version, "query": source.query.to_dict()}
        from .lance_key_source import LanceKeySource
        if type(source) in (LanceSource, LanceKeySource):
            # This is the concrete reader's closed source-position grammar,
            # not an inferred width of arbitrary user cursor values.
            immutable['position_schema'] = ('lance-key-u64-v1' if type(source) is LanceKeySource
                                            else 'lance-scan-v1')
        if isinstance(source.query, LanceScanSpec):
            from dataclasses import replace
            from demiflow.lance.read import lance_scan_schema
            from demiflow.execution.contracts.record_schema import encode, KEY
            immutable[KEY] = encode(lance_scan_schema(replace(source.query, version=version)), bounds=bounds)
    elif isinstance(source, MaterializedSource):
        kind, replay, finite = "MaterializedSource", "seek", True
        source_control_integer(facts['row_count'], 'Materialized row count')
        immutable = facts
        from demiflow.execution.sources.literal_source import literal_reference, stage_literal
        reference = literal_reference(source, bounds)
        if reference is not None:
            manifest_ref = stage_literal(source, reference, source_id=source_id,
                                         store=store, bounds=bounds)
    elif isinstance(source, IterableSource):
        kind, replay, finite = "IterableSource", "attempt_only", False
        immutable = facts
    elif isinstance(source, DatasourceSource):
        kind = _datasource_kind(source.datasource)
        snapshot_identity = source.datasource.snapshot_identity()
        if snapshot_identity is None:
            replay, finite = "attempt_only", False
            immutable = {"kind": "task", "declaration": None}
        else:
            replay, finite = "seek", True
            immutable = {"kind": "task", "declaration": snapshot_identity}
    else:
        raise DataflowError("INVALID_CONTRACT", f"unsupported source plan: {type(source).__name__}")

    # These exact platform readers consume already fixed values. A generic
    # finite/seek connector may still wait for a downstream callback, so those
    # two declarations alone cannot authorize completing it before consumers.
    from demiflow.execution.sources.materialized_input import InputMaterializedHandle
    if (type(source) in (ItemsSource, RangeSource)
            or type(source) is MaterializedSource and type(source.handle) is InputMaterializedHandle):
        immutable = {**immutable, 'independent_completion': True}

    if fixed_dataset is not None:
        immutable = {**immutable, 'fixed_dataset_source': dict(fixed_dataset)}
    snapshot = SourceSnapshot(
        source_id=source_id, kind=_canonical_kind(kind), immutable_identity=immutable,
        finite=finite, replay=replay, manifest_ref=manifest_ref,
    )
    if fixed_dataset is not None:
        validate_fixed_dataset_snapshot(snapshot, declaration=fixed_dataset)
    return snapshot


# Engine-managed integer fields of built-in split locators/start cursors.
# Opaque connector fields (SQL keys, Lance version/fragment ids) are excluded.
_LOCATOR_COUNTERS = ('start', 'end', 'file_index', 'partition_index', 'task_index', 'task_count',
                     'planning_parallelism', 'start_position')
_CURSOR_COUNTERS = ('next', 'index', 'file_index', 'record_index', 'row_offset')


def _split(source_id: str, locator: Mapping[str, Any], start_cursor: Mapping[str, Any],
           *, estimated_bytes: int | None, required_domain: str) -> SourceSplit:
    from .chunk_metadata import source_control_integer
    locator = dict(locator)
    for name in _LOCATOR_COUNTERS:
        if name in locator:
            source_control_integer(locator[name], 'Split locator ' + name)
    if type(locator.get('partition')) in (int, bool):
        source_control_integer(locator['partition'], 'Split locator partition')
    for name in _CURSOR_COUNTERS:
        if name in start_cursor:
            source_control_integer(start_cursor[name], 'Split start ' + name)
    return SourceSplit(
        split_id=identity([source_id, locator]), source_id=source_id, locator=locator,
        start_cursor=dict(start_cursor), estimated_bytes=estimated_bytes,
        required_domain=required_domain,
    )


def _partition_ranges(count: int, target_partitions: int) -> list[tuple[int, int]]:
    """Half-open ranges covering [0, count); an empty source keeps one range."""
    from .chunk_metadata import source_control_integer
    source_control_integer(count, 'Split row count')
    source_control_integer(target_partitions, 'Split target partitions')
    if target_partitions < 1:
        raise DataflowError('INVALID_CONTRACT', 'Split target partitions must be positive')
    if count == 0:
        return [(0, 0)]
    parts = min(target_partitions, count)
    # Ceiling by quotient/remainder: never forms count + parts - 1.
    step, remainder = divmod(count, parts)
    step += bool(remainder)
    return [(start, min(start + step, count)) for start in range(0, count, step)]


def plan_source_splits(
    snapshot: SourceSnapshot, source: SourcePlan, *, target_partitions: int, bounds: Bounds,
    required_domain: str,
) -> tuple[SourceSplit, ...]:
    """Build bounded splits with stable start cursors; reads stay on the worker."""
    if (type(target_partitions) is not int or target_partitions <= 0
            or target_partitions > CONTROL_INT_MAX):
        raise DataflowError("INVALID_CONTRACT", "target_partitions must be a positive control integer")
    if target_partitions > bounds.max_partitions:
        raise DataflowError("BUDGET_EXCEEDED", "target_partitions exceeds partition budget")
    source_id = snapshot.source_id
    kind = _canonical_kind(snapshot.kind)
    domain = required_domain
    from demiflow.execution.contracts.recovery_contract import identifier
    identifier(domain)

    if kind in ("items", "materialized"):
        count = snapshot.immutable_identity.get("count")
        if count is None:
            count = snapshot.immutable_identity.get("row_count")
        if type(count) is not int or not 0 <= count <= CONTROL_INT_MAX:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Sealed materialized source has no finite row count')
        ranges = _partition_ranges(count, target_partitions)
        if kind == 'materialized':
            from .materialized_input import balance_input_ranges
            ranges = balance_input_ranges(source, ranges, bounds=bounds)
        splits = []
        for index, (start, end) in enumerate(ranges):
            splits.append(_split(source_id, {"partition": index, "start": start, "end": end},
                                 {"index": start}, estimated_bytes=None, required_domain=domain))
        return tuple(splits)
    if kind == "range":
        from .chunk_metadata import source_control_integer
        count = source_control_integer(snapshot.immutable_identity.get("count"), 'Sealed range count',
                                       history=True)
        splits = []
        for index, (start, end) in enumerate(_partition_ranges(count, target_partitions)):
            splits.append(_split(source_id, {"partition": index, "start": start, "end": end},
                                 {"next": start}, estimated_bytes=None, required_domain=domain))
        return tuple(splits)
    if kind == "file":
        paths = list(source.paths) if isinstance(source, FileSource) else []
        if (len(paths) > CONTROL_INT_MAX
                or len(paths) != snapshot.immutable_identity.get('file_count')):
            raise DataflowError('SOURCE_CHANGED', 'File declaration differs from its sealed file count')
        if not paths:
            return (_split(source_id, {"file_index": 0, "empty": True},
                           {"file_index": 0, "record_index": 0},
                           estimated_bytes=0, required_domain=domain),)
        return tuple(
            _split(source_id, {"file_index": index}, {"file_index": index, "record_index": 0},
                   estimated_bytes=None, required_domain=domain)
            for index in range(len(paths))
        )
    if kind == "lance":
        if isinstance(source, LanceSource) and isinstance(source.query, LanceScanSpec) and source.query.limit is None:
            from demiflow.lance.read import plan_lance_scan_partitions

            version = int(snapshot.immutable_identity["version"])
            from dataclasses import replace

            exact = replace(source.query, version=version)
            partitions = plan_lance_scan_partitions(exact, target_partitions=target_partitions)
            splits = []
            for partition in partitions:
                locator = {"partition_index": partition.partition_index,
                           "fragment_ids": list(partition.fragment_ids), "version": version}
                first = partition.fragment_ids[0] if partition.fragment_ids else 0
                splits.append(_split(source_id, locator,
                                     {"version": version, "fragment_id": first, "row_offset": 0},
                                     estimated_bytes=None, required_domain=domain))
            return tuple(splits)
        return (_split(source_id, {"partition_index": 0, "global_query": True},
                       {"version": int(snapshot.immutable_identity["version"]),
                        "fragment_id": 0, "row_offset": 0},
                       estimated_bytes=None, required_domain=domain),)
    if kind == "sql":
        immutable = snapshot.immutable_identity
        return (_split(source_id, {"partition": "0"},
                       {"snapshot_id": immutable.get("snapshot_id"), "partition": "0", "last_key": None},
                       estimated_bytes=None, required_domain=domain),)
    if kind == "datasource":
        if not isinstance(source, DatasourceSource):
            raise DataflowError('INVALID_CONTRACT', 'Datasource split requires its original declaration')
        from .task_plan import planned_tasks
        tasks, bindings, digest = planned_tasks(source, target_partitions, bounds=bounds)
        common = dict(planning_parallelism=target_partitions, task_count=len(tasks), task_plan_digest=digest)
        if not tasks:
            return (_split(source_id, dict(common, task_index=0, empty=True,
                           task_binding=None, start_position=0), {"index": 0},
                           estimated_bytes=None, required_domain=domain),)
        return tuple(_split(source_id, dict(common, task_index=index, empty=False,
                     task_binding=bindings[index], start_position=task.start_position),
                     {"index": task.start_position}, estimated_bytes=None, required_domain=domain)
                     for index, task in enumerate(tasks))
    if kind == "iterable":
        return (_split(source_id, {"partition": 0}, {"index": 0},
                       estimated_bytes=None, required_domain=domain),)
    raise DataflowError("INVALID_CONTRACT", f"unknown source kind: {kind}")


def _source_file_manifest(value, *, bounds):
    """Validate the original file manifest; filesystem names are not roots."""
    from demiflow.execution.contracts.record_codec import _digest, _json_shape
    fields = {'path', 'size', 'sha256', 'mtime_ns', 'inode'}
    if (type(bounds) is not Bounds or type(value) is not dict or set(value) != {'files'}
            or type(value['files']) is not list):
        raise DataflowError('CORRUPT_ARTIFACT', 'source file manifest has an unknown shape')
    if len(value['files']) > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'source file manifest exceeds its control budget')
    for entry in value['files']:
        if (type(entry) is not dict or set(entry) not in (fields, fields | {'read_path'})
                or type(entry['path']) is not str or not entry['path']
                or 'read_path' in entry and (type(entry['read_path']) is not str or not entry['read_path'])
                or any(type(entry[key]) is not int for key in ('size', 'mtime_ns', 'inode'))
                or entry['size'] < 0 or entry['inode'] < 0):
            raise DataflowError('CORRUPT_ARTIFACT', 'source file entry has an unknown shape')
        _digest(entry['sha256'], 'Source file digest')
    _json_shape(value, bounds.max_control_bytes)
    return value


def source_manifest_material_refs(value, *, bounds):
    """Project only the original source-owned material fields for module 14."""
    from .literal_source import SCHEMA, literal_manifest_root
    if type(value) is dict and value.get('schema') == SCHEMA:
        return (literal_manifest_root(value, bounds=bounds),)
    _source_file_manifest(value, bounds=bounds)
    return ()


def _read_source_manifest(snapshot, *, store, bounds):
    """One complete store read; the 14 store verifies size/digest to EOF.

    No separate inspect precedes it and the same bytes are not hashed again.
    The length is still bound by its reference and the control ceiling.
    """
    ref = snapshot.manifest_ref
    if ref is None:
        raise DataflowError("SOURCE_CHANGED", "source manifest artifact is unavailable")
    if ref.size_bytes > bounds.max_control_bytes:
        raise DataflowError("BUDGET_EXCEEDED", "source manifest exceeds max_control_bytes")
    try:
        raw = b"".join(store.read(ref, max_bytes=bounds.max_control_bytes))
    except (KeyError, FileNotFoundError) as exc:
        raise DataflowError("SOURCE_CHANGED", "source manifest artifact is unavailable") from exc
    if len(raw) != ref.size_bytes:
        raise DataflowError("CORRUPT_ARTIFACT", "source manifest size mismatch")
    value = json.loads(raw.decode("utf-8"))
    return _source_file_manifest(value, bounds=bounds) if snapshot.kind == 'file' else value


def open_csv_split(snapshot, plan, *, index, empty, services):
    """Verify the sealed CSV declaration and this worker's one file."""
    facts = snapshot.immutable_identity
    ref = snapshot.manifest_ref
    if (facts.get('format') != 'csv' or plan.format != 'csv'
            or _options_digest(plan.options) != facts.get('options_digest')
            or ref is None or facts.get('manifest_digest') != ref.digest):
        raise DataflowError("SOURCE_CHANGED", "CSV declaration differs from its snapshot")
    files = _read_source_manifest(snapshot, store=services.store, bounds=services.bounds)['files']
    if not len(files) == facts.get('file_count') == len(plan.paths):
        raise DataflowError("SOURCE_CHANGED", "CSV file count differs from its snapshot")
    if type(empty) is not bool:
        raise DataflowError("INVALID_CONTRACT", "CSV split empty marker must be a boolean")
    if empty and not files and index == 0:
        return None, None
    if empty or not 0 <= index < len(files):
        raise DataflowError("INVALID_CONTRACT", "CSV split outside the sealed file range")
    entry = files[index]
    if str(Path(plan.paths[index])) != entry['path']:
        raise DataflowError("SOURCE_CHANGED", "CSV file path differs from its snapshot")
    path = entry.get('read_path', entry['path'])
    try:
        if not Path(path).is_file():
            raise FileNotFoundError(path)
        stream = io.BufferedReader(_FixedCsvFile(path))
    except FileNotFoundError as exc:
        raise DataflowError("SOURCE_CHANGED", f"CSV source file is missing: {path}") from exc
    try:
        from demiflow.execution.contracts.dataflow import stage_resident_bytes
        from demiflow.execution.contracts.record_codec import resident_limit
        bounds = services.bounds
        resident = resident_limit(bounds, stage_resident_bytes(getattr(services, 'assignment', None)))
        verified = _AuthenticatedCsvInput(stream, bounds=bounds, resident=resident,
                                          check_stop=services.check_stop)
        if verified.digest != entry['sha256'] or verified.size != entry['size']:
            verified.close()
            raise DataflowError("SOURCE_CHANGED", f"CSV source file changed: {path}")
        return path, io.BufferedReader(verified)
    except BaseException:
        stream.close()
        raise


def verify_source_snapshot(snapshot: SourceSnapshot, split: SourceSplit, *, store: Any, bounds: Bounds,
                           _content_by_reader: bool = False) -> None:
    """Validate the fixed version/config and only the given split's read range.

    Source/split identity, locator shape and every managed position are
    checked before any read. File content is re-proven only for files inside
    ``split``; unrelated files of the source are never re-hashed by a worker.
    ``_content_by_reader`` is the internal open_source_reader path where the
    FileReader proves that same split file on the descriptor it then reads,
    so the proof is made once rather than twice.
    """
    if not isinstance(snapshot.source_id, str) or len(snapshot.source_id) != 64:
        raise DataflowError("INVALID_CONTRACT", "snapshot source_id is not a sha256 hex identity")
    if snapshot.replay not in _REPLAY_KINDS:
        raise DataflowError("INVALID_CONTRACT", f"unknown replay mode: {snapshot.replay}")
    if not isinstance(snapshot.immutable_identity, Mapping):
        raise DataflowError("INVALID_CONTRACT", "snapshot immutable_identity must be a mapping")
    if 'fixed_dataset_source' in snapshot.immutable_identity:
        validate_fixed_dataset_snapshot(snapshot,
            declaration=snapshot.immutable_identity['fixed_dataset_source'])
    from demiflow.execution.compiler_support.capabilities import validate_source_request_policy
    validate_source_request_policy(snapshot.immutable_identity.get('request_policy'))
    kind = _canonical_kind(snapshot.kind)
    if kind not in ("items", "range", "file", "sql", "lance",
                    "materialized", "iterable", "datasource"):
        raise DataflowError("INVALID_CONTRACT", f"unknown source kind: {kind}")
    if (type(split) is not SourceSplit or split.source_id != snapshot.source_id
            or split.split_id != identity([snapshot.source_id, thaw_record_value(split.locator)])):
        raise DataflowError("INVALID_CONTRACT", "source verification requires this snapshot's split")
    _verify_split_positions(snapshot, kind, split)

    if kind in ('items', 'materialized') and snapshot.manifest_ref is not None:
        # Literal data is authenticated lazily by the reader under the worker's
        # shared codec grant, before any row or user effect is exposed.
        from demiflow.execution.sources.literal_source import MEDIA
        if snapshot.manifest_ref.media_type != MEDIA:
            raise DataflowError('CORRUPT_ARTIFACT', 'literal source manifest media differs')
        return
    if snapshot.manifest_ref is not None:
        manifest = _read_source_manifest(snapshot, store=store, bounds=bounds)
        if kind == "file":
            expected = snapshot.immutable_identity.get("manifest_digest")
            if expected != snapshot.manifest_ref.digest:
                raise DataflowError("SOURCE_CHANGED", "source manifest binding changed")
            files = manifest.get("files")
            if type(files) is not list or len(files) != snapshot.immutable_identity.get("file_count"):
                raise DataflowError("SOURCE_CHANGED", "source manifest membership changed")
            if split.locator.get('empty', False) is True:
                if files:
                    raise DataflowError("INCOMPATIBLE_HISTORY", "empty file split names a nonempty manifest")
                selected = ()
            else:
                index = split.locator['file_index']
                if not index < len(files):
                    raise DataflowError("INCOMPATIBLE_HISTORY", "file split lies outside its sealed manifest")
                selected = () if _content_by_reader else (files[index],)
            for entry in selected:
                stream = open_verified_file(entry.get("read_path", entry["path"]), entry,
                    chunk=max(1, min(1 << 20, bounds.max_row_bytes)), admit=lambda peak: None,
                    check_stop=lambda: None)
                stream.close()
    if kind == "lance":
        from demiflow.lance.storage import open_lance_dataset

        query = snapshot.immutable_identity.get("query", {})
        version = snapshot.immutable_identity.get("version")
        try:
            dataset = open_lance_dataset(query.get("uri"), version,
                                         tuple(query.get("storage_options", {}).items()))
            present = {int(fragment.fragment_id) for fragment in dataset.get_fragments()}
        except Exception as exc:
            raise DataflowError("SOURCE_CHANGED", f"Lance fixed version is unreadable: {exc}") from exc
        # The exact version and every fragment of this split must exist; an
        # 08 probe of the deployment domain does not replace this range check.
        missing = [f for f in split.locator.get('fragment_ids', ()) if f not in present]
        if missing:
            raise DataflowError("SOURCE_CHANGED", f"Lance fixed fragment is missing: {missing[0]}")


def _verify_split_positions(snapshot, kind, split):
    """Check one split's locator grammar and managed positions before reads.

    A split read back from history with an unknown or out-of-range locator is
    incompatible history; it is never interpreted as the whole source.
    """
    from .chunk_metadata import source_control_integer
    locator = thaw_record_value(split.locator)
    def bad(message):
        raise DataflowError('INCOMPATIBLE_HISTORY', message)
    if type(locator) is not dict:
        bad('Source split locator is not a mapping')
    facts = snapshot.immutable_identity
    if kind in ('items', 'materialized', 'range'):
        # start/end define the range; partition is only an optional label.
        if not {'start', 'end'} <= set(locator) <= {'partition', 'start', 'end'}:
            bad('Range split locator has an unknown shape')
        for name in locator:
            source_control_integer(locator[name], 'Split ' + name, history=True)
        count = facts.get('count', facts.get('row_count'))
        if type(count) is not int or not locator['start'] <= locator['end'] <= count:
            bad('Range split lies outside its sealed count')
    elif kind == 'file':
        if set(locator) not in ({'file_index'}, {'file_index', 'empty'}):
            bad('File split locator has an unknown shape')
        source_control_integer(locator['file_index'], 'File split ordinal', history=True)
        if 'empty' in locator and (locator['empty'] is not True or locator['file_index'] != 0):
            bad('Empty file split has an unknown shape')
    elif kind == 'lance':
        if locator.get('global_query') is True:
            if set(locator) != {'partition_index', 'global_query'}:
                bad('Global Lance split locator has an unknown shape')
        elif set(locator) != {'partition_index', 'fragment_ids', 'version'}:
            bad('Lance split locator has an unknown shape')
        source_control_integer(locator['partition_index'], 'Lance split partition', history=True)
        if 'version' in locator and (type(locator['version']) is not int
                                     or locator['version'] != facts.get('version')):
            bad('Lance split version differs from its fixed snapshot')
        fragments = locator.get('fragment_ids', ())
        if (type(fragments) not in (list, tuple) or len(set(fragments)) != len(fragments)
                or any(type(f) is not int or f < 0 for f in fragments)):
            bad('Lance split fragments are not unique native fragment ids')
    elif kind == 'sql':
        # The built-in DB-API reader has only direct attempt reads or a
        # complete spool; no sealed text can claim a seek capability.
        if (snapshot.replay not in ('attempt_only', 'durable_spool')
                or facts.get('snapshot_id') is not None or facts.get('keyset')):
            bad('SQL snapshot claims a capability its reader does not have')
    elif kind == 'iterable':
        if snapshot.replay != 'attempt_only' or snapshot.finite is not False:
            bad('Iterable source snapshot claims replay it cannot provide')
    elif kind == 'datasource':
        for name in ('task_index', 'task_count', 'planning_parallelism', 'start_position'):
            if name not in locator:
                bad('Task split lacks its original ' + name)
            source_control_integer(locator[name], 'Task split ' + name, history=True)
        if locator['task_count'] and locator['task_index'] >= locator['task_count']:
            bad('Task split index is outside its sealed task count')


def spool_record(
    record: Record, *, split_id: str, sequence: int, store: Any, bounds: Bounds,
) -> ArtifactRef:
    """Persist a one-shot record before publication; content-addressed and idempotent."""
    if record.payload_ref is not None:
        return record.payload_ref
    if record.inline is None:
        raise DataflowError("INVALID_CONTRACT", "spool record has neither inline payload nor ref")
    from demiflow.execution.contracts.record_codec import _encode_payload
    raw = _encode_payload(record.inline, max_bytes=bounds.max_row_bytes)
    if len(raw) > bounds.max_row_bytes:
        raise DataflowError("BUDGET_EXCEEDED", "spool record exceeds row byte budget")
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=_RECORD_MEDIA_TYPE)


def _resolve_reader(reader_symbol: str) -> type:
    from demiflow.execution.sources import source_readers

    prefix = "demiflow.execution.sources.source_readers:"
    if not reader_symbol.startswith(prefix):
        raise DataflowError("INVALID_CONTRACT", f"reader symbol outside source_readers: {reader_symbol}")
    name = reader_symbol[len(prefix):]
    reader = getattr(source_readers, name, None)
    if reader is None or not isinstance(reader, type):
        raise DataflowError("INVALID_CONTRACT", f"unknown reader symbol: {reader_symbol}")
    return reader


def _source_material_refs(snapshot, *, cursor, building, ready_refs, restored_window, restore_frontier):
    """Typed ArtifactRefs an open may read; no business JSON scan and no I/O."""
    refs = []
    def add(ref):
        if type(ref) is ArtifactRef:
            refs.append(ref)
    def add_cursor(value):
        if type(value) is SourceCursor:
            for ref in value.pending_refs:
                add(ref)
            add(value.lease_ref)
    def add_chunk(chunk):
        if chunk is not None and hasattr(chunk, 'input_ref'):
            add(chunk.input_ref)
            add_cursor(chunk.start_cursor)
            add_cursor(chunk.end_cursor)
    add(snapshot.manifest_ref)
    add_cursor(cursor)
    add_chunk(building)
    for ref in (ready_refs if type(ready_refs) is tuple else ()):
        add(ref)
    for chunk in (restored_window if type(restored_window) is tuple else ()):
        add_chunk(chunk)
    if restore_frontier is not None:
        for value in (*restore_frontier.completed.values(), *restore_frontier.retained_deliveries.values()):
            add(value)
            add_chunk(getattr(value, 'chunk', None))
        for value in restore_frontier.source_cursors:
            add_cursor(value)
        for chunk in restore_frontier.building_chunks:
            add_chunk(chunk)
        for work in restore_frontier.ready_work:
            for ref in work.input_refs:
                add(ref)
            add_chunk(work.chunk)
    return refs


def _check_store_domains(snapshot, services, *, cursor, building, ready_refs, restored_window,
                         restore_frontier):
    """Current store and every typed material ref lie in the host's store domain.

    The store domain is the original store_id (08 HostDescriptor.store_domains,
    09 host_store_domains). A ref from another store is refused under the
    original single-store rule; nothing is inferred from source domains.
    """
    domains = getattr(services, 'host_store_domains', None)
    store_id = getattr(getattr(services, 'store', None), 'store_id', None)
    if type(domains) is not tuple or type(store_id) is not str or store_id not in domains:
        raise DataflowError('FENCED', 'Actual worker host lacks the current artifact store domain')
    for ref in _source_material_refs(snapshot, cursor=cursor, building=building, ready_refs=ready_refs,
                                     restored_window=restored_window, restore_frontier=restore_frontier):
        if ref.store_id != store_id:
            raise DataflowError('FENCED', 'Source material belongs to another artifact store')


class SourceOpenOwnership:
    """Local lifecycle owner of one ``open_source_reader`` call.

    It is not a persisted DTO and grants no resource. ``open_source_reader``
    hands it to the caller's ``register_opening`` exactly once, before any
    source verification I/O, reader construction, first-chunk view or wrapper
    side effect. It keeps every partially built object (reader, first-chunk
    view store, partial wrapper) so the caller can always finish cleanup via
    ``close()``, which retries only the parts still open. ``reader`` and
    ``chunk_reader`` stay None until the open succeeded and they are installed.
    """
    __slots__ = ('_reader', '_chunk', '_views', '_done', '_installed', '_closed')

    def __init__(self) -> None:
        self._reader = None
        self._chunk = None
        self._views = []
        self._done = set()
        self._installed = False
        self._closed = False

    @property
    def reader(self):
        """The original reader once successfully opened, else None."""
        return self._reader if self._installed else None

    @property
    def chunk_reader(self):
        """The chunk wrapper once successfully installed, else None."""
        return self._chunk if self._installed else None

    @property
    def cleanup_complete(self) -> bool:
        return self._closed

    def _adopt_reader(self, reader) -> None:
        self._reader = reader

    def _adopt_view(self, store) -> None:
        self._views.append(store)

    def _adopt_chunk(self, wrapper) -> None:
        self._chunk = wrapper

    def _install(self) -> None:
        self._installed = True

    def close(self) -> None:
        """Stop and clean every owned object; retry only what is still open.

        The wrapper (installed or partial) closes its reader, blocks and its
        view; otherwise the reader closes alone. A first-chunk view store is
        closed separately unless the closed wrapper already owned that same
        object. The first error is raised after every part was attempted.
        """
        if self._closed:
            return
        first = None
        owners = []
        if self._chunk is not None:
            owners.append(('chunk', self._chunk))
        elif self._reader is not None:
            owners.append(('reader', self._reader))
        handled = ()
        if self._chunk is not None:
            handled = (getattr(self._chunk, '_view', None),)
        for index, store in enumerate(self._views):
            if not any(store is other for other in handled):
                owners.append((('view', index), store))
        for key, owner in owners:
            if key in self._done:
                continue
            try:
                owner.close()
            except BaseException as error:
                if first is None:
                    first = error
                else:
                    first.add_note('Additional source open cleanup failed: ' + type(error).__name__)
                continue
            self._done.add(key)
        if first is not None:
            raise first
        self._closed = True


def open_source_reader(
    snapshot: SourceSnapshot, split: SourceSplit, *, cursor: SourceCursor | None,
    services: RuntimeServices, register_opening, chunk_policy=None, put_peer=None,
    next_chunk_ordinal=0, consumed_through=-1, building=None, ready_refs=(),
    restored_window=(), restore_frontier=None,
) -> SourceReader:
    """Assemble the frozen reader from the single source registry, verified by domain.

    ``register_opening`` receives this call's ``SourceOpenOwnership`` once,
    before any side effect; if it raises, nothing is opened. On failure the
    owner is closed once here and stays registered (and retryable) with the
    caller when that cleanup itself failed.
    """
    if not callable(register_opening):
        raise DataflowError('INVALID_CONTRACT', 'Source open requires its opening registration callback')
    opening = SourceOpenOwnership()
    register_opening(opening)
    try:
        result = _open_source_reader(snapshot, split, cursor=cursor, services=services,
            opening=opening, chunk_policy=chunk_policy, put_peer=put_peer,
            next_chunk_ordinal=next_chunk_ordinal, consumed_through=consumed_through,
            building=building, ready_refs=ready_refs, restored_window=restored_window,
            restore_frontier=restore_frontier)
    except BaseException as error:
        try:
            opening.close()
        except BaseException as cleanup:
            error.add_note('Source open cleanup failed: ' + type(cleanup).__name__)
        raise
    opening._install()
    return result


def _open_source_reader(
    snapshot, split, *, cursor, services, opening, chunk_policy, put_peer,
    next_chunk_ordinal, consumed_through, building, ready_refs,
    restored_window, restore_frontier,
):
    """Body of open_source_reader; every built object is adopted by ``opening``."""
    from demiflow.planning.dataflow_registry import source_registry
    from demiflow.execution.compiler_support.capabilities import validate_source_request_policy
    validate_source_request_policy(snapshot.immutable_identity.get('request_policy'))
    program = services.programs.get(snapshot.source_id)
    if program is not None:
        validate_source_request_policy(getattr(program.value, 'request_policy', None))
    # These are the actual host facts carried from08 through09, independently
    # of the requested split. Check before verification, chunk restore reads,
    # decoder construction or any source/store access.
    if split.source_id != snapshot.source_id:
        raise DataflowError("INVALID_CONTRACT", "split belongs to another source")
    if split.split_id != identity([snapshot.source_id, thaw_record_value(split.locator)]):
        raise DataflowError("INVALID_CONTRACT", "split_id does not match its locator")
    domains = getattr(services, 'host_source_domains', None)
    if type(domains) is not tuple or split.required_domain not in domains:
        raise DataflowError('FENCED', 'Actual worker host lacks the fixed source access domain')
    # M05-K1-4: the actual host's artifact store domains (16 host_store_domains,
    # from 08's verified HostDescriptor through 09) must cover the current
    # store and every typed material ref this open may read, all before any
    # verify, restore read, adapter construction or body read.
    _check_store_domains(snapshot, services, cursor=cursor, building=building,
                         ready_refs=ready_refs, restored_window=restored_window,
                         restore_frontier=restore_frontier)
    if chunk_policy is not None:
        from .chunk_reader import validate_chunk_source_open
        validate_chunk_source_open(snapshot, split, chunk_policy, bounds=services.bounds,
            next_chunk_ordinal=next_chunk_ordinal, consumed_through=consumed_through, put_peer=put_peer,
            restored_window=restored_window, restore_frontier=restore_frontier, building=building,
            cursor=cursor, store=services.store)

    # Every FileReader verifies the manifest binding and proves its assigned
    # file's content on the very descriptor it then reads, under this work's
    # grant; a worker opening one split never re-hashes unrelated files.
    reader_kind = _canonical_kind(snapshot.kind)
    verify_source_snapshot(snapshot, split, store=services.store, bounds=services.bounds,
                           _content_by_reader=reader_kind == 'file')
    registry = source_registry()
    # Snapshot versions preserve their original class-name kind. The registry
    # names reader capabilities; translate only this closed vocabulary.
    definition = registry.get(reader_kind)
    if definition is None:
        raise DataflowError("INVALID_CONTRACT", f"no registered reader for kind: {snapshot.kind}")
    reader_class = _resolve_reader(definition.reader_symbol)
    reader = reader_class(snapshot, services=services)
    opening._adopt_reader(reader)
    if chunk_policy is not None:
        from .chunk_reader import SourceChunkReader, source_chunk_view
        split_ordinal = chunk_policy.source_split_ids.index(split.split_id)
        full = (restore_frontier is not None and chunk_policy.handoff_mode == 'durable_incremental'
                and next_chunk_ordinal - consumed_through - 1 >= chunk_policy.max_pending_chunks)
        if chunk_policy.handoff_mode == 'durable_incremental' and not full:
            # The first chunk's scope is attached after scope authentication
            # and before reader.open/_setup can write; the store is adopted
            # at once, so a failing bind or open still leaves it closable.
            start = (building.start_cursor if building is not None else cursor or
                SourceCursor(split.split_id, split.start_cursor, 0, False, None, ()))
            view = source_chunk_view(services, chunk_policy, split, split_ordinal=split_ordinal,
                                     chunk_ordinal=next_chunk_ordinal, start=start)
            opening._adopt_view(view.store)
            reader.bind_chunk_services(view)
        if full:
            reader.restore_chunk_position(split, cursor)
        else:
            reader.open(split, cursor)
        # The original work services stay the base for every later chunk.
        return SourceChunkReader(reader, split, split_ordinal=split_ordinal,
            policy=chunk_policy, services=services, put_peer=put_peer,
            next_chunk_ordinal=next_chunk_ordinal, consumed_through=consumed_through,
            building=building, ready_refs=ready_refs, opening=opening)
    reader.open(split, cursor)
    return reader


__all__ = [
    "snapshot_source", "plan_source_splits", "open_source_reader", "SourceOpenOwnership",
    "verify_source_snapshot", "spool_record",
]
