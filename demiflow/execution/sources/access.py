"""Passive access facts for an already frozen source; never execute a reader."""
import json
import os
from pathlib import Path, PurePosixPath
import stat
import time

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import identity
from ..storage.objects import _no_symlink


def _check(deadline):
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Source access probe exhausted its original deadline')


def _file_manifest(snapshot, store, bounds):
    from ..contracts.record_codec import raw_workspace
    from ..contracts.dataflow_codec import _no_duplicate_keys, _reject_constant
    ref = snapshot.manifest_ref
    if (ref is None or ref.digest != snapshot.immutable_identity.get('manifest_digest')
            or ref.size_bytes > bounds.max_control_bytes):
        raise DataflowError('SOURCE_CHANGED', 'Source access lacks its original file manifest')
    if ref.size_bytes > bounds.max_resident_bytes // 2:
        raise DataflowError('BUDGET_EXCEEDED', 'Source access manifest has no original raw workspace')
    raw = bytearray(ref.size_bytes)
    store.read_into(ref, raw)
    if len(raw) + raw_workspace(raw, typed=False) > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Source access manifest exceeds resident allowance')
    value = json.loads(raw, object_pairs_hook=_no_duplicate_keys, parse_constant=_reject_constant)
    if (type(value) is not dict or set(value) != {'files'} or type(value['files']) is not list
            or len(value['files']) != snapshot.immutable_identity.get('file_count')
            or len(value['files']) > bounds.max_partitions):
        raise DataflowError('SOURCE_CHANGED', 'Source access file manifest topology differs')
    return value['files']


def source_access_scope(snapshot, *, store, bounds):
    """Stable access scope excludes content version and the candidate host list."""
    if snapshot.kind == 'file':
        files = _file_manifest(snapshot, store, bounds)
        paths = []
        for entry in files:
            path = entry.get('path')
            if type(path) is not str or not Path(path).is_absolute() or '..' in Path(path).parts:
                raise DataflowError('INVALID_CONTRACT', 'Source access requires original absolute paths')
            paths.append(path)
        return identity(['source-file-access-v1', sorted(set(paths))])
    if snapshot.kind == 'lance':
        from demiflow.lance.storage import storage_fingerprint
        query = snapshot.immutable_identity['query']
        return identity(['source-lance-access-v1', storage_fingerprint(query['uri'],
                        tuple(query.get('storage_options', {}).items()))])
    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Source has no passive filesystem declaration')


def _read_byte(path, *, store, expected_size=None):
    _no_symlink(path)
    with store.file_slots(1):
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            facts = os.fstat(fd)
            if not stat.S_ISREG(facts.st_mode) or (expected_size is not None and facts.st_size != expected_size):
                raise DataflowError('SOURCE_CHANGED', 'Source access file type or frozen extent differs')
            if facts.st_size and len(os.read(fd, 1)) != 1:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Source host cannot read original file')
        finally:
            os.close(fd)


def probe_source_access(snapshot, *, store, bounds, deadline):
    """Inspect every original file/fragment through its native storage adapter.

    Only metadata and one byte per nonempty file are read. Unknown external,
    overlay or stable row-ID layouts fail closed; they do not earn a partial
    proof. Actual split readers retain responsibility for content validation.
    """
    _check(deadline)
    scope = source_access_scope(snapshot, store=store, bounds=bounds)
    checked = 0
    if snapshot.kind == 'file':
        for entry in _file_manifest(snapshot, store, bounds):
            _check(deadline)
            _read_byte(Path(entry['path']), store=store, expected_size=entry['size'])
            checked += 1
    elif snapshot.kind == 'lance':
        from demiflow.lance.storage import open_lance_dataset, normalize_lance_uri
        from demiflow.lance.preview import _local_layout
        facts = snapshot.immutable_identity
        query = facts['query']
        uri = normalize_lance_uri(query['uri'])
        local = '://' not in uri
        root = _local_layout(uri) if local else None
        session = None
        if not local:
            from lance.file import LanceFileSession
            session = LanceFileSession(uri, storage_options=dict(query.get('storage_options', {})))
        # Bound the original version manifest before native metadata materializes.
        # Unknown remote range/manifest layouts earn no complete access proof.
        maximum = min(bounds.max_control_bytes, bounds.max_resident_bytes // 64)
        found = False
        for name in (f"{facts['version']}.manifest", f"{2**64 - 1 - facts['version']:020d}.manifest"):
            _check(deadline)
            if local:
                path = root / '_versions' / name
                if not path.exists():
                    continue
                _no_symlink(path)
                info = path.stat()
                if not stat.S_ISREG(info.st_mode) or info.st_size > maximum:
                    raise DataflowError('BUDGET_EXCEEDED', 'Lance access manifest exceeds its original metadata allowance')
                _read_byte(path, store=store, expected_size=info.st_size)
            else:
                path = '_versions/' + name
                with store.file_slots(1):
                    if not session.contains(path):
                        continue
                    try:
                        raw = session.read_range(path, 0, maximum + 1)
                    except Exception as error:
                        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Lance provider cannot bound its version manifest') from error
                if len(raw) > maximum:
                    raise DataflowError('BUDGET_EXCEEDED', 'Lance access manifest exceeds its original metadata allowance')
            found = True
            break
        if not found:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Host lacks the original Lance version manifest')
        from demiflow.errors import LanceResourceNotFound, LanceUnavailable, LanceExecutionError
        try:
            dataset = open_lance_dataset(uri, facts['version'], tuple(query.get('storage_options', {}).items()),
                index_cache_size_bytes=0, metadata_cache_size_bytes=min(bounds.max_control_bytes, bounds.max_resident_bytes))
        except (LanceResourceNotFound, LanceUnavailable, LanceExecutionError) as error:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Host cannot open the fixed Lance source') from error
        if dataset.version != facts['version']:
            raise DataflowError('SOURCE_CHANGED', 'Lance access version changed')
        # The native manifest is already bounded by its cache; no row scanner
        # or payload decoder is constructed by this metadata-only operation.
        # 12 K14-1: the connector's bounded fact port (count only, no scan).
        from demiflow.lance.read import lance_fragment_count
        lance_fragment_count(dataset, bounds=bounds)
        fragments = dataset.get_fragments()
        def read(directory, value):
            nonlocal checked
            _check(deadline)
            checked += 1
            if checked > bounds.max_nodes:
                raise DataflowError('BUDGET_EXCEEDED', 'Lance access file topology exceeds its bound')
            path = PurePosixPath(value)
            if (path.is_absolute() or '..' in path.parts or ':' in value or str(path) != value):
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Unresolved external Lance access path')
            if local:
                _read_byte(root / directory / path, store=store)
            else:
                with store.file_slots(1):
                    session.read_range(directory + '/' + value, 0, 1)
        for fragment in fragments:
            _check(deadline)
            metadata = fragment.metadata
            if metadata.overlays or metadata.row_id_meta is not None:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Lance sidecar access layout is not completely resolved')
            for file in fragment.data_files():
                if getattr(file, 'base_id', None) is not None:
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Lance external base access is unresolved')
                read('data', file.path)
            deletion = metadata.deletion_file
            if deletion is not None:
                if deletion.base_id is not None or deletion.file_type not in {'array', 'bitmap'}:
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Lance deletion access is unresolved')
                extension = 'arrow' if deletion.file_type == 'array' else 'bin'
                read('_deletions', f'{fragment.fragment_id}-{deletion.read_version}-{deletion.id}.{extension}')
    _check(deadline)
    return dict(source_id=snapshot.source_id, access_scope_digest=scope,
                snapshot_digest=identity(thaw_json(snapshot.immutable_identity)), files_checked=checked, complete=True)
