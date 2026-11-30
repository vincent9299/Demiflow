"""Prepare an add-only Lance patch in a private, quota-controlled shallow clone."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import tempfile

import pyarrow as pa

from demiflow.errors import InvalidLanceRequest, LanceWriteConflict
from demiflow._compat.error_transport import error_from_exception
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import document
from .model import LanceWriteReceipt, LanceWriteSpec
from .mutate import _VersionGuard, _has_special_storage
from .storage import lance_commit_conflict_error, open_lance_dataset, require_lance, schema_hash

SCHEMA_MERGE_RSS = 288 * 1024**2
SCHEMA_MERGE_CONTROL = 256 * 1024
_SUPPORTED_LANCE = '12.0.0+demiflow.arrowfix1'


def _supported_lance():
    from importlib.metadata import version

    lance = require_lance()
    if version('pylance') != _SUPPORTED_LANCE:
        raise InvalidLanceRequest('Lance schema merge preparation is unsupported in the installed Lance runtime')
    return lance


def local_merge_uri(uri):
    from urllib.parse import unquote, urlsplit
    parsed = urlsplit(uri)
    if parsed.scheme not in {'', 'file'} or parsed.netloc or parsed.query or parsed.fragment:
        raise InvalidLanceRequest('Native graph schema merge requires a local Lance target')
    path = Path(unquote(parsed.path) if parsed.scheme else uri).absolute()
    if any(part.is_symlink() for part in (path, *path.parents)):
        raise InvalidLanceRequest('Graph schema merge cannot use a symlink')
    return path


def validate_schema_merge_declaration(spec):
    """Check the passively available prerequisites without opening Lance or a target."""
    if (spec.mode != 'merge' or spec.expected_version is None or spec.schema is None
            or spec.storage_options or not spec.uri.startswith('/')
            or spec.when_not_matched not in {'error', 'ignore'}):
        raise InvalidLanceRequest('Graph schema merge requires a fixed version and explicit add-only schema')
    names = spec.schema.names
    if len(set(names)) != len(names) or not set(spec.on) < set(names):
        raise InvalidLanceRequest('Graph schema merge requires unique declared keys and new columns')


def added_columns(spec, target):
    """Return explicit nullable new columns after verifying the original key types."""
    validate_schema_merge_declaration(spec)
    local_merge_uri(spec.uri)
    keys = set(spec.on)
    additions = [field for field in spec.schema if field.name not in keys]
    if (not keys <= set(target.names) or any(field.name in target.names for field in additions)
            or spec.update_columns is not None and set(spec.update_columns) != {field.name for field in additions}):
        raise InvalidLanceRequest('Graph schema merge can only add columns alongside existing keys')
    for name in spec.on:
        field = target.field(name)
        dtype = field.type
        if (spec.schema.field(name).type != dtype or _has_special_storage(field)
                or not (pa.types.is_integer(dtype) or pa.types.is_string(dtype)
                        or pa.types.is_large_string(dtype) or pa.types.is_binary(dtype))):
            raise InvalidLanceRequest('Graph schema merge keys must match the original target types')
    if any(not field.nullable or _has_special_storage(field)
           or not (pa.types.is_integer(field.type) or pa.types.is_floating(field.type)
                   or pa.types.is_boolean(field.type) or pa.types.is_string(field.type)
                   or pa.types.is_large_string(field.type) or pa.types.is_binary(field.type)
                   or pa.types.is_large_binary(field.type))
           for field in additions):
        raise InvalidLanceRequest('Graph schema merge requires nullable new fields of supported primitive types')
    return pa.schema(additions)


def _digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _native_schema_metadata(schema, *, maximum):
    from lance.schema import LanceSchema
    reducer = schema.__reduce_ex__(5)
    if (type(schema) is not LanceSchema or len(reducer) != 2 or reducer[0] != LanceSchema._from_protos
            or type(reducer[1][0]) is not str or any(type(field) is not bytes for field in reducer[1][1:])):
        raise InvalidLanceRequest('Lance native schema has no supported lossless representation')
    text, *protos = reducer[1]
    if len(text.encode()) + 2 * sum(map(len, protos)) > maximum:
        raise InvalidLanceRequest('Lance native schema exceeds the preparation control budget')
    return {'metadata': text, 'fields': [raw.hex() for raw in protos]}


def _native_schema(value):
    from lance.schema import LanceSchema
    if type(value) is not dict or set(value) != {'metadata', 'fields'}:
        raise InvalidLanceRequest('Invalid Lance native schema metadata')
    return LanceSchema._from_protos(value['metadata'], *[bytes.fromhex(raw) for raw in value['fields']])


def _key(row, names, maximum):
    from demiflow.execution.contracts import state_codec

    values = tuple(row[name] for name in names)
    if any(value is None for value in values):
        raise InvalidLanceRequest('Graph schema merge keys may not be null')
    return state_codec.dumps(values, max_bytes=maximum)


def _check_box(batch, maximum):
    # Only the validated primitive key/payload types reach here. Charge the
    # Arrow batch plus upper bounds for scalar boxes and their copied buffers.
    if 8 * batch.nbytes + batch.num_rows * (256 + 192 * batch.num_columns) > maximum:
        raise InvalidLanceRequest('Lance merge key or value batch exceeds the admitted byte window')


def _source_payloads(connection, source, spec, additions, limits):
    from demiflow.execution.contracts import state_codec
    count = 0
    with source.open('rb') as stream:
        length = os.fstat(stream.fileno()).st_size
        while stream.tell() < length:
            with pa.ipc.open_stream(stream) as reader:
                if not reader.schema.equals(spec.schema, check_metadata=True):
                    raise InvalidLanceRequest('Staged Lance patch differs from its original Arrow schema')
                for batch in reader:
                    _check_box(batch, limits['max_batch_bytes'])
                    rows = batch.to_pylist()
                    try:
                        connection.executemany('INSERT INTO patch VALUES (?, ?)', (
                            (_key(row, spec.on, limits['max_row_bytes']),
                             state_codec.dumps(tuple(row[name] for name in additions.names),
                                               max_bytes=limits['max_row_bytes']))
                            for row in rows))
                    except sqlite3.IntegrityError as exc:
                        raise InvalidLanceRequest('Duplicate source merge key') from exc
                    count += len(rows)
                    if count > limits['max_output_rows']:
                        raise InvalidLanceRequest('Lance patch row count exceeds its admitted budget')
    return count


def _target_keys(connection, target, spec, limits):
    count = 0
    scanner = target.scanner(columns=list(spec.on), batch_size=limits['batch_rows'],
                             batch_readahead=1, fragment_readahead=1)
    for batch in scanner.to_batches():
        _check_box(batch, limits['max_batch_bytes'])
        rows = batch.to_pylist()
        try:
            connection.executemany('INSERT INTO originals VALUES (?)',
                ((_key(row, spec.on, limits['max_row_bytes']),) for row in rows))
        except sqlite3.IntegrityError as exc:
            raise InvalidLanceRequest('Duplicate target merge key') from exc
        count += batch.num_rows
    if count != target.count_rows():
        raise InvalidLanceRequest('Original Lance live key count differs from its fixed snapshot')
    return count


def _value_columns(connection, keys, key_fields, additions, limits):
    from demiflow.execution.contracts import state_codec

    _check_box(keys, limits['max_batch_bytes'])
    rows = keys.to_pylist()
    columns = [[] for _ in additions]
    retained = 8 * keys.nbytes + len(rows) * (256 + 192 * keys.num_columns)
    for row in rows:
        key = _key(row, key_fields, limits['max_row_bytes'])
        stored = connection.execute(
            'SELECT value FROM patch JOIN originals USING (key) WHERE key=?', (key,)).fetchone()
        if stored is not None:
            raw, = stored
            retained += 8 * len(raw) + 128 * len(columns)
            if retained > limits['max_batch_bytes']:
                raise InvalidLanceRequest('Lance merge payload window exceeds the admitted byte budget')
            values = state_codec.loads(raw, max_bytes=limits['max_row_bytes'])
        else:
            values = (None,) * len(columns)
            retained += 64 * len(columns)
            if retained > limits['max_batch_bytes']:
                raise InvalidLanceRequest('Lance merge null window exceeds the admitted byte budget')
        for output, value in zip(columns, values):
            output.append(value)
    result = pa.RecordBatch.from_arrays([pa.array(values, type=field.type)
                                         for field, values in zip(additions, columns)], schema=additions)
    if retained + result.get_total_buffer_size() > limits['max_batch_bytes']:
        raise InvalidLanceRequest('Lance merge Arrow result exceeds the admitted byte budget')
    return result


def prepare_schema_merge(request):
    """Specialist subprocess entry. It can write only locally staged clone artifacts."""
    _supported_lance()
    limits = request['limits']
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    spec = LanceWriteSpec(**request['declaration'],
        schema=pa.ipc.read_schema(pa.BufferReader(bytes.fromhex(request['schema']))))
    target = open_lance_dataset(spec.uri, spec.expected_version,
                                index_cache_size_bytes=0, metadata_cache_size_bytes=0)
    additions = added_columns(spec, target.schema)
    stage = Path(request['stage'])
    source = Path(request['source'])
    with tempfile.TemporaryDirectory(prefix='demiflow-lance-schema-keys-') as scratch:
        connection = sqlite3.connect(str(Path(scratch) / 'keys.sqlite'), check_same_thread=False)
        try:
            connection.execute('PRAGMA journal_mode=OFF')
            connection.execute('PRAGMA synchronous=OFF')
            connection.execute('PRAGMA temp_store=FILE')
            connection.execute('PRAGMA mmap_size=0')
            connection.execute('PRAGMA page_size=4096')
            pages = limits['scratch_bytes'] // 4096
            if pages < 16:
                raise InvalidLanceRequest('Lance schema merge has insufficient scratch space')
            connection.execute('PRAGMA max_page_count=' + str(pages))
            cache = min(8192, limits['max_batch_bytes'] // 8192)
            connection.execute('PRAGMA cache_size=-' + str(max(8, cache)))
            connection.execute('CREATE TABLE patch (key BLOB PRIMARY KEY, value BLOB) WITHOUT ROWID')
            connection.execute('CREATE TABLE originals (key BLOB PRIMARY KEY) WITHOUT ROWID')
            input_rows = _source_payloads(connection, source, spec, additions, limits)
            target_rows = _target_keys(connection, target, spec, limits)
            updated, = connection.execute('SELECT count(*) FROM patch JOIN originals USING (key)').fetchone()
            if input_rows != request['source_rows']:
                raise InvalidLanceRequest('Lance staged source row count changed')
            if input_rows != updated and spec.when_not_matched == 'error':
                raise InvalidLanceRequest('Patch keys are absent from the original Lance target')
            return _stage_fragments(target, spec, additions, stage, connection, limits,
                                    input_rows, target_rows, updated)
        except sqlite3.OperationalError as error:
            if getattr(error, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL:
                raise ExecutionBudgetExceeded('max_scratch_bytes', 'Lance merge keys exceed their disk budget') from error
            raise
        finally:
            connection.close()


def _stage_fragments(target, spec, additions, stage, connection, limits, input_rows, target_rows, updated):
    original = target.get_fragments()
    if not original or len(original) > limits['max_fragments']:
        raise InvalidLanceRequest('Original Lance fragment membership cannot be prepared within the admitted bound')
    clone = target.shallow_clone(stage, reference=target.version)
    if clone.lance_schema != target.lance_schema:
        raise InvalidLanceRequest('Private clone did not preserve the original Lance native fields')
    stage_fragments = clone.get_fragments()
    if [item.metadata.id for item in stage_fragments] != [item.metadata.id for item in original]:
        raise InvalidLanceRequest('Private clone did not preserve original fragment membership')
    selected_schema = None
    fragments = []
    control = 0

    def values(batch):
        return _value_columns(connection, batch, spec.on, additions, limits)

    for base, fragment in zip(original, stage_fragments):
        before = fragment.metadata.to_json()
        if before['overlays']:
            raise InvalidLanceRequest('Existing overlays require a supported Lance merge preparation')
        metadata, schema = fragment.merge_columns(values, columns=list(spec.on),
                                                   batch_size=limits['batch_rows'])
        after = metadata.to_json()
        files = after['files'][len(before['files']):]
        if (any(before[key] != after[key] for key in before.keys() - {'files'})
                or before['files'] != after['files'][:len(before['files'])]
                or not files or any(item.get('base_id') is not None for item in files)):
            raise InvalidLanceRequest('Lance native merge changed original fragment properties')
        if selected_schema is None:
            selected_schema = schema
        elif schema != selected_schema:
            raise InvalidLanceRequest('Lance native merge returned inconsistent field identities')
        original_fragment = base.metadata.to_json()
        result = {'original': original_fragment,
                  'files': [_staged_file(stage, item) for item in files]}
        control += len(document(result, limits['max_control_bytes']))
        if control > limits['max_control_bytes']:
            raise InvalidLanceRequest('Lance prepared fragment metadata exceeds the control budget')
        fragments.append(result)
    expected = pa.schema([*target.schema, *additions], metadata=target.schema.metadata)
    if not expected.equals(selected_schema.to_pyarrow(), check_metadata=True):
        raise InvalidLanceRequest('Lance native merge changed the declared output schema')
    body = {'schema': _native_schema_metadata(selected_schema, maximum=limits['max_control_bytes']),
            'fragments': fragments, 'schema_hash': schema_hash(expected), 'base': target.version,
            'target_rows': target_rows, 'rows': input_rows, 'updated': updated}
    document(body, limits['max_control_bytes'])
    return body


def _staged_file(stage, item):
    name = item['path']
    if type(name) is not str or Path(name).name != name or not name.endswith('.lance'):
        raise InvalidLanceRequest('Native merge staged an unsupported sidecar path')
    path = stage / 'data' / name
    if any(part.is_symlink() for part in (path.parent, stage, *stage.parents)):
        raise InvalidLanceRequest('Native merge sidecar escapes its original stage directory')
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise InvalidLanceRequest('Native merge staged a non-regular sidecar file')
    return {'entry': item, 'size': info.st_size, 'digest': _digest(path)}


def run_schema_merge_preparation(spec, *, source, source_rows, stage, diagnostics,
                                 disk_bytes, max_output_rows, batch_rows,
                                 timeout_s, check_stop=lambda: None,
                                 scratch_root=None, inherited_fds=()):
    """Run the native specialist inside the caller's reserved disk window."""
    from demiflow.execution.hosts.native_preparation import PreparationLimits, run_preparation
    from .preparation import lance_slots

    validate_schema_merge_declaration(spec)
    _supported_lance()
    uri = local_merge_uri(spec.uri)
    stage = Path(stage)
    if (not stage.is_dir() or stage.is_symlink() or any(stage.iterdir())
            or stage.stat().st_dev != (uri / 'data').stat().st_dev):
        raise InvalidLanceRequest('Lance merge preparation requires an empty same-device private stage')
    if type(disk_bytes) is not int or disk_bytes < 2 * 1024**2:
        raise InvalidLanceRequest('Lance schema merge has insufficient preparation disk budget')
    scratch = disk_bytes // 2
    resources = PreparationLimits(threads=1, memory_bytes=32 * 1024**2,
        max_rss_bytes=SCHEMA_MERGE_RSS, max_scratch_bytes=scratch, timeout_s=timeout_s,
        admission_timeout_s=timeout_s, cgroup_headroom_bytes=128 * 1024**2)
    declaration = dict(uri=spec.uri, mode=spec.mode, expected_version=spec.expected_version,
                       storage_options=dict(spec.storage_options), on=spec.on,
                       update_columns=spec.update_columns, when_not_matched=spec.when_not_matched)
    limits = dict(batch_rows=batch_rows, max_batch_bytes=4 * 1024**2,
        max_row_bytes=128 * 1024, max_output_rows=max_output_rows, max_fragments=128,
        max_control_bytes=SCHEMA_MERGE_CONTROL, scratch_bytes=scratch // 2)
    request = dict(declaration=declaration, schema=spec.schema.serialize().to_pybytes().hex(),
        limits=limits, stage=str(stage / 'clone'), source=str(source), source_rows=source_rows)
    return run_preparation(worker='demiflow.lance.schema_merge_worker', job='lance_schema_merge',
        request=request, slots=lance_slots(resources), diagnostics=diagnostics,
        environment=dict(LANCE_CPU_THREADS='1', LANCE_MEM_POOL_SIZE=str(resources.memory_bytes),
            LANCE_MAX_TEMP_DIRECTORY_SIZE=str(scratch // 2), LANCE_BYPASS_SPILLING=None,
            CUDA_VISIBLE_DEVICES=''),
        staged_directory=stage, max_total_disk_bytes=disk_bytes, check_stop=check_stop,
        scratch_root=scratch_root, inherited_fds=inherited_fds)


def persist_schema_merge(run, spec, *, source, source_rows, root, disk_limit, batch_rows):
    """Retain original prepared sidecars as ordinary protected run artifacts."""
    import time
    import uuid
    from demiflow.execution.hosts.preparation_staging import owned_preparation_stage

    # While transferring ownership, the ordinary per-file charge coexists
    # with native scratch's grant. Holding both leaves no uncharged interval.
    remaining = min(disk_limit, run.limits['max_scratch_bytes']) - run.journal.storage_usage()
    disk = min(256 * 1024**2, (remaining - 128 * 1024) // 2)
    if disk < 2 * 1024**2:
        raise ExecutionBudgetExceeded('max_scratch_bytes', 'No bounded Lance schema preparation workspace')
    run.check_stop()
    with owned_preparation_stage(run, disk) as (work, lease):
        stage = work / 'prepared'
        stage.mkdir()
        result = run_schema_merge_preparation(spec, source=source, source_rows=source_rows, stage=stage,
            diagnostics=stage / 'diagnostics', disk_bytes=disk, max_output_rows=run.limits['max_output_rows'],
            batch_rows=min(batch_rows, 512), timeout_s=max(.001, run.deadline - time.time()),
            check_stop=run.check_stop, scratch_root=work, inherited_fds=(lease,))
        target_stage = root / ('schema-' + uuid.uuid4().hex)
        destination = target_stage / 'clone' / 'data'
        destination.mkdir(parents=True)
        references = []
        for fragment in result['fragments']:
            for file in fragment['files']:
                run.check_stop()
                name = file['entry']['path']
                original = stage / 'clone' / 'data' / name
                native = _staged_file(stage / 'clone', file['entry'])
                if native != file:
                    raise InvalidLanceRequest('Native prepared sidecar changed before it could be retained')
                path = destination / name
                run.allocate_artifact(path, size=file['size'], atomic=False)
                os.link(original, path, follow_symlinks=False)
                with path.open('rb') as stream:
                    os.fsync(stream.fileno())
                references.append({'path': str(path.relative_to(run.directory))})
        for part in (destination, destination.parent, target_stage, root):
            _fsync_directory(part)
        return dict(stage=str(target_stage.relative_to(run.directory)), facts=result, artifacts=references)


def _verify_files(stage, target_path, fragments):
    """Verify the original prepared files before changing anything at the target."""
    paths = []
    names = set()
    for item in fragments:
        for record in item['files']:
            expected = _staged_file(stage, record['entry'])
            name = expected['entry']['path']
            if record != expected or name in names:
                raise InvalidLanceRequest('Prepared Lance merge files no longer match their verified metadata')
            names.add(name)
            source, target = stage / 'data' / name, target_path / name
            linked = os.path.lexists(target)
            if source.stat().st_dev != target_path.stat().st_dev or (linked and (
                    not stat.S_ISREG(target.lstat().st_mode) or not source.samefile(target))):
                raise InvalidLanceRequest('Prepared Lance sidecar cannot be linked exclusively on the target device')
            paths.append((source, target, linked))
    return paths


def publish_schema_merge(spec, staged, *, stage, check_stop=lambda: None, commit_timeout=None):
    """Publish the verified native Merge with exactly one original target CAS."""
    from lance.fragment import FragmentMetadata

    lance = _supported_lance()
    target = open_lance_dataset(spec.uri, None, index_cache_size_bytes=0, metadata_cache_size_bytes=0)
    if target.version != spec.expected_version or target.version != staged['base']:
        raise LanceWriteConflict(f'Lance mutation expected version {spec.expected_version}, current is {target.version}')
    additions = added_columns(spec, target.schema)
    result = _native_schema(staged['schema'])
    expected = pa.schema([*target.schema, *additions], metadata=target.schema.metadata)
    if (not expected.equals(result.to_pyarrow(), check_metadata=True)
            or schema_hash(expected) != staged['schema_hash']):
        raise InvalidLanceRequest('Prepared Lance schema differs from the fixed target and additions')
    fragments = staged['fragments']
    if [fragment.metadata.to_json() for fragment in target.get_fragments()] != [item['original'] for item in fragments]:
        raise InvalidLanceRequest('Prepared Lance merge fragment identities differ from the fixed target')
    operation = lance.LanceOperation.Merge([FragmentMetadata.from_json(json.dumps({
        **item['original'], 'files': [*item['original']['files'], *[meta['entry'] for meta in item['files']]],
    })) for item in fragments], result, preserves_nullability=True)
    data = local_merge_uri(spec.uri) / 'data'
    if not stat.S_ISDIR(data.lstat().st_mode):
        raise InvalidLanceRequest('Lance schema merge target data directory must be a regular directory')
    files = _verify_files(Path(stage) / 'clone', data, fragments)
    guard = _VersionGuard(target.version)
    linked = []
    try:
        check_stop()
        for source, destination, already_linked in files:
            # The immutable bytes stay on the same inode. The target gets a
            # second name without allocating another copy of the staged file.
            if not already_linked:
                os.link(source, destination, follow_symlinks=False)
            linked.append((source, destination))
        _fsync_directory(data)
        check_stop()
    except BaseException:
        _remove_links(linked, data)
        raise
    try:
        options = {} if commit_timeout is None else {'commit_timeout': commit_timeout}
        committed = lance.LanceDataset.commit(spec.uri, operation, read_version=target.version,
                                              commit_lock=guard, max_retries=0, **options)
        if (committed.version != target.version + 1 or committed.lance_schema != result
                or committed.count_rows() != staged['target_rows']):
            raise InvalidLanceRequest('Native Lance schema merge returned inconsistent commit evidence')
    except Exception as error:
        # A conflict proves this native Merge did not commit. Every other
        # exception can occur after effect; keep the data referenced by a
        # potentially visible manifest for the ordinary unknown-effect path.
        if guard.conflict is not None or isinstance(error, lance_commit_conflict_error()):
            _remove_links(linked, data)
            raise LanceWriteConflict(str(guard.conflict or error)) from error
        return LanceWriteReceipt(spec.content_hash, spec.uri, spec.expected_version, None,
            staged['rows'], None, staged['schema_hash'], 'indeterminate', error_from_exception(error))
    counts = dict(updated_rows=staged['updated'], inserted_rows=0,
                  ignored_rows=staged['rows'] - staged['updated'])
    return LanceWriteReceipt(spec.content_hash, spec.uri, spec.expected_version, committed.version,
        staged['rows'], staged['updated'], staged['schema_hash'], 'committed', merge_stats=counts)


def _remove_links(linked, directory):
    for source, destination in linked:
        try:
            if source.samefile(destination):
                destination.unlink()
        except FileNotFoundError:
            pass
    _fsync_directory(directory)


def _fsync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
