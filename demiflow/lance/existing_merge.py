"""Bounded existing-column merge preparation and its original native CAS.

A private shallow clone owns preparation files. Only original Update fields,
fixed fragment membership and exact counts cross the existing native host.
"""
from dataclasses import fields, replace
import json
import os
from pathlib import Path
import stat

import pyarrow as pa

from demiflow.errors import InvalidLanceRequest, LanceWriteConflict
from demiflow.execution.contracts.recovery_contract import document
from .model import LanceWriteSpec, LanceWriteReceipt
from .storage import open_lance_dataset, schema_hash, lance_commit_conflict_error


def validate_existing_merge(spec):
    from .schema_merge import local_merge_uri
    local_merge_uri(spec.uri)
    if (spec.mode != 'merge' or spec.expected_version is None or spec.schema is None
            or spec.storage_options or not set(spec.on) <= set(spec.schema.names)):
        raise InvalidLanceRequest('Bounded merge requires an original fixed local target and patch schema')


def _file(path, relative):
    from .schema_merge import _digest
    relative = Path(relative)
    if (len(relative.parts) != 2 or relative.parts[0] not in {'data', '_deletions'}
            or relative.is_absolute() or '..' in relative.parts):
        raise InvalidLanceRequest('Native merge file is outside its original private stage')
    full = path / relative
    if any(p.is_symlink() for p in (full, *full.parents)) or not stat.S_ISREG(full.lstat().st_mode):
        raise InvalidLanceRequest('Native merge file is not an owned regular file')
    return dict(path=str(relative), bytes=full.stat().st_size, sha256=_digest(full))


def prepare_existing_merge(request):
    from .mutate import _prepare_merge
    from .schema_merge import _supported_lance, _scratch_keys
    _supported_lance()
    pa.set_cpu_count(1); pa.set_io_thread_count(1)
    spec = LanceWriteSpec(**request['declaration'],
        schema=pa.ipc.read_schema(pa.BufferReader(bytes.fromhex(request['schema']))))
    validate_existing_merge(spec)
    limits = request['limits']
    stage, source = Path(request['stage']), Path(request['source'])
    target = open_lance_dataset(spec.uri, spec.expected_version,
        index_cache_size_bytes=0, metadata_cache_size_bytes=0)
    original = [f.metadata.to_json() for f in target.get_fragments()]
    if len(original) > limits['max_fragments']:
        raise InvalidLanceRequest('Merge fragment membership exceeds its original control bound')
    clone = target.shallow_clone(stage, reference=target.version)
    before = {f.metadata.id: f.metadata.to_json() for f in clone.get_fragments()}
    originals = {item['id']: item for item in original}
    if set(before) != set(originals) or clone.lance_schema != target.lance_schema:
        raise InvalidLanceRequest('Native merge clone differs from its original fixed target')
    options = dict(memory_bytes=limits['max_batch_bytes'], max_batch_bytes=limits['max_batch_bytes'],
        max_row_bytes=limits['max_row_bytes'], max_scratch_bytes=limits['scratch_bytes'],
        max_output_rows=limits['max_output_rows'], batch_rows=limits['batch_rows'])
    def batches():
        with source.open('rb') as stream:
            while stream.tell() < source.stat().st_size:
                with pa.ipc.open_stream(stream) as reader:
                    yield from reader
    prepared = _prepare_merge(replace(spec, uri=str(stage), expected_version=clone.version), batches(),
        _source_row_count=request['source_rows'], limits=options,
        key_storage=_scratch_keys(stage.parent, 'merge-keys.sqlite', {}))
    from lance import LanceOperation
    transaction, files = prepared.transaction, {}
    if type(transaction.operation) is not LanceOperation.Update or transaction.transaction_properties:
        raise InvalidLanceRequest('Native merge returned an unsupported original Update transaction')
    operation = {}
    for field in fields(transaction.operation):
        value = getattr(transaction.operation, field.name)
        if field.name in {'updated_fragments', 'new_fragments'}:
            members = []
            for fragment in value:
                item = fragment.to_json()
                prior = before.get(item['id']) if field.name == 'updated_fragments' else None
                old = originals.get(item['id']) if prior is not None else None
                # Every inherited metadata field comes from the original target,
                # while new private files keep their exact native metadata.
                if prior is not None:
                    for key in item.keys() - {'files', 'deletion_file'}:
                        if item[key] == prior.get(key):
                            item[key] = old[key]
                for i, entry in enumerate(item['files']):
                    matches = [] if prior is None else [j for j, f in enumerate(prior['files'])
                        if f['path'] == entry['path'] and f.get('base_id') == entry.get('base_id')]
                    if len(matches) == 1:
                        original_file = prior['files'][matches[0]]
                        if any(entry.get(key) != value for key, value in original_file.items()
                               if key not in {'fields', 'column_indices'}):
                            raise InvalidLanceRequest('Native merge changed an inherited physical file')
                        # rewrite_columns can retain only the untouched fields
                        # in an existing file. Preserve that native projection;
                        # translate only its clone-owned base identifier.
                        item['files'][i] = {**entry, 'base_id': old['files'][matches[0]].get('base_id')}
                    else:
                        if entry.get('base_id') is not None:
                            raise InvalidLanceRequest('New merge file unexpectedly refers to an external base')
                        path = 'data/' + entry['path']
                        files[path] = _file(stage, path)
                deletion = item.get('deletion_file')
                if deletion is not None:
                    if prior is not None and deletion == prior.get('deletion_file'):
                        item['deletion_file'] = old['deletion_file']
                    else:
                        suffix = {'array': 'arrow', 'bitmap': 'bin'}.get(deletion['file_type'])
                        if suffix is None or deletion.get('base_id') is not None:
                            raise InvalidLanceRequest('Native merge deletion file has an unsupported owner')
                        path = f"_deletions/{item['id']}-{deletion['read_version']}-{deletion['id']}.{suffix}"
                        files[path] = _file(stage, path)
                if item.get('overlays') and (prior is None or item['overlays'] != old['overlays']):
                    raise InvalidLanceRequest('Native merge added an unproven overlay file')
                members.append(item)
            operation[field.name] = members
        elif field.name == 'updated_fragment_offsets':
            operation[field.name] = None if value is None else [[key, raw.hex()] for key, raw in sorted(value.items())]
        else:
            operation[field.name] = value
    result = dict(kind='existing_update.v1', base=target.version, schema_hash=schema_hash(target.schema),
        rows=prepared.input_rows, updated=prepared.updated_rows, inserted=prepared.inserted_rows,
        ignored=prepared.ignored_rows, target_rows=prepared.target_rows_after,
        original=original, operation=operation, transaction_uuid=transaction.uuid,
        files=list(files.values()))
    document(result, limits['max_control_bytes'])
    return result


def retain_existing_files(run, stage, destination, facts):
    """Transfer actual private files to original run accounting before release."""
    from .schema_merge import _fsync_directory
    references = []
    for fact in facts['files']:
        if _file(stage / 'clone', fact['path']) != fact:
            raise InvalidLanceRequest('Native merge file changed before ownership transfer')
        source, path = stage / 'clone' / fact['path'], destination / 'clone' / fact['path']
        path.parent.mkdir(parents=True, exist_ok=True)
        run.allocate_artifact(path, size=fact['bytes'], atomic=False)
        os.link(source, path, follow_symlinks=False)
        with path.open('rb') as stream:
            os.fsync(stream.fileno())
        references.append(dict(path=str(path.relative_to(run.directory))))
        _fsync_directory(path.parent)
    destination.mkdir(parents=True, exist_ok=True)
    _fsync_directory(destination)
    return references


def publish_existing_merge(spec, facts, *, stage, check_stop=lambda: None, commit_timeout=None):
    from lance import LanceOperation, Transaction
    from lance.fragment import FragmentMetadata
    from .schema_merge import _supported_lance, local_merge_uri, _fsync_directory
    from .mutate import _VersionGuard
    from demiflow._compat.error_transport import error_from_exception
    lance = _supported_lance()
    target = open_lance_dataset(spec.uri, None, index_cache_size_bytes=0, metadata_cache_size_bytes=0)
    if target.version != spec.expected_version or target.version != facts['base']:
        raise LanceWriteConflict('Native merge target differs from its original fixed base')
    if (schema_hash(target.schema) != facts['schema_hash']
            or [f.metadata.to_json() for f in target.get_fragments()] != facts['original']):
        raise InvalidLanceRequest('Native merge target differs from its original prepared membership')
    values = dict(facts['operation'])
    if set(values) != {f.name for f in fields(LanceOperation.Update)}:
        raise InvalidLanceRequest('Native merge Update fields differ from the original codec')
    for name in ('updated_fragments', 'new_fragments'):
        values[name] = [FragmentMetadata.from_json(json.dumps(value)) for value in values[name]]
    if values['updated_fragment_offsets'] is not None:
        values['updated_fragment_offsets'] = {key: bytes.fromhex(value) for key, value in values['updated_fragment_offsets']}
    transaction = Transaction(facts['base'], LanceOperation.Update(**values), uuid=facts['transaction_uuid'])
    counts = dict(updated_rows=facts['updated'], inserted_rows=facts['inserted'], ignored_rows=facts['ignored'])
    if not facts['updated'] and not facts['inserted']:
        return LanceWriteReceipt(spec.content_hash, spec.uri, spec.expected_version, facts['base'],
            facts['rows'], 0, facts['schema_hash'], 'committed', merge_stats=counts)
    links = []
    root = local_merge_uri(spec.uri)
    try:
        for fact in facts['files']:
            check_stop()
            if _file(Path(stage) / 'clone', fact['path']) != fact:
                raise InvalidLanceRequest('Prepared merge file changed before publication')
            source, destination = Path(stage) / 'clone' / fact['path'], root / fact['path']
            destination.parent.mkdir(exist_ok=True)
            if destination.parent.is_symlink() or source.stat().st_dev != destination.parent.stat().st_dev:
                raise InvalidLanceRequest('Prepared merge cannot transfer its original file ownership')
            if os.path.lexists(destination):
                if not stat.S_ISREG(destination.lstat().st_mode) or not source.samefile(destination):
                    raise InvalidLanceRequest('Prepared merge target file already belongs to another owner')
            else:
                os.link(source, destination, follow_symlinks=False)
                links.append(destination)
            _fsync_directory(destination.parent)
        check_stop()
    except BaseException:
        for path in links:
            path.unlink()
        raise
    guard = _VersionGuard(target.version)
    try:
        kwargs = {} if commit_timeout is None else dict(commit_timeout=commit_timeout)
        committed = lance.LanceDataset.commit(spec.uri, transaction, commit_lock=guard, max_retries=0, **kwargs)
        if schema_hash(committed.schema) != facts['schema_hash'] or committed.count_rows() != facts['target_rows']:
            raise InvalidLanceRequest('Native merge commit differs from its exact prepared result')
    except Exception as error:
        if guard.conflict or isinstance(error, lance_commit_conflict_error()):
            for path in links:
                path.unlink()
            raise LanceWriteConflict(str(guard.conflict or error)) from error
        return LanceWriteReceipt(spec.content_hash, spec.uri, spec.expected_version, None,
            facts['rows'], None, facts['schema_hash'], 'indeterminate', error_from_exception(error))
    return LanceWriteReceipt(spec.content_hash, spec.uri, spec.expected_version, committed.version,
        facts['rows'], facts['updated'] + facts['inserted'], facts['schema_hash'], 'committed', merge_stats=counts)
