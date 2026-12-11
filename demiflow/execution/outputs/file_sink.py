"""Bounded single-file publication through the original native commit protocol.

Staging lives in the existing journal-owned object namespace on the target's
filesystem. Publication hard-links that inode, so recovery proves ownership by
inode plus content digest, never by coincidentally equal target bytes. Existing
files are replaced only if their bound identity still matches. A fixed flock
coordinates platform writers; unrelated external mutation is detected at each
inspection and is never adopted as our successful publication.

Where links into another directory are refused (Landlock before ABI 2, as in the
development sandbox on Linux before 5.19), the commit copies the staged bytes
beside the target, records that copy's inode in its own staging before
publishing it, and recovery proves ownership by that inode plus the content
digest.
"""
from contextlib import contextmanager
import csv
import errno
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import stat

from demiflow.data.datasink import Datasink, FileWriteTarget
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, UnresolvedCommit, identity


def _stat_info(item):
    if not stat.S_ISREG(item.st_mode):
        raise RecoveryContractError('File output target must be a regular file')
    return dict(device=item.st_dev, inode=item.st_ino, bytes=item.st_size,
                mtime_ns=item.st_mtime_ns, ctime_ns=item.st_ctime_ns)


def _info(path):
    try:
        item = path.lstat()
    except FileNotFoundError:
        return None
    return _stat_info(item)


def _digest(path, *, expected=None, check_stop=None):
    """Hash a fixed regular-file extent, respecting the reader's deadline."""
    result = hashlib.sha256()
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        initial = _stat_info(os.fstat(stream.fileno()))
        if expected is not None and initial != expected:
            raise UnresolvedCommit('File identity changed before checksum verification')
        remaining = initial['bytes']
        while remaining:
            if check_stop is not None:
                check_stop()
            chunk = stream.read(min(remaining, 1024 * 1024))
            if not chunk:
                raise UnresolvedCommit('File was truncated during checksum verification')
            remaining -= len(chunk)
            result.update(chunk)
        if check_stop is not None:
            check_stop()
        if _stat_info(os.fstat(stream.fileno())) != initial or _info(path) != initial:
            raise UnresolvedCommit('File changed during checksum verification')
    return result.hexdigest()


def inspect_prepared_file(target, prepared, context, *, check_stop=None):
    """Read a published inode with its original proof, without creating a sink."""
    target = FileWriteTarget.from_arguments(target)
    path = Path(target.path)
    if prepared['target'] != str(path) or any(p.is_symlink() for p in (path, *path.parents)):
        raise RecoveryContractError('File publication target differs')
    info = _info(path)
    if info is not None and (info['device'], info['inode']) == (prepared['device'], prepared['inode']):
        if info['bytes'] != prepared['bytes'] or _digest(path, expected=info, check_stop=check_stop) != prepared['sha256']:
            raise UnresolvedCommit('Published file changed after this commit')
        return {'commit_id': context.commit_id, 'sink_id': 'file', 'status': 'committed',
                'data': dict(path=str(path), format=target.format, rows=prepared['rows'],
                             bytes=prepared['bytes'], sha256=prepared['sha256'])}
    if info == prepared['baseline']:
        return None
    raise UnresolvedCommit('File output has an unknown or concurrent publication')


class PreparedFileInspection:
    """Read-only file participant; constructing it never binds or creates paths."""
    def __init__(self, target, *, check_stop=None):
        self.target, self.check_stop = target, check_stop

    def inspect(self, prepared, context):
        return inspect_prepared_file(self.target, prepared, context, check_stop=self.check_stop)


class _BudgetFile:
    """Reserve the exact next encoded extent before the native writer writes."""
    def __init__(self, stream, run, path):
        self.stream, self.run, self.path = stream, run, path
        self.closed = False
        self.abandoned = False
    def write(self, value):
        if self.abandoned:
            # A failed preparation deletes this private staging. Its native
            # writer may still flush while closing; nothing more is reserved
            # or written for a file that is about to be removed.
            return len(value)
        self.run.check_stop()
        extent = self.stream.tell() + len(value)
        if extent > self.run.limits['max_output_bytes']:
            raise DataflowError('BUDGET_EXCEEDED', 'File output exceeds encoded byte budget')
        self.run.reserve_artifact_bytes(self.path, extent)
        return self.stream.write(value)
    def tell(self): return self.stream.tell()
    def flush(self):
        if not self.abandoned:
            return self.stream.flush()
    def writable(self): return True
    def close(self):
        self.flush()
        self.closed = True


def _string_chars(value, form):
    """Characters one string occupies in its written form, by C-level scans.

    Short strings take the format's worst case outright. Longer ones count
    the characters that actually expand; counting allocates nothing.
    """
    size = len(value)
    if form == 'json':
        if size <= 64:
            return 6 * size + 2
        # Quote and backslash gain one character, a control character at most
        # five (\u00XX).
        return (size + 2 + value.count('"') + value.count('\\')
                + 5 * sum(value.count(chr(code)) for code in range(32)))
    if form == 'field':
        # A CSV field is written as is; quoting doubles only its quotes.
        return 2 * size + 2 if size <= 64 else size + 2 + value.count('"')
    # A nested CSV value goes through repr(): printable text gains escapes for
    # quote and backslash only, anything else at most \UXXXXXXXX.
    if size <= 64 or not value.isprintable():
        return 10 * size + 2
    return size + 2 + value.count("'") + value.count('\\')


def _string_kind(value):
    """Bytes per character of this string's compact storage (1, 1.5, 2 or 4)."""
    from sys import getsizeof
    if value.isascii():
        return 1
    size = len(value)
    width = (getsizeof(value) - 72) // size if size >= 4 else 4
    return 4 if width >= 4 else 2 if width >= 2 else 1.5


def _text_workspace(row, *, csv_fields=None):
    """Bound one built row's text and UTF-8 bytes before they are produced.

    This is a structural format ceiling over the already admitted Python row:
    every scalar has a closed textual width and every string is scanned, not
    copied. It is not a measurement of interpreter or libc allocations.
    """
    chars, kind, nodes = 0, 1, 0
    pending = [(row, 0)]
    while pending:
        value, depth = pending.pop()
        nodes += 1
        if type(value) is str:
            chars += _string_chars(value, 'json' if csv_fields is None else 'field' if depth == 1 else 'repr')
            kind = max(kind, _string_kind(value))
        elif value is None or type(value) is bool:
            chars += 5
        elif type(value) is int:
            chars += value.bit_length() // 3 + 3
        elif type(value) is float:
            chars += 32
        elif type(value) is dict:
            chars += 2 + 4 * len(value)
            if csv_fields is None or depth:
                pending.extend((key, depth + 1) for key in value.keys())
            pending.extend((item, depth + 1) for item in value.values())
        elif type(value) in (list, tuple):
            chars += 2 + 2 * len(value)
            pending.extend((item, depth + 1) for item in value)
        elif type(value) in (bytes, bytearray):
            chars += 4 * len(value) + 3
        else:
            # Closed Arrow scalar conversions: date/time/timedelta/Decimal.
            chars += 128
    # Text copies are held in the widest character storage; UTF-8 needs at
    # most four bytes for a UCS-4 character, three for UCS-2, two for latin-1.
    width = 4 if kind >= 4 else 2 if kind >= 2 else 1
    utf8 = 4 if kind >= 4 else 3 if kind >= 2 else 2 if kind > 1 else 1
    if csv_fields is None:
        # Encoder chunks, joined text, text plus newline, encoded bytes.
        return (3 * width + utf8) * chars + 64 * nodes + 512
    # Field strings, the writer's UCS-4 record, StringIO's UCS-4 buffer, the
    # returned text and its bytes.
    return (3 * width + 8 + utf8) * chars + 64 * nodes + 64 * csv_fields + 1024


def bind_file_target(run, scope_id, target, *, mode):
    """Fix the original target baseline before business execution or staging."""
    if mode not in ('create', 'overwrite'):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'File target supports create or overwrite')
    path = Path(target.path).absolute()
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise RecoveryContractError('File output destination contains a symlink or traversal')
    key = scope_id + '-file-target'
    declaration = {'target': str(path), 'format': target.format,
                   'mode': mode, 'options': dict(target.options), 'commit_scope': 'whole'}
    binding = run.journal.source_binding(key)
    if binding is None:
        binding = {**declaration, 'baseline': _info(path)}
        if mode == 'create' and binding['baseline'] is not None:
            raise DataflowError('SOURCE_CHANGED', 'Create file target already exists')
        if binding['baseline'] is not None:
            from .file_schema import read_file_schema
            binding['schema'] = read_file_schema(path, target.format, binding['baseline'], run)
        else:
            binding['schema'] = None
        run.journal.bind_source(run.fence, key, binding)
    if any(binding.get(k) != v for k, v in declaration.items()):
        raise RecoveryContractError('File output target binding changed')
    return binding


class FileSink(Datasink):
    def __init__(self, action, arguments, *, mode='overwrite'):
        target = arguments if type(arguments) is FileWriteTarget else FileWriteTarget.from_arguments(arguments)
        self.action, self.run = action, action.context
        self.mode, self.format = mode, target.format
        self.target = Path(target.path).absolute()
        self.options = dict(target.options)
        binding = bind_file_target(self.run, action.action_id, target, mode=mode)
        self.baseline = binding['baseline']
        self.target_schema = None
        if binding.get('schema') is not None:
            from .write_schema import schema_bounds
            from demiflow.execution.contracts.record_schema import decode
            self.target_schema = decode(binding['schema'], bounds=schema_bounds(self.run.limits))
        self.root = self.run.object_namespace(self.target.parent) / 'files' / action.action_id
        self.root.mkdir(parents=True, exist_ok=True)
        # Real staging handles whose close could not be shown complete. The
        # write service that built this sink keeps it and calls close() from
        # its own lifecycle cleanup; this is not a ledger and nothing is
        # settled for a handle listed here.
        self._unclosed = []

    @property
    def close_pending(self):
        """True while a staging descriptor of this sink is not known closed."""
        return bool(self._unclosed)

    def close(self):
        """Pure close of handles left open by a failed preparation.

        No block is read, nothing is prepared or published. Each handle is
        closed again; only one that is then really closed has its private
        staging removed and its commit-owned registration settled to the
        actual zero. A handle that still cannot be closed stays owned here and
        the error is raised, so the caller's cleanup reports it.
        """
        while self._unclosed:
            path, raw = self._unclosed[0]
            failure = None
            try:
                raw.close()
            except Exception as error:
                failure = error
            if not raw.closed:
                raise failure or OSError('File staging descriptor is still open')
            self._unclosed.pop(0)
            self._settle_staging(path)

    def _settle_staging(self, path):
        path.unlink(missing_ok=True)
        self._sync(path.parent)
        if _info(path) is None:
            self.run.reserve_artifact_bytes(path, 0)

    def recovery_identity(self):
        return {'kind': 'file', 'format': self.format, 'path': str(self.target),
                'options': self.options, 'mode': self.mode, 'commit_scope': 'whole'}

    @contextmanager
    def _lock(self):
        lock = self.target.parent / ('.demiflow-file-' + identity(str(self.target)) + '.lock')
        fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise RecoveryContractError('File publication lock must be regular')
            fcntl.flock(fd, fcntl.LOCK_EX)
            current = lock.lstat()
            opened = os.fstat(fd)
            if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
                raise UnresolvedCommit('File publication lock was replaced')
            yield
        finally:
            os.close(fd)

    def _rows(self, block, admit):
        """Yield ``(row, bound)`` for one block, a bounded chunk at a time.

        The conversion bound comes from Arrow offsets and types before
        ``to_pylist`` allocates. ``admit`` composes it with the publication
        generator's live holding, so a chunk that does not fit is halved and a
        single row that cannot fit is refused, never built first. ``bound`` is
        the retained chunk the encoder must add its own text workspace to.
        Sending True for a row asks for it again without the rest of its chunk.
        """
        import pyarrow as pa
        from .row_memory import arrow_row_bound, arrow_rows_bound
        for batch in (block.to_batches() if isinstance(block, pa.Table) else (block,)):
            start, limit, vector = 0, 4096, True
            while start < batch.num_rows:
                self.run.check_stop()
                count = min(limit if vector else 1, batch.num_rows - start)
                while True:
                    try:
                        bound = arrow_rows_bound(batch, start, count) if vector else arrow_row_bound(batch, start)
                    except DataflowError as error:
                        if error.code != 'UNSUPPORTED_CAPABILITY' or not vector:
                            # A type with no structural ceiling is refused
                            # here, before any row of it is converted.
                            raise
                        # Rows of this batch are bounded one at a time.
                        vector, count = False, 1
                        continue
                    try:
                        # A larger chunk leaves equal room for its rows' text;
                        # a single row is admitted at exactly its own bound.
                        admit(bound if count == 1 else 2 * bound)
                    except DataflowError as error:
                        if error.code != 'BUDGET_EXCEEDED' or count == 1:
                            raise
                        count //= 2
                        continue
                    break
                rows = batch.slice(start, count).to_pylist()
                again = None
                for index in range(count):
                    row, rows[index] = rows[index], None
                    alone = yield row, bound
                    del row
                    if alone:
                        again = index
                        break
                del rows
                if again is None:
                    start += count
                    limit = min(4096, 2 * limit)
                else:
                    start += again
                    limit = 1
                    yield None

    def prepare(self, blocks, context):
        import pyarrow as pa
        import pyarrow.parquet as pq
        path = self.root / (context.commit_id + '.prepared')
        self.run.allocate_artifact(path, commit_id=context.commit_id, atomic=False)
        if self.baseline is not None:
            self.run.allocate_artifact(self.root / (context.commit_id + '.publish'),
                                       commit_id=context.commit_id, atomic=False)
        with self._lock():
            if _info(self.target) != self.baseline:
                raise UnresolvedCommit('File output target changed before preparation')
        # The original publication generator reports what it still holds while
        # a block is out. Conversion and encoding below are admitted on top of
        # that same holding, inside the one publication grant.
        window = getattr(blocks, 'publication_window', None)

        def admit(amount, block):
            if window is not None:
                window.admit(amount, block=block)
            elif block.get_total_buffer_size() + amount > self.run.limits['memory_bytes']:
                # A direct caller holds at least the block it handed over.
                raise DataflowError('BUDGET_EXCEEDED', 'File output conversion exceeds publication memory')

        rows, writer, fields, schema, header = 0, None, None, None, None
        raw = stream = None
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
            try:
                raw = os.fdopen(fd, 'wb')
            except BaseException:
                os.close(fd)
                raise
            stream = _BudgetFile(raw, self.run, path)

            def admit_text(row, bound, block):
                # The retained chunk, this row's text and its bytes coexist.
                if self.format == 'json':
                    admit(bound + _text_workspace(row), block)
                else:
                    admit(bound + _text_workspace(row, csv_fields=len(fields))
                          + 64 * sum(len(name) for name in fields), block)

            def write_block(block):
                nonlocal rows, writer, fields, schema, header
                if self.target_schema is not None:
                    from .write_schema import overwrite_schema, complete_overwrite
                    if schema is None:
                        schema = overwrite_schema(self.target_schema, block.schema, self.run.limits,
                                                  names_only=self.format == 'csv')
                    # A padded block is a second owner beside the yielded one;
                    # the window charges it because it is not that original.
                    block = complete_overwrite(block, schema, self.run.limits)
                if header is None:
                    header = block.schema
                rows += block.num_rows
                if rows > self.run.limits['max_output_rows']:
                    raise DataflowError('BUDGET_EXCEEDED', 'File output exceeds row budget')
                if self.format == 'parquet':
                    # The native writer keeps up to two encoded copies of this
                    # block; its allocations beyond that are not provable here.
                    admit(2 * block.get_total_buffer_size(), block)
                    if writer is None:
                        writer = pq.ParquetWriter(stream, block.schema, **self.options)
                    writer.write_table(pa.Table.from_batches([block]) if isinstance(block, pa.RecordBatch) else block)
                    return
                source = self._rows(block, lambda amount: admit(amount, block))
                try:
                    for row, bound in source:
                        if self.format == 'csv' and fields is None:
                            fields = list(row)
                        try:
                            admit_text(row, bound, block)
                        except DataflowError as error:
                            if error.code != 'BUDGET_EXCEEDED':
                                raise
                            # Bring this row back without the rest of its
                            # chunk. A row already alone has no smaller form:
                            # its second admission is the real refusal.
                            del row
                            source.send(True)
                            row, bound = next(source)
                            admit_text(row, bound, block)
                        if self.format == 'json':
                            encoded = (json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode()
                        else:
                            text = io.StringIO(newline='')
                            if not stream.tell():
                                csv.DictWriter(text, fieldnames=fields).writeheader()
                            csv.DictWriter(text, fieldnames=fields).writerow(row)
                            encoded = text.getvalue().encode()
                            del text
                        del row
                        stream.write(encoded)
                        del encoded
                finally:
                    source.close()

            seen = False
            for block in blocks:
                self.run.check_stop()
                seen = True
                write_block(block)
                del block
            known = getattr(window, 'schema', None)
            if not seen and known is not None:
                # No row arrived, but the publication declares its structure:
                # write it as a real zero-row block instead of guessing none.
                write_block(known.empty_table())
            if self.format == 'parquet' and writer is None:
                # Only a target-owned structure or a truly unknown one is left.
                writer = pq.ParquetWriter(stream, self.target_schema if self.target_schema is not None
                                          else pa.schema([]), **self.options)
            elif self.format == 'csv' and not stream.tell():
                names = (list(dict.fromkeys(header.names)) if header is not None
                         else self.target_schema.names if self.target_schema is not None else [])
                text = io.StringIO(newline='')
                csv.writer(text).writerow(names)
                stream.write(text.getvalue().encode())
            # Each handle stays named until its own close really returned, so
            # a failing close still reaches the cleanup below with its owner.
            if writer is not None:
                writer.close()
                writer = None
            raw.flush()
            os.fsync(raw.fileno())
            raw.close()
            raw = None
            self._sync(path.parent)
            info = _info(path)
            self.run.reserve('output_rows', rows, ceiling=self.run.limits['max_output_rows'],
                             reservation_id=identity([context.commit_id, 'file-rows']))
            self.run.reserve_output('row_bytes', info['bytes'],
                                    reservation_id=identity([context.commit_id, 'file-bytes']))
            return {'path': self.run.journal.artifact_name(path), 'bytes': info['bytes'],
                    'sha256': _digest(path, expected=info, check_stop=self.run.check_stop), 'rows': rows, 'inode': info['inode'],
                    'device': info['device'], 'target': str(self.target), 'baseline': self.baseline}
        except BaseException as original:
            self._discard_staging(path, original, stream, writer, raw)
            raise

    def _discard_staging(self, path, original, stream, writer, raw):
        """Close this preparation's own handles, then remove its private staging.

        Preparation never publishes, so this inode cannot be the target. The
        handles are closed here, in the call that opened them.

        The descriptor's actual state decides what follows. A buffered file
        closes its descriptor even when the final flush fails, so ``closed``
        is the fact, not the absence of an exception. Only then is the file
        unlinked and, once it is really gone, the commit-owned registration
        settled to the actual zero through the same journal call that
        reserved it. If the descriptor cannot be shown closed, its bytes may
        still be on disk: nothing is unlinked or settled, and the real handle
        stays owned by this sink (``_unclosed``) until ``close()`` succeeds.
        The write service keeps a sink with such a duty and closes it from
        its lifecycle cleanup; no later preparation is needed for that. The
        unknown is reported on the first failure; every cleanup failure is a
        note on it.
        """
        def note(text):
            original.add_note('File staging cleanup also failed: ' + text)

        if stream is not None:
            stream.abandoned = True
        if writer is not None:
            try:
                # The native writer owns memory only; the file is ``raw``.
                writer.close()
            except Exception as error:
                note(type(error).__name__ + ': ' + str(error))
        if raw is not None:
            try:
                raw.close()
            except Exception as error:
                note(type(error).__name__ + ': ' + str(error))
            if not raw.closed:
                self._unclosed.append((path, raw))
                note('staging descriptor is not known closed; its handle, file and reservation are kept')
                return
        try:
            self._settle_staging(path)
        except Exception as error:
            note(type(error).__name__ + ': ' + str(error))

    @staticmethod
    def _sync(directory):
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try: os.fsync(descriptor)
        finally: os.close(descriptor)

    def _prepared_path(self, prepared, context):
        path = self.root / (context.commit_id + '.prepared')
        if (prepared['path'] != self.run.journal.artifact_name(path)
                or prepared['target'] != str(self.target) or prepared['baseline'] != self.baseline):
            raise RecoveryContractError('File staging ownership differs')
        info = _info(path)
        if (info is None or any(info[k] != prepared[k] for k in ('bytes', 'inode', 'device'))
                or _digest(path, expected=info, check_stop=self.run.check_stop) != prepared['sha256']):
            raise RecoveryContractError('File staging identity or checksum differs')
        return path

    def _receipt(self, prepared, context):
        return {'commit_id': context.commit_id, 'sink_id': 'file', 'status': 'committed',
                'data': {'path': str(self.target), 'format': self.format,
                         'rows': prepared['rows'], 'bytes': prepared['bytes'], 'sha256': prepared['sha256']}}

    def _copy_marker(self, context):
        return self.root / (context.commit_id + '.copied')

    def _copy_identity(self, context):
        try:
            raw = self._copy_marker(context).read_bytes()
        except FileNotFoundError:
            return None
        if len(raw) > 4096:
            raise RecoveryContractError('File publication copy record exceeds budget')
        value = json.loads(raw)
        return value['device'], value['inode']

    def _publish_copy(self, path, prepared, context):
        """Copy beside the target, record the copy's inode, then link or replace within the target's directory."""
        copy = self.target.with_name('.' + self.target.name + '.' + context.commit_id + '.copy')
        copy.unlink(missing_ok=True)  # an interrupted earlier attempt of this commit
        marker = self._copy_marker(context)
        self.run.allocate_artifact(marker, commit_id=context.commit_id, atomic=False)
        source = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            with os.fdopen(source, 'rb') as reader:
                descriptor = os.open(copy, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                     stat.S_IMODE(os.fstat(reader.fileno()).st_mode))
                digest, size = hashlib.sha256(), 0
                with os.fdopen(descriptor, 'wb') as writer:
                    for chunk in iter(lambda: reader.read(1024 * 1024), b''):
                        self.run.check_stop()
                        digest.update(chunk)
                        size += len(chunk)
                        writer.write(chunk)
                    writer.flush()
                    os.fsync(writer.fileno())
                    held = os.fstat(writer.fileno())
            if size != prepared['bytes'] or digest.hexdigest() != prepared['sha256']:
                raise RecoveryContractError('File staging identity or checksum differs')
            pending = marker.with_name(marker.name + '.tmp')
            with open(pending, 'w', encoding='utf-8') as stream:
                json.dump({'device': held.st_dev, 'inode': held.st_ino}, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(pending, marker)
            self._sync(self.root)
            if self.baseline is None:
                os.link(copy, self.target, follow_symlinks=False)
            else:
                os.replace(copy, self.target)
        finally:
            copy.unlink(missing_ok=True)

    def inspect(self, prepared, context):
        self._prepared_path(prepared, context)
        info = _info(self.target)
        if info is not None and (info['device'], info['inode']) in (
                (prepared['device'], prepared['inode']), self._copy_identity(context)):
            if (info['bytes'] != prepared['bytes'] or
                    _digest(self.target, expected=info, check_stop=self.run.check_stop) != prepared['sha256']):
                raise UnresolvedCommit('Published file changed after this commit')
            return self._receipt(prepared, context)
        if info == self.baseline:
            return None
        raise UnresolvedCommit('File output has an unknown or concurrent publication')

    def commit(self, prepared, context):
        with self._lock():
            receipt = self.inspect(prepared, context)
            if receipt is not None:
                return receipt
            path = self._prepared_path(prepared, context)
            try:
                if self.baseline is None:
                    os.link(path, self.target, follow_symlinks=False)
                else:
                    link = self.root / (context.commit_id + '.publish')
                    if link.exists() or link.is_symlink():
                        linked = _info(link)
                        if (linked['device'], linked['inode']) != (prepared['device'], prepared['inode']):
                            raise UnresolvedCommit('File publication staging changed')
                    else:
                        os.link(path, link, follow_symlinks=False)
                    os.replace(link, self.target)
            except OSError as error:
                if error.errno != errno.EXDEV:
                    raise
                self._publish_copy(path, prepared, context)
            self._sync(self.target.parent)
            return self._receipt(prepared, context)

    def abort(self, prepared, context):
        with self._lock():
            if self.inspect(prepared, context) is None:
                self._prepared_path(prepared, context).unlink()
                self._sync(self.root)
