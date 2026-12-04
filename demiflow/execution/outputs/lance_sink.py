"""Durable Lance adapter around the existing native writer and its CAS marker."""

from demiflow.execution.contracts.dataflow_errors import DataflowError

from demiflow.execution.contracts.errors import PublicationMismatch
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import uuid

from demiflow.data.datasink import Datasink
from demiflow.errors import LanceResourceNotFound, LanceWriteConflict, LanceWriteError
from demiflow.lance.model import LanceWriteReceipt
from demiflow.lance.storage import inspect_lance, open_lance_dataset, schema_hash
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, UnresolvedCommit, document, identity
from demiflow.execution.storage.state_artifacts import atomic_bytes
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded


from contextlib import contextmanager
from functools import partial


@contextmanager
def _merge_key_storage(run, maximum):
    """One original run-owned temporary: reserve before native page growth."""
    root = run.directory / 'scratch'
    root.mkdir(parents=True, exist_ok=True)
    path = root / ('lance-keys-' + uuid.uuid4().hex + '.sqlite')
    with run.temporary_artifacts() as allocate:
        allocate(path)
        reserved = 0
        def reserve(size):
            nonlocal reserved
            run.check_stop()
            if size > maximum:
                raise ExecutionBudgetExceeded('max_scratch_bytes', 'Merge keys exceed their original disk bound')
            if size > reserved:
                run.reserve_artifact_bytes(path, size)
                reserved = size
        try:
            yield path, reserve
        finally:
            path.unlink(missing_ok=True)


def bind_lance_target(run, scope_id, spec):
    """Bind one original publication scope to the observed version or absence."""
    key = scope_id + '-lance-target'
    declaration = dict(request_hash=spec.content_hash, uri=spec.uri, mode=spec.mode)
    binding = run.journal.source_binding(key)
    if binding is None:
        try:
            current = inspect_lance(spec.uri, None, spec.storage_options)
            base = current.resolved_version
        except LanceResourceNotFound:
            base = None
        if spec.mode == 'create' and base is not None:
            raise LanceWriteConflict('Create target already exists')
        if spec.expected_version is not None and base != spec.expected_version:
            raise LanceWriteConflict('Lance CAS baseline changed before source execution')
        if base is not None and spec.mode == 'overwrite' and spec.schema is not None:
            from .write_schema import overwrite_schema
            overwrite_schema(current.schema, spec.schema, run.limits)
        if base is not None and spec.mode == 'append' and spec.schema is not None:
            from demiflow.lance.storage import require_compatible_schema
            from demiflow.errors import InvalidLanceRequest
            try:
                require_compatible_schema(spec.schema, current.schema)
            except InvalidLanceRequest as exc:
                raise DataflowError('UNSUPPORTED_CAPABILITY',
                    'Append cannot change the fixed target schema in one native transaction') from exc
        binding = dict(declaration, base_version=base)
        run.journal.bind_source(run.fence, key, binding)
    if any(binding.get(key) != value for key, value in declaration.items()):
        raise RecoveryContractError('Lance output target binding changed')
    return binding


class LanceSink(Datasink):
    def __init__(self, action, spec, *, exact_merge_source=False, schema_merge_disk_bytes=None):
        self.action, self.run, self.spec = action, action.context, spec
        self.sink_id = "lance"
        self.exact_merge_source = exact_merge_source
        self.schema_merge_disk_bytes = schema_merge_disk_bytes
        self.root = self.run.directory / "materializations" / action.action_id / "lance"

    def write(self, blocks, context):
        raise RecoveryContractError("Lance sink requires the native commit protocol")

    def prepare(self, blocks, context):
        import pyarrow as pa
        try:
            current = inspect_lance(self.spec.uri, None, self.spec.storage_options)
            base = current.resolved_version
        except LanceResourceNotFound:
            base = None
        # Only preparation can establish a missing target binding. Read-only
        # historical inspection constructs this adapter without writing facts.
        target_binding = bind_lance_target(self.run, self.action.action_id, self.spec)
        if base != target_binding['base_version']:
            raise LanceWriteConflict('Lance target changed after its original admission')
        if self.spec.mode == "create" and base is not None:
            raise LanceWriteConflict("Create target already exists")
        if self.spec.expected_version is not None and base != self.spec.expected_version:
            raise LanceWriteConflict("Lance CAS baseline changed")
        schema_additions = (self.schema_merge_disk_bytes is not None
                            and bool(set(self.spec.schema.names) - set(current.schema.names)))
        if schema_additions:
            from demiflow.lance.schema_merge import added_columns
            added_columns(self.spec, current.schema)
        append_schema = current.schema if self.spec.mode == 'append' and base is not None else None
        overwrite_target = current.schema if self.spec.mode == 'overwrite' and base is not None else None
        if append_schema is not None and self.spec.schema is not None:
            from demiflow.lance.storage import require_compatible_schema
            require_compatible_schema(self.spec.schema, append_schema)
        self.root.mkdir(parents=True, exist_ok=True)
        path = self.root / (uuid.uuid4().hex + ".arrow")
        self.run.allocate_artifact(path)
        self.run.allocate_artifact(self._marker(context), commit_id=context.commit_id)
        writer = None
        rows = logical_bytes = 0
        schema = self.spec.schema
        inferred_schema = self.spec.schema is None and append_schema is None and overwrite_target is None
        inference_changed = False
        if overwrite_target is not None and schema is not None:
            from .write_schema import overwrite_schema
            schema = overwrite_schema(overwrite_target, schema, self.run.limits)
        try:
            with path.open("xb") as stream:
                from demiflow.lance.arrow_batches import arrow_batches
                for block in arrow_batches(blocks, self.run.limits):
                    self.run.check_stop()
                    if not isinstance(block, (pa.Table, pa.RecordBatch)):
                        raise RecoveryContractError("Lance staging requires native Arrow batches")
                    if overwrite_target is not None:
                        from .write_schema import overwrite_schema, complete_overwrite
                        if schema is None:
                            schema = overwrite_schema(overwrite_target, block.schema, self.run.limits)
                        block = complete_overwrite(block, schema, self.run.limits)
                    rows += block.num_rows
                    logical_bytes += block.nbytes
                    if rows > self.run.limits["max_output_rows"]:
                        raise ExecutionBudgetExceeded("max_output_rows", "Lance output exceeds row budget")
                    if logical_bytes > self.run.limits["max_output_bytes"]:
                        raise ExecutionBudgetExceeded("max_output_bytes", "Lance output exceeds byte budget")
                    # IPC framing/alignment plus retained buffers; native allocations
                    # remain covered by the driver isolation, not by this estimate.
                    self.run.reserve_artifact_bytes(path, stream.tell() + 2 * block.get_total_buffer_size() + 65536)
                    if inferred_schema and schema is not None:
                        from .write_schema import unify_inferred_nullable
                        unified = unify_inferred_nullable(schema, block.schema, self.run.limits)
                        inference_changed |= not unified.equals(schema, check_metadata=True) or not unified.equals(block.schema, check_metadata=True)
                        schema = unified
                    else:
                        schema = schema or block.schema
                    block_schema = schema if overwrite_target is not None else self.spec.schema or block.schema
                    if block.schema != block_schema:
                        from .write_schema import complete_nullable
                        block = complete_nullable(block, block_schema, self.run.limits)
                        if set(block.schema.names) == set(block_schema.names):
                            # Column order is supplied by the declared schema;
                            # row dictionaries may have canonicalized key order.
                            block = block.select(block_schema.names)
                        retained = block.get_total_buffer_size()
                        from demiflow.execution.contracts.record_codec import cast_allocation as _cast_allocation
                        allocation = _cast_allocation(
                            pa.Table.from_batches([block]) if isinstance(block, pa.RecordBatch) else block, block_schema)
                        if retained + allocation > self.run.limits['memory_bytes']:
                            raise RecoveryContractError('Lance cast coexistence exceeds publication resident budget before allocation')
                        # A permutation or metadata-only change borrows the same
                        # payload. The allocation proof already includes every
                        # new buffer alongside the retained original parent.
                        if block.schema != block_schema:
                            block = block.cast(block_schema)
                        logical = self.run.limits['max_row_bytes' if block.num_rows == 1 else 'max_batch_bytes']
                        if block.nbytes > logical:
                            raise RecoveryContractError('Lance cast output exceeds logical row/batch budget')
                    if append_schema is not None:
                        from demiflow.lance.storage import require_compatible_schema
                        require_compatible_schema(block.schema, append_schema)
                    writer = pa.ipc.new_stream(stream, block_schema)
                    if isinstance(block, pa.RecordBatch):
                        writer.write_batch(block)
                    else:
                        writer.write_table(block)
                    writer.close()
                    stream.flush()
                    self.run.reserve_artifact_bytes(path, stream.tell())
                if writer is None:
                    if schema is None and overwrite_target is not None:
                        schema = overwrite_target
                    if schema is None and self.spec.mode == 'merge' and base is not None:
                        schema = current.schema
                    if schema is None:
                        from demiflow.errors import InvalidLanceRequest
                        raise InvalidLanceRequest("Empty Lance output requires an explicit schema")
                    writer = pa.ipc.new_stream(stream, schema)
                    writer.close()
                stream.flush()
                os.fsync(stream.fileno())
                self.run.reserve_artifact_bytes(path, stream.tell())
        except BaseException:
            # Preparation only stages a local IPC file; nothing was published to
            # the target, so the original failure is kept as it is and never
            # reported as an indeterminate target commit.
            path.unlink(missing_ok=True)
            raise
        self.run.reserve('output_rows', rows, ceiling=self.run.limits['max_output_rows'],
            reservation_id=identity({'commit': context.commit_id, 'sink': self.sink_id,
                                     'component': 'output_rows'}))
        self.run.reserve_output('row_bytes', logical_bytes,
            reservation_id=identity({'commit': context.commit_id, 'sink': self.sink_id,
                                     'component': 'row_bytes'}))
        descriptor = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for raw in iter(lambda: stream.read(1024**2), b""):
                digest.update(raw)
        result = dict(path=str(path.relative_to(self.run.directory)), bytes=path.stat().st_size,
                      sha256=digest.hexdigest(), rows=rows, schema_hash=schema_hash(schema), base_version=base,
                      input_schema_hash=schema_hash(schema), effect='publish', target_rows_after=None)
        if self.spec.mode == 'merge':
            if base is None:
                raise LanceResourceNotFound('Merge requires its original existing target')
            result['schema_hash'] = schema_hash(current.schema)
        else:
            result['target_rows_after'] = (open_lance_dataset(self.spec.uri, base, self.spec.storage_options).count_rows()
                + rows if self.spec.mode == 'append' and base is not None else rows)
        if inference_changed:
            from demiflow.execution.contracts.record_schema import encode
            from .write_schema import schema_bounds
            result['inferred_schema'] = encode(schema, bounds=schema_bounds(self.run.limits))
        if self.spec.mode == 'merge':
            from demiflow.lance.schema_merge import persist_schema_merge
            result['schema_merge'] = persist_schema_merge(self.run,
                replace(self.spec, expected_version=base, schema=schema), source=path, source_rows=rows,
                root=self.root, disk_limit=self.schema_merge_disk_bytes or self.run.limits['max_scratch_bytes'],
                batch_rows=self.run.limits['batch_rows'], existing=not schema_additions)
            facts = result['schema_merge']['facts']
            result.update(schema_hash=facts['schema_hash'], target_rows_after=facts['target_rows'])
            if not schema_additions and not facts['updated'] and not facts['inserted']:
                result['effect'] = 'none'
        return result


    def _path(self, prepared):
        relative = Path(prepared["path"])
        path = self.run.directory / relative
        if relative.is_absolute() or ".." in relative.parts or not path.is_relative_to(self.root):
            raise RecoveryContractError("Lance staging reference escapes its owner")
        if any(p.is_symlink() for p in (path, *path.parents)) or path.stat().st_size != prepared["bytes"]:
            raise RecoveryContractError("Lance staging size differs")
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for raw in iter(lambda: stream.read(1024**2), b""):
                digest.update(raw)
        if digest.hexdigest() != prepared["sha256"]:
            raise RecoveryContractError("Lance staging checksum differs")
        return path

    def _receipt(self, native, context):
        native = replace(native, request_hash=self.spec.content_hash,
                         expected_version=self.spec.expected_version)
        return dict(commit_id=context.commit_id, sink_id=self.sink_id,
                    status="committed", data=native.to_dict())

    def _marker(self, context):
        from demiflow.execution.contracts.recovery_contract import identifier
        return self.root / (identifier(context.commit_id) + ".receipt.json")

    def inspect(self, prepared, context):
        import json
        if 'publication' not in prepared:
            self._path(prepared)
        if prepared.get('effect') == 'none':
            # An authenticated empty input with unchanged schema has no target
            # transaction. Keep the fixed base; do not fabricate a successor.
            facts = prepared.get('schema_merge', {}).get('facts', {})
            if (self.spec.mode != 'merge' or facts.get('kind') != 'existing_update.v1'
                    or facts['updated'] or facts['inserted']
                    or facts['rows'] != prepared['rows'] or facts['ignored'] != prepared['rows']
                    or facts['base'] != prepared['base_version'] or facts['schema_hash'] != prepared['schema_hash']
                    or facts['target_rows'] != prepared.get('target_rows_after')
                    or prepared.get('target_rows_after') is None or prepared['base_version'] is None):
                raise RecoveryContractError('Invalid no-effect Lance preparation')
            dataset = open_lance_dataset(self.spec.uri, prepared['base_version'], self.spec.storage_options)
            if (schema_hash(dataset.schema) != prepared['schema_hash']
                    or dataset.count_rows() != prepared['target_rows_after']):
                raise RecoveryContractError('No-effect merge differs from its original fixed target')
            native = LanceWriteReceipt(self.spec.content_hash, self.spec.uri, self.spec.expected_version,
                prepared['base_version'], prepared['rows'], 0, prepared['schema_hash'], 'committed',
                merge_stats=dict(updated_rows=0, inserted_rows=0, ignored_rows=facts['ignored']),
                input_schema_hash=prepared['input_schema_hash'], target_rows_after=prepared['target_rows_after'],
                effect='none')
            return self._receipt(native, context)
        marker = self._marker(context)
        if marker.exists():
            if marker.is_symlink() or marker.stat().st_size > 65536:
                raise RecoveryContractError("Invalid native Lance receipt")
            receipt = json.loads(marker.read_bytes())
            native = LanceWriteReceipt.from_dict(receipt["data"])
            if (native.uri != self.spec.uri or native.request_hash != self.spec.content_hash
                    or native.expected_version != self.spec.expected_version
                    or native.input_rows != prepared['rows']):
                raise RecoveryContractError('Native Lance receipt identity differs')
            dataset = open_lance_dataset(self.spec.uri, native.committed_version, self.spec.storage_options)
            if native.effect is not None and (
                    native.input_schema_hash != prepared.get('input_schema_hash')
                    or native.effect != prepared.get('effect')
                    or dataset.count_rows() != native.target_rows_after
                    or prepared.get('target_rows_after') not in (None, native.target_rows_after)):
                raise RecoveryContractError('Native Lance receipt differs from its original prepared facts')
            if schema_hash(dataset.schema) != native.schema_hash:
                raise RecoveryContractError("Committed Lance schema differs")
            if 'schema_merge' in prepared:
                original = prepared['schema_merge']['facts']
                counts = dict(updated_rows=original['updated'], inserted_rows=original.get('inserted', 0),
                              ignored_rows=original['rows'] - original['updated'] - original.get('inserted', 0))
                if (native.committed_version != original['base'] + 1
                        or native.schema_hash != original['schema_hash'] or native.merge_stats != counts
                        or dataset.count_rows() != original['target_rows']):
                    raise RecoveryContractError('Native Lance receipt differs from its prepared schema merge')
            if self.spec.mode != "merge":
                transaction = dataset.read_transaction(native.committed_version)
                actual = (transaction.transaction_properties or {}).get("__lance_commit_message")
                if actual != "demiflow-lance:" + context.commit_id:
                    raise RecoveryContractError("Native Lance publication identity differs")
            return receipt
        base = prepared["base_version"]
        expected = 1 if base is None else base + 1
        try:
            dataset = open_lance_dataset(self.spec.uri, None, self.spec.storage_options)
        except LanceResourceNotFound:
            if base is None:
                return None
            raise UnresolvedCommit("Previously bound Lance target disappeared")
        if dataset.version == base:
            return None
        if self.spec.mode == 'merge':
            raise UnresolvedCommit('Lance merge advanced without its original reliable receipt')
        try:
            committed = open_lance_dataset(self.spec.uri, expected, self.spec.storage_options)
        except LanceResourceNotFound as exc:
            raise UnresolvedCommit("Cannot establish the exact Lance successor") from exc
        transaction = committed.read_transaction(expected)
        actual = (transaction.transaction_properties or {}).get("__lance_commit_message")
        if actual != "demiflow-lance:" + context.commit_id:
            raise UnresolvedCommit("Lance successor does not prove this publication")
        if schema_hash(committed.schema) != prepared["schema_hash"]:
            raise RecoveryContractError("Lance successor schema differs")
        native = LanceWriteReceipt(request_hash=self.spec.content_hash, uri=self.spec.uri,
            expected_version=self.spec.expected_version, committed_version=expected,
            input_rows=prepared["rows"], written_rows=prepared["rows"],
            schema_hash=prepared["schema_hash"], status="committed")
        if prepared.get('input_schema_hash') is not None:
            native = replace(native, input_schema_hash=prepared['input_schema_hash'],
                target_rows_after=committed.count_rows(), effect=prepared['effect'])
            if prepared.get('target_rows_after') != native.target_rows_after:
                raise RecoveryContractError('Lance successor row count differs from its prepared total')
        return self._receipt(native, context)

    def commit(self, prepared, context):
        import pyarrow as pa
        from demiflow.lance.write import write_lance
        if 'publication' in prepared:
            raise RecoveryContractError('Retired terminal publication is inspection-only')
        known = self.inspect(prepared, context)
        if known is not None:
            return known
        path = self._path(prepared)
        effective = self.spec
        inferred_schema = None
        if 'inferred_schema' in prepared:
            from demiflow.execution.contracts.record_schema import decode
            from .write_schema import schema_bounds
            if self.spec.schema is not None:
                raise RecoveryContractError('Explicit Lance schema cannot acquire inferred types')
            inferred_schema = decode(prepared['inferred_schema'], bounds=schema_bounds(self.run.limits))
            if schema_hash(inferred_schema) != prepared['schema_hash']:
                raise RecoveryContractError('Prepared inferred Lance schema hash differs')
        if self.spec.mode in {"append", "overwrite"}:
            effective = replace(self.spec, mode="create" if prepared["base_version"] is None else self.spec.mode,
                                expected_version=prepared["base_version"])
        if self.spec.mode == 'merge':
            effective = replace(self.spec, expected_version=prepared['base_version'])
        if 'schema_merge' in prepared:
            from demiflow.lance.schema_merge import publish_schema_merge
            import time
            from datetime import timedelta

            schema = prepared['schema_merge']
            relative = Path(schema['stage'])
            stage = self.run.directory / relative
            if (relative.is_absolute() or '..' in relative.parts
                    or stage.parent != self.root or any(p.is_symlink() for p in (stage, *stage.parents))):
                raise RecoveryContractError('Lance schema merge stage escapes its original owner')
            timeout = timedelta(seconds=max(.001, self.run.deadline - time.time()))
            publish = publish_schema_merge
            if schema['facts'].get('kind') == 'existing_update.v1':
                from demiflow.lance.existing_merge import publish_existing_merge
                publish = publish_existing_merge
            receipt = publish(effective, schema['facts'], stage=stage,
                check_stop=self.run.check_stop, commit_timeout=timeout)
            if receipt.status != 'committed':
                raise UnresolvedCommit('Native Lance schema merge returned an indeterminate effect')
        elif (self.spec.mode == 'append' and self.spec.expected_version is None
                and prepared['base_version'] is not None and prepared['rows'] == 0):
            # Preserve default empty-append semantics using a native empty CAS
            # transaction. Explicit compare-and-append still rejects empty input.
            from demiflow.lance.storage import require_lance, require_compatible_schema
            native = require_lance()
            dataset = open_lance_dataset(self.spec.uri, prepared['base_version'], self.spec.storage_options)
            require_compatible_schema(dataset.schema, self.spec.schema)
            committed = native.LanceDataset.commit(self.spec.uri, native.LanceOperation.Append([]),
                read_version=prepared['base_version'], max_retries=0,
                storage_options=dict(self.spec.storage_options) or None,
                commit_message='demiflow-lance:' + context.commit_id)
            receipt = LanceWriteReceipt(request_hash=self.spec.content_hash, uri=self.spec.uri,
                expected_version=None, committed_version=committed.version, input_rows=0, written_rows=0,
                schema_hash=prepared['schema_hash'], status='committed')
        else:
            with path.open("rb") as stream:
                if self.spec.mode == 'overwrite' and prepared['base_version'] is not None:
                    # The prepared input includes target-owned nullable columns.
                    # The public declaration remains the original request identity.
                    effective = replace(effective, schema=pa.ipc.open_stream(stream).schema)
                    stream.seek(0)
                def original_batches():
                    previous_bytes = 0
                    while stream.tell() < prepared['bytes']:
                        # Each staged IPC segment's reader is closed when its
                        # batches are consumed or the native writer stops early.
                        with pa.ipc.open_stream(stream) as reader:
                            for batch in reader:
                                if inferred_schema is not None:
                                    from .write_schema import cast_inferred_nullable
                                    batch = cast_inferred_nullable(batch, inferred_schema, self.run.limits,
                                                                   retained_bytes=previous_bytes)
                                    previous_bytes = batch.get_total_buffer_size()
                                yield batch
                receipt = write_lance(effective, original_batches(), limits=self.run.limits, check_stop=self.run.check_stop,
                    operation_id=context.commit_id if effective.mode != "merge" else None,
                    _source_row_count=(prepared['rows'] if effective.mode == 'merge' and self.exact_merge_source else None),
                    _merge_key_storage=partial(_merge_key_storage, self.run))
        if receipt.status != "committed":
            raise LanceWriteError(receipt)
        if prepared.get('input_schema_hash') is not None:
            fixed = open_lance_dataset(self.spec.uri, receipt.committed_version, self.spec.storage_options)
            if schema_hash(fixed.schema) != prepared['schema_hash']:
                raise RecoveryContractError('Committed Lance schema differs from its prepared target')
            total = fixed.count_rows()
            if prepared.get('target_rows_after') not in (None, total):
                raise RecoveryContractError('Committed Lance total differs from its prepared target')
            receipt = replace(receipt, input_schema_hash=prepared['input_schema_hash'],
                target_rows_after=total, effect=prepared['effect'])
        result = self._receipt(receipt, context)
        raw = document(result, 65536)
        self.run.allocate_artifact(self._marker(context), commit_id=context.commit_id, size=len(raw))
        atomic_bytes(self._marker(context), raw)
        return result

    def abort(self, prepared, context):
        if self.inspect(prepared, context) is None and 'publication' not in prepared:
            self._path(prepared).unlink(missing_ok=True)
            if 'schema_merge' in prepared:
                # The target is proven unpublished: this preparation's own
                # staged new-field files go too. Their run storage charge stays
                # registered; deleting here refunds nothing.
                import shutil
                relative = Path(prepared['schema_merge']['stage'])
                stage = self.run.directory / relative
                if (relative.is_absolute() or '..' in relative.parts or stage.parent != self.root
                        or any(p.is_symlink() for p in (stage, *stage.parents))):
                    raise RecoveryContractError('Lance schema merge stage escapes its original owner')
                shutil.rmtree(stage, ignore_errors=False) if stage.exists() else None


def spec_from_identity(value):
    from demiflow.lance.model import LanceWriteSpec
    import pyarrow as pa
    if value['type'] != 'demiflow.lance.model.LanceWriteSpec':
        raise RecoveryContractError('Expected native Lance write declaration')
    fields = dict(value['fields'])
    schema = fields.get('schema')
    if schema is not None:
        fields['schema'] = pa.ipc.read_schema(pa.BufferReader(bytes.fromhex(schema['arrow_schema'])))
    return LanceWriteSpec(**fields)


def _validate_metadata(actual, version):
    if (type(actual) is not dict or type(actual.get('version')) is not int or actual['version'] != version
            or type(actual.get('schema_hash')) is not str or not actual['schema_hash']
            or type(actual.get('schema_identity')) is not str or not actual['schema_identity']
            or type(actual.get('row_count')) is not int or actual['row_count'] < 0):
        raise PublicationMismatch('Invalid fixed-version metadata response')

def verify_target_write_receipt(parsed, declaration, intent, *, expected_uri,
                                require_current_head, deadline, metadata_reader, check_deadline):
    """Verify this target's original receipt; the caller owns historical selection."""
    from demiflow.lance.preview import snapshot_metadata
    mode = None
    if declaration is not None:
        if declaration.get('kind') != 'write_table':
            raise PublicationMismatch('Output is not an original native write action')
        declared = spec_from_identity(declaration['sink'])
        request_hash, mode = declared.content_hash, declared.mode
        if intent is not None and intent.get('request_hash') != request_hash:
            raise PublicationMismatch('Write observation differs from original declaration')
    elif intent is not None:
        request_hash = intent['request_hash']
        from demiflow.lance.model import _json_hash
        original_spec = intent.get('spec')
        if (type(original_spec) is not dict or original_spec.get('kind') not in
                {'create', 'append', 'overwrite', 'merge'}
                or _json_hash(original_spec) != request_hash):
            raise PublicationMismatch('Write observation lacks its original mode and request declaration')
        mode = original_spec['kind']
    else:
        raise PublicationMismatch('Write receipt has no original request identity')
    if parsed.uri != expected_uri or parsed.request_hash != request_hash:
        raise PublicationMismatch('Write receipt identity differs')
    check_deadline(deadline)
    actual = (metadata_reader or snapshot_metadata)(expected_uri, parsed.committed_version)
    _validate_metadata(actual, parsed.committed_version)
    check_deadline(deadline)
    if actual['schema_hash'] != parsed.schema_hash:
        raise PublicationMismatch('Committed table differs from receipt')
    if parsed.target_rows_after is not None:
        if actual['row_count'] != parsed.target_rows_after:
            raise PublicationMismatch('Committed table differs from the original exact target total')
    elif mode in ('append', 'merge'):
        # written_rows counts this write only; the table also holds its earlier
        # rows. Without the original target total the receipt can prove only
        # that the fixed version holds at least the rows this write added.
        added = parsed.written_rows if mode == 'append' else (parsed.merge_stats or {}).get('inserted_rows', 0)
        if actual['row_count'] < added:
            raise PublicationMismatch('Committed table holds fewer rows than this write added')
    elif actual['row_count'] != parsed.written_rows:
        raise PublicationMismatch('Committed table differs from receipt')
    if require_current_head:
        if inspect_lance(expected_uri).resolved_version != parsed.committed_version:
            raise PublicationMismatch('Output head differs from owned version')
        if intent is None:
            raise PublicationMismatch('Committed write has no original intent')
        dataset = open_lance_dataset(expected_uri, parsed.committed_version, ())
        transaction = dataset.read_transaction(parsed.committed_version)
        if transaction.transaction_properties.get('__lance_commit_message') != 'demiflow-lance:' + intent['operation_id']:
            raise PublicationMismatch('Output operation marker differs')
    return actual


def verify_target_stage(*, expected_uri, version, expected_schema_identity,
                        require_current_head, deadline, metadata_reader, check_deadline):
    """Verify the fixed target version selected by the historical reader."""
    from demiflow.lance.preview import snapshot_metadata
    check_deadline(deadline)
    actual = (metadata_reader or snapshot_metadata)(expected_uri, version)
    _validate_metadata(actual, version)
    check_deadline(deadline)
    if actual['schema_identity'] != expected_schema_identity:
        raise PublicationMismatch('Committed stage schema differs')
    if require_current_head and inspect_lance(expected_uri).resolved_version != version:
        raise PublicationMismatch('Stage head differs from owned version')
    return actual


def inspect_prepared_write(native_action, spec, prepared, *, make_context):
    """Recreate the original target/composite, then inspect with the original context."""
    sink = LanceSink(native_action, spec)
    composite = type(prepared) is dict and {'objects', 'rows'} <= set(prepared)
    if composite:
        from demiflow.execution.outputs.object_sink import ObjectRowsSink
        sink = ObjectRowsSink.for_inspection(native_action, sink, prepared)
    receipt = sink.inspect(prepared, make_context())
    return receipt


class _BatchSink:
    """Native prepared table publication, or verified reference-only receipt."""
    sink_id='lance'
    def __init__(self, scope, declaration, *, store=None, bounds=None, parent_action_id=None):
        # RunAction seals the original bounded JSON document. In particular a
        # predecessor pair becomes a JSON list; compare that same representation
        # on both first dispatch and recovery without weakening the scope check.
        import json
        declaration = json.loads(document(declaration))
        self.scope,self.declaration=scope,declaration
        self._material = None
        from demiflow.execution.outputs.write_operator import WRITE_SCHEMA
        self.graph_write = declaration.get('schema') == WRITE_SCHEMA
        if self.graph_write:
            from demiflow.execution.outputs.sinks import resolve_native_target
            self.sink_id = declaration['sink_id']
            from .material_batches import MaterialBatchSink
            from demiflow.collect.document_library_target import TARGET_SCHEMA
            if declaration['target'].get('schema') == TARGET_SCHEMA:
                if store is None or bounds is None or parent_action_id is None:
                    raise DataflowError('FENCED', 'Material batch lacks its original owner and store binding')
                self._material = MaterialBatchSink(scope, declaration, store=store, bounds=bounds,
                                                   parent_action_id=parent_action_id)
                self.native = self._material.native
                self.store, self.bounds = store, bounds
                return
            self.spec = spec_from_identity(declaration['target'])
            self.native = (resolve_native_target(scope, self.spec, write_options=declaration['write_options'])
                           if declaration['no_effect'] is None else None)
            if self.native is not None and hasattr(self.native, '_marker'):
                self._marker = self.native._marker
            return
        spec=declaration['spec']
        if spec is not None:
            self.native=LanceSink(scope,spec_from_identity(spec))
            self._marker=self.native._marker  # Original coordinator releases its atomic marker staging grant.
        else:self.native=None

    def _check_context(self, context, *, preparing=False):
        run = self.scope.context
        if (context.run_id != run.ref.run_id or context.action_id != self.scope.action_id
                or context.attempt != run.attempt or context.fence != run.fence):
            raise DataflowError('FENCED', 'Batch context differs from its original scope owner')
        fact = run.journal.execution_commit(context.commit_id)
        if (fact is None or fact['action_id'] != self.scope.action_id
                or context.commit_id != identity([run.ref.run_id, self.scope.action_id, fact['sequence']])
                or self.sink_id not in fact['intent']['sinks']):
            raise DataflowError('FENCED', 'Batch context lacks its original commit intent')
        if self.graph_write and self.scope.declaration != self.declaration:
            raise DataflowError('FENCED', 'Batch declaration differs from its sealed scope')
        if preparing:
            with run.journal.execution_guard(context.fence):
                pass

    def prepare(self, blocks, context):
        self._check_context(context, preparing=True)
        if self._material is not None:
            return self._material.prepare(blocks, context)
        result = {'native':self.native.prepare(blocks,context) if self.native else None,
                  'reference':self.declaration['reference'],'request_key':self.declaration['request_key']}
        if self.graph_write:
            result['no_effect'] = self.declaration['no_effect']
        return result

    def inspect(self, prepared, context):
        self._check_context(context)
        if self._material is not None:
            return self._material.inspect(prepared, context)
        if self.graph_write:
            return self._inspect_graph_batch(prepared, context)
        if prepared['request_key']!=self.declaration['request_key']:
            raise DataflowError('CORRUPT_ARTIFACT','Stream prepared request differs')
        if prepared['reference'] != self.declaration['reference']:
            raise DataflowError('CORRUPT_ARTIFACT','Stream prepared reference differs from its declaration')
        if (prepared['native'] is None) != (self.native is None):
            raise DataflowError('CORRUPT_ARTIFACT','Stream prepared native sink differs from its declaration')
        if self.native:
            receipt=self.native.inspect(prepared['native'],context)
            if receipt is None:return None
            version=receipt['data']['committed_version']
            reference={'uri':self.native.spec.uri,'version':version}
            native=receipt['data']
        else:
            reference=prepared['reference'];native=None
            if reference is not None:
                from demiflow.lance.storage import open_lance_dataset
                from demiflow.lance.schema import schema_identity
                table=open_lance_dataset(reference['uri'],reference['version'],None)
                if schema_identity(table.schema)!=self.declaration['schema_identity']:
                    raise DataflowError('CORRUPT_ARTIFACT','Stream saved reference schema differs')
        return {'commit_id':context.commit_id,'sink_id':'lance','status':'committed',
                'data':{'reference':reference,'native':native,'request_key':self.declaration['request_key']}}

    def _inspect_graph_batch(self, prepared, context):
        from demiflow.execution.contracts.recovery_contract import validate_receipt

        if (set(prepared) != {'native', 'reference', 'request_key', 'no_effect'}
                or any(prepared[key] != self.declaration[key] for key in ('reference', 'request_key', 'no_effect'))
                or (prepared['native'] is None) != (self.native is None)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Prepared fixed write differs from the original scope')
        if self.native is not None:
            native = self.native.inspect(prepared['native'], context)
            if native is None:
                return None
            validate_receipt(native, context, self.native.sink_id)
        else:
            native = self._verify_graph_no_effect(prepared)
        return dict(commit_id=context.commit_id, sink_id=self.sink_id, status='committed',
                    data=dict(reference=prepared['reference'], native=native,
                              request_key=prepared['request_key'], no_effect=prepared['no_effect']))

    def _verify_graph_no_effect(self, prepared):
        no_effect, reference = prepared['no_effect'], prepared['reference']
        from demiflow.lance.storage import require_compatible_schema
        batch = self.declaration['batch']
        reason = 'finish' if batch['finish'] else 'empty_selection'
        if no_effect['reason'] != reason or not batch['finish'] and batch.get('selected') != []:
            raise DataflowError('CORRUPT_ARTIFACT', 'No-effect scope did not select an empty target range')
        if reference is not None:
            if reference['uri'] != self.spec.uri:
                raise DataflowError('CORRUPT_ARTIFACT', 'No-effect reference differs from the original target')
            dataset = open_lance_dataset(self.spec.uri, reference['version'])
            if self.spec.mode == 'overwrite':
                from .write_schema import overwrite_schema
                if self.spec.schema is not None:
                    overwrite_schema(dataset.schema, self.spec.schema, self.scope.context.limits)
            else:
                require_compatible_schema(dataset.schema, self.spec.schema)
        scope, commit, sink = (no_effect[key] for key in (
            'previous_scope_key', 'previous_commit_id', 'previous_sink_id'))
        if scope is None:
            if commit is not None or sink is not None:
                raise DataflowError('CORRUPT_ARTIFACT', 'No-effect scope has a partial predecessor')
            if reference is None:
                if batch['finish'] or self.spec.mode not in {'create', 'overwrite'}:
                    raise DataflowError('CORRUPT_ARTIFACT', 'No-effect scope lost its fixed target baseline')
            elif (self.spec.expected_version is not None and self.spec.expected_version != reference['version']
                  or batch['finish'] and self.spec.mode != 'append'):
                raise DataflowError('CORRUPT_ARTIFACT', 'No-effect scope differs from its fixed Lance baseline')
            return None
        fact = self.scope.context.journal.latest_execution_commit(scope)
        if (fact is None or fact['status'] != 'acked' or fact['commit_id'] != commit
                or sink != self.sink_id or sink not in fact['receipts']):
            raise DataflowError('CORRUPT_ARTIFACT', 'No-effect scope has no original preceding receipt')
        data = fact['receipts'][sink]['data']
        native = data['native']
        original = data['reference']
        if native is not None:
            original = dict(uri=native['data']['uri'], version=native['data']['committed_version'])
        if original != reference:
            raise DataflowError('CORRUPT_ARTIFACT', 'No-effect scope differs from its preceding confirmed reference')
        return native

    def inspect_recorded(self, prepared, context, receipt):
        self._check_context(context)
        if self._material is not None:
            return self._material.inspect_recorded(prepared, context, receipt)
        if self.inspect(prepared, context) != receipt:
            raise DataflowError('CORRUPT_ARTIFACT', 'Recorded batch differs from its original native result')
        return receipt

    def commit(self, prepared, context):
        self._check_context(context)
        if self._material is not None:
            return self._material.commit(prepared, context)
        known = self.inspect(prepared, context)
        if known is not None:
            return known
        # inspect validated the original envelope before any external effect.
        self.native.commit(prepared['native'], context)
        return self.inspect(prepared, context)

    def abort(self, prepared, context):
        if self._material is not None:
            return self._material.abort(prepared, context)
        if self.native:
            self.inspect(prepared, context)
            self.native.abort(prepared['native'], context)

    def close(self):
        if self._material is not None:
            self._material.close()


def create_target_absent_binding(run_id, action_id, declaration, intent):
    """Derive a create admission identity from native facts, without storage IO."""
    from demiflow.errors import DemiflowError
    from demiflow.execution.outputs.lance_sink import spec_from_identity
    if (type(declaration) is not dict or declaration.get('kind') != 'write_table'
            or type(intent) is not dict or intent.get('kind') != 'write_table'):
        return None
    try:
        spec = spec_from_identity(declaration['sink'])
        if (spec.mode != 'create' or spec.expected_version is not None
                or intent.get('spec') != spec.to_dict()
                or intent.get('request_hash') != spec.content_hash
                or intent.get('operation_id') != identity([run_id, action_id, 1])):
            return None
    except (KeyError, TypeError, ValueError, DemiflowError, RecoveryContractError):
        return None
    return dict(kind='create-target-absent', action_id=action_id,
                operation_id=intent['operation_id'], request_hash=spec.content_hash,
                uri=spec.uri, mode='create')
