"""Sinks implementation."""
from __future__ import annotations

import hashlib
import inspect
import json
import os
from collections.abc import Mapping
from demiflow.data.datasink import Datasink, WriteContext
from demiflow.execution.contracts.dataflow import ArtifactRef, DriverServices, KernelSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, UnresolvedCommit, document, identifier, identity
from demiflow.execution.storage.state_artifacts import atomic_bytes
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields as _artifact_json, decode_sink_reference as _artifact_from_json
from demiflow.execution.contracts.dataflow_codec import _COMBINED_SCHEMA, _PUBLICATION_SCHEMA
_DURABLE_METHODS = ("prepare", "commit", "inspect", "abort")


def write_external_content_declarations(spec: KernelSpec):
    """Project sealed material-target stores without constructing a target.

    14 uses this during ordinary preparation; 15 uses the same projection when
    authenticating the original scope. Domain paths and provider declarations
    belong to the approved target adapter, not the common write machinery.
    """
    if type(spec) is not KernelSpec:
        raise DataflowError('INVALID_CONTRACT', 'Write declaration requires its sealed KernelSpec')
    if spec.kind != 'WriteOp' or spec.configuration.get('target_kind') != 'material_batch':
        return ()
    from demiflow.collect.document_library_target import external_content_declarations
    return external_content_declarations(spec.configuration.get('target'))


def describe_sink_program(target, *, describe_code):
    """Project the existing seal identity without constructing a target adapter.

    Module 12 owns target declarations; 06 supplies its unchanged class code-pin
    encoder. A custom target's original recovery_identity is its passive user
    declaration, not a capability grant or a request to start the target.
    """
    from demiflow.lance.model import LanceWriteSpec

    if isinstance(target, LanceWriteSpec):
        return {"sink": "demiflow.lance.spec", "declaration": target.to_dict()}
    if not isinstance(target, Datasink):
        raise DataflowError('INVALID_CONTRACT', 'Terminal sink program is not a Datasink')
    try:
        declaration = target.recovery_identity()
    except NotImplementedError as exc:
        raise DataflowError('INVALID_CONTRACT',
                            'Sink program lacks a durable recovery identity') from exc
    return {"sink": describe_code(type(target)), "declaration": declaration}


def _custom_kind(sink):
    """Class methods are passive facts; user booleans cannot grant capabilities."""
    kind = type(sink)
    if Datasink not in type.__getattribute__(kind, '__mro__'):
        raise DataflowError('INVALID_CONTRACT', 'Custom write target must be a Datasink')
    implemented = []
    for method in (*_DURABLE_METHODS, 'write', 'recovery_identity'):
        impl = inspect.getattr_static(kind, method, None)
        if type(impl) in (staticmethod, classmethod):
            impl = impl.__func__
        implemented.append(callable(impl) and impl is not getattr(Datasink, method))
    if not implemented[-1]:
        raise DataflowError('INVALID_CONTRACT', 'Custom write requires an immutable target identity')
    if all(implemented[:4]):
        return 'durable'
    if any(implemented[:4]) or not implemented[4]:
        raise DataflowError('INVALID_CONTRACT', 'Custom write must implement write or all four commit methods')
    return 'callback'


class _CallbackSink(Datasink):
    """A borrowed input scope, with no invented durable publication query."""
    def __init__(self, target, action, *, sink_id='datasink'):
        self.target, self.action, self.sink_id = target, action, sink_id
        self._blocks = None
        self._prepared = None

    def prepare(self, blocks, context):
        if self._blocks is not None:
            raise RecoveryContractError('Callback already holds an original input scope')
        prepared = dict(schema='demiflow.callback-write.v1', run_id=context.run_id,
            action_id=context.action_id, commit_id=context.commit_id, sink_id=self.sink_id,
            target=self.target.recovery_identity(), scope=self.action.declaration)
        document(prepared, self.action.context.limits['max_state_bytes'])
        self._blocks, self._prepared = blocks, prepared
        return prepared

    def commit(self, prepared, context):
        from dataclasses import asdict
        from demiflow.data.datasink import WriteResult, validate_write_result

        if (self._blocks is None or prepared != self._prepared
                or prepared['commit_id'] != context.commit_id):
            raise UnresolvedCommit('Callback has no borrowed original input for first dispatch')
        blocks, self._blocks = self._blocks, None
        try:
            result = self.target.write(blocks, context)
            if not isinstance(result, WriteResult):
                raise RecoveryContractError('Datasink.write must return WriteResult')
            validate_write_result(result)
            if result.failed_rows:
                raise UnresolvedCommit('Datasink.write reported unsuccessful rows')
            receipt = dict(commit_id=context.commit_id, sink_id=self.sink_id,
                           status='committed', data=asdict(result))
            document(receipt, self.action.context.limits['max_state_bytes'])
            return receipt
        finally:
            import sys
            failing = sys.exc_info()[0] is not None
            close = getattr(blocks, 'close', None)
            if close is not None:
                try:
                    close()
                except BaseException:
                    if not failing:
                        raise

    def inspect(self, prepared, context):
        raise UnresolvedCommit('Write callback cannot query an uncertain external publication')

    def inspect_recorded(self, prepared, context, receipt):
        expected = dict(schema='demiflow.callback-write.v1', run_id=context.run_id,
            action_id=context.action_id, commit_id=context.commit_id, sink_id=self.sink_id,
            target=self.target.recovery_identity(), scope=self.action.declaration)
        if prepared != expected:
            raise RecoveryContractError('Recorded callback differs from its original prepared declaration')
        return receipt

    def abort(self, prepared, context):
        # No private staging was created. An unknown external effect is never undone.
        return None


def _staging_participants(sink):
    """Platform sinks under ``sink`` that own a receipt marker with atomic staging."""
    from .target_residency import OwnedTarget
    from .object_sink import ObjectRowsSink, ObjectSink
    from .block_sink import BlockSink
    from .lance_sink import LanceSink, _BatchSink
    from .material_batches import MaterialBatchSink
    if type(sink) is OwnedTarget:
        return _staging_participants(sink.native)
    if type(sink) is ObjectRowsSink:
        found = _staging_participants(sink.rows)
        for child in sink.object_sinks.values():
            found += _staging_participants(child)
        return found
    if type(sink) in (_BatchSink, MaterialBatchSink):
        native = getattr(sink, 'native', None)
        return _staging_participants(native) if native is not None else []
    # Only these platform adapters have a managed marker; a custom sink's own
    # ``_marker`` attribute is never executed.
    return [sink] if type(sink) in (BlockSink, LanceSink, ObjectSink, _DataflowArtifactSink) else []


def _declared_sink_ids(sink):
    """Every identity this sink's own receipts may carry; empty when it declares none.

    A wrapper answers with its row sink's identity and with the identity it
    was given itself, but never with its placeholder for a row sink that has
    none. A file sink's receipts always name ``file``.
    """
    from .target_residency import OwnedTarget
    from .object_sink import ObjectRowsSink
    from .file_sink import FileSink
    if type(sink) is OwnedTarget:
        return _declared_sink_ids(sink.native)
    if type(sink) is ObjectRowsSink:
        found = _declared_sink_ids(sink.rows)
        if getattr(sink.rows, 'sink_id', None) is not None or sink.sink_id != 'output':
            found = found | {sink.sink_id}
        return found
    if type(sink) is FileSink:
        return {'file'}
    declared = getattr(sink, 'sink_id', None) or getattr(sink, '_sink_id', None)
    return set() if declared is None else {declared}


def settle_publication_staging(sink, prepared, receipt, context) -> None:
    """Settle this sink's own removed atomic staging after a confirmed publication.

    The same original prepared descriptor, receipt and context are checked
    first. Then every managed atomic temporary of this publication is really
    cleaned: a leftover staging file is removed and its registration released
    through the original run ledger. Returning means every such responsibility
    has ended. A removal that fails, a symlink, or a release that does not
    confirm raises the original error: the prepared descriptor and receipt are
    untouched and the same call is repeated. Nothing
    is published or aborted, and no durable receipt or material is removed. A
    sink without managed temporaries is a no-op. Composite and owned targets
    are resolved here.
    """
    from demiflow.execution.contracts.recovery_contract import validate_receipt
    if not isinstance(prepared, Mapping):
        raise DataflowError('INVALID_CONTRACT', 'Staging settlement requires the original prepared descriptor')
    sink_id = receipt.get('sink_id') if isinstance(receipt, Mapping) else None
    validate_receipt(dict(receipt) if isinstance(receipt, Mapping) else receipt, context, sink_id)
    declared = _declared_sink_ids(sink)
    if declared and sink_id not in declared:
        raise DataflowError('INVALID_CONTRACT', 'Staging settlement receipt belongs to another sink')
    for participant in _staging_participants(sink):
        marker = participant._marker(context)
        staging = marker.with_name(marker.name + '.staging')
        run = getattr(participant, 'run', None)
        if run is None:
            run = participant._action.context
        if any(part.is_symlink() for part in (staging, *staging.parents)):
            # Never followed or removed: this is not the file this sink wrote.
            raise RecoveryContractError('Publication staging path contains a symlink')
        if staging.exists():
            # The receipt is confirmed, so this is only the leftover atomic
            # temporary of this same publication. Its removal is the real
            # cleanup; a removal that fails propagates and nothing is settled.
            staging.unlink()
            descriptor = os.open(staging.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        # The original ledger releases only a file that is really gone and
        # raises its own retryable error otherwise. Nothing is skipped here.
        run.release_temporaries([staging])


def publication_has_no_lookup(sink, prepared):
    """Trusted adapter fact used by 13, never a user-provided capability flag."""
    from .target_residency import OwnedTarget
    if type(sink) is OwnedTarget:
        return publication_has_no_lookup(sink.native, prepared)
    from .object_sink import ObjectRowsSink, is_object_write_preparation
    if type(sink) is ObjectRowsSink and is_object_write_preparation(prepared):
        body = sink.write_preparation(prepared)
        return publication_has_no_lookup(sink.rows, body['rows'])
    from demiflow.collect.document_publication import DocumentPublicationSink
    from .material_batches import MaterialBatchSink
    from .lance_sink import _BatchSink
    if type(sink) is _BatchSink and sink._material is not None:
        return publication_has_no_lookup(sink._material, prepared)
    return (type(sink) in (_CallbackSink, DocumentPublicationSink)
            or type(sink) is MaterialBatchSink and sink.native is not None)


def publication_absence_is_verified(sink, prepared):
    """Only platform adapters can turn an absent lookup into a repeat grant.

    A custom four-method implementation may prove a positive receipt, but its
    declaration alone cannot prove that a missing receipt means no effect.
    """
    from .target_residency import OwnedTarget
    if type(sink) is OwnedTarget:
        return publication_absence_is_verified(sink.native, prepared)
    from .object_sink import ObjectRowsSink, is_object_write_preparation, ObjectSink
    if type(sink) is ObjectRowsSink and is_object_write_preparation(prepared):
        body = sink.write_preparation(prepared)
        return publication_absence_is_verified(sink.rows, body['rows'])
    from .block_sink import BlockSink
    from .file_sink import FileSink
    from .lance_sink import LanceSink, _BatchSink
    if type(sink) is _BatchSink and sink._material is not None:
        return publication_absence_is_verified(sink._material, prepared)
    from .write_projection import NoEffectSink
    from .training_publication import ModelManifestSink
    return type(sink) in (BlockSink, FileSink, LanceSink, _BatchSink, ObjectSink,
                          NoEffectSink, ModelManifestSink, _DataflowArtifactSink)


def inspect_recorded_publication(sink, prepared, context, receipt):
    """Keep independently verifiable local material beside a recorded callback receipt."""
    from .target_residency import OwnedTarget
    if type(sink) is OwnedTarget:
        result = inspect_recorded_publication(sink.native, prepared, context, receipt)
        sink.check()
        return result
    from .object_sink import ObjectRowsSink, is_object_write_preparation
    if type(sink) is ObjectRowsSink and is_object_write_preparation(prepared):
        return sink.inspect_recorded(prepared, context, receipt)
    from demiflow.collect.document_publication import DocumentPublicationSink
    from .material_batches import MaterialBatchSink
    from .lance_sink import _BatchSink
    if type(sink) in (DocumentPublicationSink, MaterialBatchSink, _BatchSink):
        return sink.inspect_recorded(prepared, context, receipt)
    if type(sink) is _CallbackSink:
        return sink.inspect_recorded(prepared, context, receipt)
    return receipt




def check_write_declaration(target, *, mode, on, when_not_matched):
    """Check passive public options against the original target declaration."""
    from demiflow.lance.model import LanceWriteSpec
    describe_target(target, mode=mode)
    if mode == 'merge':
        if type(target) is not LanceWriteSpec or tuple(on) != target.on or when_not_matched != target.when_not_matched:
            raise DataflowError('INVALID_CONTRACT', 'Write matching options differ from the sealed target')
    elif on or when_not_matched not in (None, 'error'):
        raise DataflowError('INVALID_CONTRACT', 'Matching options require merge')


def describe_target(target, *, mode: str, commit_scope: str | None = None) -> Mapping:
    """Read platform capabilities and the target's passive publication scope."""
    from demiflow.execution.outputs.file_sink import FileSink, FileWriteTarget
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.lance.model import LanceWriteSpec
    from demiflow.collect.document_library_target import DocumentLibraryTarget

    if type(mode) is not str or mode not in {'create', 'append', 'overwrite', 'merge'}:
        raise DataflowError('INVALID_CONTRACT', 'Write mode must be create, append, overwrite or merge')
    if type(target) is LanceSink:
        target = target.spec
    lookup, prepared, output_ref, reference_kind = 'none', False, False, None
    extra = {}
    if type(target) is DocumentLibraryTarget:
        modes, declared = ('append',), 'batch'
        prepared, output_ref, reference_kind = True, True, 'material'
        extra['fixed_input_batch_rows'] = target.batch_rows
    elif type(target) is LanceWriteSpec:
        modes, declared = ('create', 'append', 'overwrite', 'merge'), target.commit_scope
        if mode != target.mode:
            raise DataflowError('INVALID_CONTRACT', 'Write mode differs from its sealed Lance declaration')
        lookup, prepared, output_ref = ('limited' if mode == 'merge' else 'supported'), True, True
        reference_kind = 'lance'
    elif type(target) in (FileWriteTarget, FileSink):
        modes, declared, lookup, prepared = ('create', 'overwrite'), 'whole', 'supported', True
    else:
        custom = _custom_kind(target)
        modes, declared = ('append',), 'whole'
        lookup = 'limited' if custom == 'durable' else 'none'
    if mode not in modes or (commit_scope is not None and commit_scope != declared):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write mode or scope differs from its target capability',
                            context={'mode': mode, 'commit_scope': commit_scope})
    return dict(modes=modes, scopes=(declared,), commit_scope=declared, selection=True,
                commit_lookup=lookup, durable_prepare=prepared, output_ref=output_ref,
                reference_kind=reference_kind, controlled_attempts=False, **extra)



def _check_target_options(target, options):
    capabilities = describe_target(target, mode=options['mode'], commit_scope=options['commit_scope'])
    if "on" in options or "when_not_matched" in options:
        check_write_declaration(target, mode=options["mode"], on=options.get("on", ()),
                                when_not_matched=options.get("when_not_matched", "error"))
    if options.get('request_policy') is not None and not capabilities['controlled_attempts']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot control its actual request attempts')


def resolve_native_target(action, target_identity, *, write_options, exact_merge_source=False,
                          schema_merge_disk_bytes=None, material_store=None, material_bounds=None,
                          selected_rows=None, material_sink_id=None):
    """Bind a checked declaration to its existing publication implementation."""
    from demiflow.execution.outputs.file_sink import FileSink, FileWriteTarget
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.lance.model import LanceWriteSpec

    if isinstance(target_identity, Mapping):
        if target_identity.get('type') == 'demiflow.lance.model.LanceWriteSpec':
            from .lance_sink import spec_from_identity
            target_identity = spec_from_identity(target_identity)
        elif set(target_identity) == {'format', 'path', 'options'}:
            target_identity = FileWriteTarget.from_arguments(target_identity)
        else:
            raise DataflowError('INVALID_CONTRACT', 'Unknown sealed write target declaration')
    checked_options = write_options
    if type(target_identity) is LanceWriteSpec and target_identity.mode != write_options['mode']:
        # Only an original subsequent batch may lower create/overwrite to
        # append. Its actual predecessor ACK supplies the exact fixed version.
        from .write_operator import WRITE_SCHEMA
        from demiflow.execution.seal.program_identity import describe
        declaration = action.declaration
        previous = declaration.get('previous_scope')
        if (declaration.get('schema') != WRITE_SCHEMA or declaration.get('target') != describe(target_identity)
                or declaration.get('write_options') != write_options
                or write_options['commit_scope'] != 'batch' or target_identity.commit_scope != 'batch'
                or write_options['mode'] not in {'create', 'overwrite'} or target_identity.mode != 'append'
                or type(previous) not in (tuple, list) or len(previous) != 2):
            raise DataflowError('FENCED', 'Effective batch mode has no original ordered scope')
        fact = action.context.journal.latest_execution_commit(previous[0])
        if fact is None or fact['status'] != 'acked' or fact['commit_id'] != previous[1]:
            raise DataflowError('FENCED', 'Effective batch mode lost its original predecessor ACK')
        receipt = fact['receipts'][declaration['sink_id']]['data']
        native, reference = receipt.get('native'), receipt.get('reference')
        if native is not None:
            from demiflow.lance.model import LanceWriteReceipt
            parsed = LanceWriteReceipt.from_dict(native['data'])
            uri, version = parsed.uri, parsed.committed_version
        elif reference is not None:
            uri, version = reference['uri'], reference['version']
        else:
            raise DataflowError('FENCED', 'Effective batch mode has no confirmed target version')
        if (uri, version) != (target_identity.uri, target_identity.expected_version):
            raise DataflowError('FENCED', 'Effective batch target differs from its original predecessor')
        checked_options = {**write_options, 'mode': 'append'}
    _check_target_options(target_identity, checked_options)
    from demiflow.collect.document_library_target import DocumentLibraryTarget
    if type(target_identity) is DocumentLibraryTarget:
        if material_store is None or material_bounds is None or material_sink_id is None:
            raise DataflowError('INVALID_CONTRACT', 'Material target requires its original fixed publication services')
        from demiflow.collect.document_publication import DocumentPublicationSink
        return DocumentPublicationSink(target_identity, action, material_store, material_bounds,
                                       sink_id=material_sink_id, rows=selected_rows)
    if type(target_identity) is LanceWriteSpec:
        return LanceSink(action, target_identity, exact_merge_source=exact_merge_source,
                         schema_merge_disk_bytes=schema_merge_disk_bytes)
    if type(target_identity) is FileWriteTarget:
        return FileSink(action, target_identity, mode=write_options['mode'])
    if _custom_kind(target_identity) == 'callback':
        return _CallbackSink(target_identity, action, sink_id=custom_sink_id(target_identity))
    return target_identity


def custom_sink_id(target):
    sink_id = inspect.getattr_static(target, 'sink_id', 'datasink')
    identifier(sink_id)
    return sink_id


def make_sink_adapter(spec: KernelSpec, *, services: DriverServices) -> Datasink:
    if not isinstance(spec, KernelSpec):
        raise DataflowError("INVALID_CONTRACT", "make_sink_adapter requires a KernelSpec")
    config = spec.configuration
    if not isinstance(config, Mapping):
        raise DataflowError("INVALID_CONTRACT", "Sink kernel configuration must be a mapping")
    candidate = config.get("sink", config.get("datasink"))
    if candidate is not None:
        _check_target_options(candidate, dict(mode="append", commit_scope="whole",
            request_policy=config.get("request_policy")))
        # A real native/custom Datasink keeps its own recover/commit capability.
        return (candidate if _custom_kind(candidate) == 'durable'
                else _CallbackSink(candidate, services.action,
                                   sink_id=config.get('sink_id') or spec.kind))
    sink_id = config.get("sink_id") or spec.kind
    if type(sink_id) is not str:
        raise DataflowError("INVALID_CONTRACT", "Sink id must be a string")
    identifier(sink_id)
    from demiflow.execution.contracts.dataflow import thaw_record_value
    pure = thaw_record_value({k: v for k, v in config.items() if k not in {"sink", "datasink"}})
    try:
        document(pure)
    except RecoveryContractError as exc:
        raise DataflowError("INVALID_CONTRACT",
                            "Sink configuration carries a live handle; declare a durable migration: " + str(exc)) from exc
    return _DataflowArtifactSink(sink_id=sink_id, store=services.store,
                                 action=services.action, bounds=services.bounds,
                                 configuration=pure)

class _DataflowArtifactSink(Datasink):
    """The current durable terminal sink: confirmed v4 output is a store artifact.

    Publication state uses the native run-directory receipt marker pattern (a
    deterministic ``commit_id`` file), so inspect can distinguish prepared from
    committed without a second ledger. Data bytes live in the shared store; the
    marker only proves this commit published the staged publication descriptor.
    """

    def __init__(self, *, sink_id, store, action, bounds, configuration):
        self._sink_id = sink_id
        self._store = store
        self._action = action
        self._bounds = bounds
        self._configuration = configuration
        self._verified_leaves = {}
        self._root = action.context.directory / "materializations" / "dataflow-sinks" / sink_id

    def recovery_identity(self):
        from .manifests import PUBLICATION_SCHEMA
        return {"format": PUBLICATION_SCHEMA, "sink_id": self._sink_id,
                "configuration": self._configuration}

    def with_checkpoint_store(self, store):
        """Borrow the same sink identity and caches with this cut's driver storage view."""
        from copy import copy
        context = store.checkpoint_context()
        if context['action_id'] != self._action.action_id:
            raise DataflowError('FENCED', 'Sink publication store belongs to another action')
        view = copy(self)
        view._store = store
        view._checkpoint = context
        return view

    def _marker(self, context: WriteContext):
        return self._root / ".receipts" / (identifier(context.commit_id) + ".json")

    def _publication_bytes(self, manifest, context):
        from .manifests import COMBINED_SCHEMA, PUBLICATION_SCHEMA, validate_combined_manifest
        if type(manifest) is dict and manifest.get('schema') == COMBINED_SCHEMA:
            validate_combined_manifest(manifest, action_id=context.action_id, sink_id=self._sink_id,
                                       bounds=self._bounds, kind='cumulative')
            schema = PUBLICATION_SCHEMA
        elif type(manifest) is dict and manifest.get('schema') == _COMBINED_SCHEMA:
            # Only inspection reconstructs an already recorded v3 digest.
            # Current prepare rejects this input before creating any artifact.
            schema = _PUBLICATION_SCHEMA
        else:
            raise DataflowError('INVALID_CONTRACT', 'Unknown sink publication manifest')
        return document({"schema": schema, "sink_id": self._sink_id,
                         "commit_id": context.commit_id, "manifest": manifest},
                        self._bounds.max_control_bytes)

    def _leaf_present(self, ref, witness):
        # The publication object was written after its leaves. The original
        # filesystem witness excludes a later edit with an identical coarse time.
        # Only a checksum over this exact inode/signature may be reused.
        stamp = self._store.reusable_signature(ref, witness=witness)
        if stamp is not None and self._verified_leaves.get(ref) == stamp:
            return True
        if not self._store.inspect(ref):
            return False
        capacity = min(self._bounds.max_state_bytes, self._bounds.max_resident_bytes // 32) // 1024
        if (stamp is not None and len(self._verified_leaves) < capacity
                and self._store.object_signature(ref) == stamp):
            self._verified_leaves[ref] = stamp
        return True

    def prepare(self, blocks, context: WriteContext):
        from .manifests import COMBINED_SCHEMA, PUBLICATION_MEDIA as V4_PUBLICATION_MEDIA
        if type(blocks) is not dict or blocks.get("schema") != COMBINED_SCHEMA:
            raise DataflowError("INVALID_CONTRACT", "Current sink prepare requires a v4 combined manifest")
        if blocks.get("sink_id") != self._sink_id:
            raise DataflowError("INVALID_CONTRACT", "Combined manifest sink id differs")
        raw = self._publication_bytes(blocks, context)
        pub_ref = self._store.put(iter([raw]), max_bytes=len(raw),
                                  media_type=V4_PUBLICATION_MEDIA)
        # The original driver store transfers this exact typed membership to
        # the commit owner. A root pin alone cannot prove complete adoption.
        reply = self._store.retain_closure(pub_ref, owner=context.commit_id)
        if reply.present is not True or reply.charged_bytes != 0:
            raise DataflowError('UNKNOWN_EFFECT', 'Publication material closure is not fully held')
        prepared = {"ref": _artifact_json(pub_ref), "sink_id": self._sink_id,
                "rows": blocks["total_rows"], "bytes": blocks["total_bytes"],
                "manifest": blocks}
        checkpoint = getattr(self, '_checkpoint', None)
        if checkpoint is None:
            self._action.context.allocate_artifact(self._marker(context), commit_id=context.commit_id)
        else:
            run = self._action.context
            path = str(self._marker(context).relative_to(run.directory))
            run.journal.allocate_artifact(run.fence, path, commit_id=context.commit_id,
                size=len(document(self._expected_receipt(prepared, context))), checkpoint=checkpoint)
        return prepared

    def _expected_receipt(self, prepared, context):
        # Native validate_receipt requires exactly {commit_id, sink_id, status, data}.
        return {"commit_id": context.commit_id, "sink_id": self._sink_id,
                "status": "committed",
                "data": {"ref": prepared["ref"], "rows": prepared["rows"],
                         "bytes": prepared["bytes"]}}

    def inspect(self, prepared, context: WriteContext):
        if type(prepared) is not dict or "ref" not in prepared:
            raise DataflowError("CORRUPT_ARTIFACT", "Invalid prepared sink descriptor")
        pub_ref = _artifact_from_json(prepared["ref"])
        if not self._store.inspect(pub_ref):
            raise DataflowError("CORRUPT_ARTIFACT", "Prepared sink publication artifact disappeared")
        marker = self._marker(context)
        try:
            if any(p.is_symlink() for p in (marker, *marker.parents)):
                raise UnresolvedCommit("Sink receipt path contains a symlink")
            # A receipt is one control document. Read at most that bound plus
            # one byte, so a damaged oversized marker is never loaded whole.
            limit = self._bounds.max_control_bytes
            with marker.open('rb') as stream:
                raw = stream.read(limit + 1)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise UnresolvedCommit("Sink receipt is inaccessible") from exc
        if len(raw) > limit:
            raise UnresolvedCommit("Sink receipt is corrupt")
        try:
            value = json.loads(raw)
        except ValueError as exc:
            raise UnresolvedCommit("Sink receipt is corrupt") from exc
        if value != self._expected_receipt(prepared, context):
            raise UnresolvedCommit("Sink receipt identity differs")
        return value

    def commit(self, prepared, context: WriteContext):
        existing = self.inspect(prepared, context)
        marker = self._marker(context)
        run = self._action.context
        staging = marker.with_name(marker.name + '.staging')
        if existing is not None:
            # A previous atomic publication may have returned before its
            # original temporary registration was settled. Retry only that
            # absence-checked cleanup, never publication or preparation.
            run.release_temporaries([staging])
            return existing
        receipt = self._expected_receipt(prepared, context)
        raw = document(receipt, self._bounds.max_control_bytes)
        checkpoint = getattr(self, '_checkpoint', None)
        if checkpoint is None:
            # The final file and its atomic staging file are both charged to
            # the run's storage before either byte is written; prepare's
            # zero-byte ownership record is not that registration. The same
            # owner's allocation is idempotent, so a recovery whose staging
            # record was already released registers it again with real bytes.
            run.allocate_artifact(marker, commit_id=context.commit_id, size=len(raw))
        # A checkpoint cut reserved these exact immutable bytes at prepare.
        atomic_bytes(marker, raw)
        # The original ledger selects ordinary versus checkpoint settlement.
        # A reopened base sink no longer carries the preparing store's Python
        # view, but its immutable reservation still belongs to that same cut.
        # Only actual absence permits release; a failed rename keeps the charge.
        run.release_temporaries([staging])
        return receipt

    def abort(self, prepared, context: WriteContext):
        if type(prepared) is not dict or "ref" not in prepared:
            return
        if self.inspect(prepared, context) is not None:
            return  # never undo committed data
        pub_ref = _artifact_from_json(prepared["ref"])
        reply = self._store.release_closure(pub_ref, owner=context.commit_id)
        if reply.present is not None or reply.charged_bytes != 0:
            raise DataflowError('UNKNOWN_EFFECT', 'Publication material release is not confirmed')

_CHUNK_CONSUMERS = frozenset({'take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'})


def chunk_terminal_supported(graph, *, occurrences=None):
    """Prove that the existing consumer can accept ordered chunk row output.

    ``occurrences=None`` asks about the whole graph and its one terminal. A
    tuple names one domain's exact ordered members in the original graph; the
    answer is then about that domain's own end and how its output leaves the
    domain. Only delivery into one of the six consumer terminals is
    implemented: a domain ending anywhere else is legal but unsupported and
    answers False. Whole-result aggregators and native target finalizers are
    domain boundaries; a whole write is never turned into a per-chunk commit.
    This passive statement does not enable chunk execution or publish a result.
    """
    if occurrences is None:
        terminals = [node for node in graph.nodes if node.kind == 'terminal']
        return (not graph.jobs and len(terminals) == 1
                and terminals[0].kernel.kind in _CHUNK_CONSUMERS)
    nodes = {node.occurrence_id: node for node in graph.nodes}
    if (type(occurrences) is not tuple or not occurrences
            or any(type(item) is not str for item in occurrences)
            or len(set(occurrences)) != len(occurrences)
            or any(item not in nodes for item in occurrences)):
        raise DataflowError('INVALID_CONTRACT', 'Chunk domain members must be exact occurrences of the original graph')
    position = {item: index for index, item in enumerate(occurrences)}
    inside = [(edge.producer, edge.consumer) for edge in graph.edges
              if edge.producer in position and edge.consumer in position]
    if any(position[producer] >= position[consumer] for producer, consumer in inside):
        raise DataflowError('INVALID_CONTRACT', 'Chunk domain members are not in their original graph order')
    if graph.jobs:
        return False
    feeding = {producer for producer, _ in inside}
    ends = [item for item in occurrences if item not in feeding]
    if len(ends) != 1:
        return False
    end = nodes[ends[0]]
    # The domain's output leaves through the consumer terminal itself. An end
    # that hands off to another stage, a write or an aggregator has no
    # implemented domain delivery here.
    if any(edge.producer == end.occurrence_id for edge in graph.edges):
        return False
    return end.kind == 'terminal' and end.kernel.kind in _CHUNK_CONSUMERS


def publication_storage_bound(graph, stages, *, bounds, terminal_tail_bytes=None, fixed_inputs=False):
    """Bound new publication bytes from one immutable capture of every terminal.

    Original output bodies remain under their existing owners. Native targets
    own additional preparation and cannot obtain a guessed allowance here.
    Each ordinary terminal partition has one writer even when upstream work is
    placed elsewhere. Upstream channel/gap space belongs to its own owners.
    Every legal terminal of the complete graph contributes its own writers'
    tail, forest index, partition manifest, schema and publication envelope.
    Receipts are committed one sink after another, so every sink keeps its
    receipt while only one atomic temporary exists at a time.

    Optional stage-indexed tail bounds come from the worker owner's complete
    encoded-row/window proof. Missing stages keep the ordinary append ceiling.
    These are immutable format facts, not runtime samples or enlarged grants.
    """
    from demiflow.execution.storage.block_capture import (
        forest_seal_storage_bound, record_tail_storage_bound,
    )
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    if graph.jobs:
        return None
    terminals = [node for node in graph.nodes if node.kind == 'terminal']
    ordinary = {'take', 'take_all', 'iter_rows', 'iter_batches', 'count', 'aggregate',
                'schema', 'columns', 'size_bytes', 'materialize', 'run_stream', 'run'}
    if fixed_inputs:
        # Independently completed training inputs use the same TerminalBlocks
        # writer and partition manifest. Their native Lance commit remains
        # under the existing target owner, outside checkpoint storage P.
        ordinary.add('fixed_dataset')
    # Publication serializes the same bounded Record/material-reference
    # grammar for every upstream adapter. External bodies keep their original
    # material owner; 09 separately requires a complete upstream shape proof.
    if not terminals or any(node.kernel.kind not in ordinary for node in terminals):
        return None
    owned = []
    for terminal in terminals:
        owners = [stage for stage in stages if terminal.occurrence_id in stage.occurrences]
        if len(owners) > 1 or (len(terminals) == 1 and not owners):
            return None
        if owners:
            owned.append(owners[0])
    if not owned:
        return None
    tails = {} if terminal_tail_bytes is None else terminal_tail_bytes
    if (not isinstance(tails, Mapping) or set(tails) - {stage.stage_id for stage in stages}
            or any(type(value) is not int or not 0 <= value < 2**63 for value in tails.values())):
        raise DataflowError('INVALID_CONTRACT', 'Publication tails require bounded original stage facts')
    # These readers create no BlockPartition tag and these adapters preserve
    # that fact. Project only this forest-cardinality fact into 14's query;
    # runtime Bounds and business partition budgets are unchanged.
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow_kinds import kinds_with
    preserving = kinds_with('keeps_layout')
    def keeps_one_forest(node):
        if node.kind == 'source':
            return node.kernel.kind in {'range', 'items'}
        if node.kernel.kind == 'RepartitionOp':
            config = node.kernel.configuration
            return config.get('num_blocks') == 1 and config.get('target_num_rows_per_block') is None
        return node.kind == 'terminal' or (node.kernel.kind in preserving
                                          and node.kernel.kind != 'RandomShuffleOp')
    single_forest = all(keeps_one_forest(node) for node in graph.nodes)
    forest_bounds = replace(bounds, max_partitions=1) if single_forest else bounds
    # Per frozen TerminalBlocks writer: its bounded current tail and forest
    # index, one partition manifest and newly encountered schema bytes in
    # RecordSchemas' original bounded encoding. Per terminal: one publication
    # envelope and its receipt. Once for the cut: one atomic temporary.
    ordinary_tail = record_tail_storage_bound(bounds=bounds)
    writer_metadata = (forest_seal_storage_bound(bounds=forest_bounds)
              + bounds.max_control_bytes + min(65536, bounds.max_control_bytes, bounds.max_batch_bytes))
    return (sum(len(stage.partitions) * (writer_metadata + min(ordinary_tail,
                tails.get(stage.stage_id, ordinary_tail))) for stage in owned)
            + len(owned) * (bounds.max_control_bytes + MAX_DOCUMENT_BYTES) + MAX_DOCUMENT_BYTES)


def completion_business_minimum(*, bounds):
    """Ordinary writer start, independent of a registered checkpoint P.

    Worker completion and natural EOI use the original store.put path, whose
    first staging request is min(max_bytes, 65536). This is a liveness minimum,
    not a promise that an arbitrarily long retained result fits the run.
    """
    return min(bounds.max_spill_bytes, 65536)


class PublicationWindow:
    """What one publication generator holds right now, inside its one grant.

    The consumer of the yielded blocks (a file encoder) admits its own
    conversion and encoding workspace here, so reader, converted batch and
    encoder share the original publication bound instead of each checking a
    full one. This is a view of the generator's existing accounting: it owns
    no budget, reserves nothing and releases nothing.
    """
    __slots__ = ('bounds', 'schema', 'output', 'output_bytes', '_held')

    def __init__(self, bounds):
        self.bounds = bounds
        self.schema = None
        self.output, self.output_bytes = None, 0
        self._held = lambda: 0

    def held_bytes(self, block=None):
        """Generator holding plus a consumer block that is not its yielded one."""
        held = self._held() + self.output_bytes
        if block is not None and block is not self.output:
            # A projected, filtered or padded block is the consumer's own
            # additional owner; the yielded original is still alive too.
            held += block.get_total_buffer_size()
        return held

    def admit(self, amount, *, block=None):
        from demiflow.execution.contracts.record_codec import admit_workspace
        admit_workspace(amount, self.bounds, retained=self.held_bytes(block))


class PublicationBlocks:
    """The bounded block iterator together with its live holding window."""
    __slots__ = ('publication_window', '_blocks')

    def __init__(self, blocks, window):
        self._blocks, self.publication_window = blocks, window

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._blocks)

    def close(self):
        self._blocks.close()


def publication_blocks(manifest, *, store, bounds, batch_rows, publication_workspace,
                       publication_metadata, declared_schema=None, fixed_scan_batches=False, finite=False,
                       split_conversion_batches=False):
    """Read an ACKed or pending row publication inside its admitted memory envelope.

    The returned iterator carries ``publication_window``: the generator's actual
    retained bytes while a block is out, for a consumer that converts further.
    """
    window = PublicationWindow(bounds)
    return PublicationBlocks(_publication_blocks(window, manifest, store=store, bounds=bounds,
        batch_rows=batch_rows, publication_workspace=publication_workspace,
        publication_metadata=publication_metadata, declared_schema=declared_schema,
        fixed_scan_batches=fixed_scan_batches, finite=finite,
        split_conversion_batches=split_conversion_batches), window)


def _publication_blocks(window, manifest, *, store, bounds, batch_rows, publication_workspace,
                        publication_metadata, declared_schema, fixed_scan_batches, finite,
                        split_conversion_batches):
    import contextlib
    import itertools
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import _decode_payload
    from demiflow.execution.contracts.record_codec import decode_frame, decode_document, line_limit, read_chunk_bytes, admit_workspace, metadata_bytes, raw_workspace, retained_record_bytes
    from demiflow.execution.storage.streams import frame_stream, read_document
    from demiflow.execution.contracts.dataflow import thaw_record_value
    from demiflow.execution.storage.record_schema import RecordSchemas
    from demiflow.execution.storage.arrow_payload import ArrowBatchCache
    from demiflow.execution.contracts.record_codec import is_arrow_record
    from demiflow.data.runtime_contract import check_size
    schemas = RecordSchemas(store=store, bounds=bounds)
    arrow = ArrowBatchCache(store, bounds)
    from .manifests import COMBINED_SCHEMA
    output_schema = (schemas.read(_artifact_from_json(manifest['schema_ref']))
        if manifest.get('schema') == COMBINED_SCHEMA and manifest.get('schema_ref') is not None else None)
    pending = stream = None
    batch, size = [], 0
    batch_resident = check_size(batch, bounds.max_resident_bytes)
    schema_ref, schema = None, None
    control_bytes = metadata_bytes(manifest) if publication_workspace else 0
    index_bytes = held_record_bytes = schema_bytes = last_output_bytes = scan_bytes = 0
    # A known output structure survives an input with no rows at all.
    window.schema = output_schema if output_schema is not None else declared_schema

    def offer(output, owned):
        # ``owned`` is what this block adds beyond held(): a converted table is
        # a new allocation, a slice of the cached parent or scanned leaf is not.
        window.output, window.output_bytes = output, owned

    def cached_bytes():
        if arrow.batch is None:
            return 0
        return arrow.ref.size_bytes + arrow.batch.get_total_buffer_size() + metadata_bytes(arrow.header)

    def held():
        return (control_bytes + index_bytes + batch_resident + held_record_bytes
                + cached_bytes() + schema_bytes + last_output_bytes)

    window._held = lambda: (held() + scan_bytes
                            + (stream.buffered_bytes if stream is not None else 0))

    def call(function, *args, _frame_retained=0, **kwargs):
        retained = held() if publication_workspace else size
        return function(*args, retained=retained + _frame_retained, **kwargs)

    def index_call(function, *args, _frame_retained=0, **kwargs):
        return call(function, *args, _frame_retained=_frame_retained +
                    (stream.buffered_bytes if stream is not None else 0), **kwargs)

    def retain_index(value):
        nonlocal index_bytes
        index_bytes = value

    def tables():
        from sys import getsizeof
        from demiflow.execution.contracts.record_codec import admit_batch_conversion
        from demiflow.execution.outputs.batch_conversion import native_arrow_table, native_writer_workspace, validate_native_rows
        if split_conversion_batches:
            validate_native_rows(batch, schema)
        start = 0
        while start < len(batch):
            count = len(batch) - start
            while True:
                # A slice copies only pointers; all original rows remain held.
                partial = start != 0 or count != len(batch)
                if partial:
                    call(admit_workspace, getsizeof([]) + count * 8, bounds,
                         _frame_retained=stream.buffered_bytes)
                values = batch[start:start + count] if partial else batch
                other_rows = (batch_resident - check_size(values, bounds.max_resident_bytes)
                              + getsizeof(values) if partial else 0)
                reserved = (held() - batch_resident + other_rows + stream.buffered_bytes
                            + (0 if publication_metadata else 65536) if publication_workspace else 0)
                writer_window = []
                options = dict(schema=schema, bounds=bounds, reserved_bytes=reserved,
                    resident_workspace=bool(publication_workspace),
                    writer_copies=2 if publication_workspace else 0,
                    writer_metadata=publication_metadata,
                    observe_writer_workspace=writer_window.append if publication_metadata else None)
                try:
                    admit_batch_conversion(values, 'pyarrow', **options)
                except DataflowError as exc:
                    if not split_conversion_batches or exc.code != 'BUDGET_EXCEEDED' or count == 1:
                        raise
                    del values
                    count = max(1, count // 2)
                    continue
                break
            result = native_arrow_table(values, schema)
            if publication_workspace:
                if size > bounds.max_batch_bytes or result.nbytes > bounds.max_batch_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'native sink payload exceeds max_batch_bytes')
                overhead = writer_window[0] if publication_metadata else 65536
                if publication_metadata and native_writer_workspace(result.schema, bounds) > overhead:
                    raise DataflowError('BUDGET_EXCEEDED', 'native writer schema exceeds its constructor admission')
                # Input rows, prior returned array, current array and two writer
                # copies all remain charged before the writer sees this block.
                call(admit_workspace, 3 * result.get_total_buffer_size() + overhead,
                     bounds, _frame_retained=stream.buffered_bytes)
            elif size + result.nbytes > bounds.max_batch_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'native sink conversion coexistence exceeds max_batch_bytes')
            yield result
            start += count
            del result, values

    def arrow_table(value):
        if output_schema is not None:
            from .output_schema import project_batch
            value = project_batch(value, output_schema, bounds,
                retained=held() + (stream.buffered_bytes if stream is not None else 0))
        if publication_workspace:
            # The cache already owns the retained parent. Writer copies
            # and the caller's previous yielded batch share this grant.
            from demiflow.execution.outputs.batch_conversion import native_writer_workspace
            overhead = native_writer_workspace(value.schema, bounds) if publication_metadata else 65536
            if publication_metadata:
                overhead += sum(64*len(chunk.buffers()) for column in value.columns for chunk in column.chunks)
            call(admit_workspace, 2 * value.get_total_buffer_size() + overhead,
                 bounds, _frame_retained=stream.buffered_bytes)
            if value.nbytes > bounds.max_batch_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'native Arrow payload exceeds max_batch_bytes')
        return value

    try:
        for partition in manifest['partitions']:
            ref = _artifact_from_json(partition['data_ref'])
            from demiflow.execution.storage.segments import ARROW_STREAM_MEDIA, block_chunks, range_segments
            if fixed_scan_batches and partition['rows']:
                from demiflow.execution.contracts.record_codec import _uncompressed_ipc
                leaves = range_segments(store, ref, bounds, start=0, end=partition['rows'],
                    frame_call=index_call if publication_workspace else None, on_retained=retain_index)
                with contextlib.closing(leaves):
                    first = next(leaves, None)
                    if first and first[0].media_type == ARROW_STREAM_MEDIA:
                        rows = total = 0
                        sealed_schema = manifest.get('schema_ref')
                        expected = schemas.read(_artifact_from_json(sealed_schema)) if sealed_schema else None
                        for leaf, offset, count in itertools.chain((first,), leaves):
                            if (offset != rows or leaf.media_type != ARROW_STREAM_MEDIA
                                    or not 0 < leaf.size_bytes <= bounds.max_batch_bytes):
                                raise DataflowError('INVALID_CONTRACT', 'invalid native terminal segment')
                            call(admit_workspace, 4 * leaf.size_bytes + 65536, bounds)
                            scan_bytes = 4 * leaf.size_bytes + 65536
                            raw = b''.join(store.read(leaf, max_bytes=leaf.size_bytes))
                            buffer = pa.py_buffer(raw)
                            _uncompressed_ipc(buffer, bounds)
                            options = pa.ipc.IpcReadOptions(ensure_alignment=pa.ipc.Alignment.DataTypeSpecific)
                            with pa.ipc.open_stream(buffer, options=options) as scanner:
                                value = scanner.read_next_batch()
                            value.validate(full=True)
                            if value.num_rows != count or expected is None:
                                raise DataflowError('INVALID_CONTRACT', 'native segment differs from row count or schema')
                            leaf_metadata = value.schema.metadata or {}
                            if b'demiflow.source.rows.v1' in leaf_metadata:
                                # A source identity leaf's body is the business
                                # batch; its identity label is engine metadata
                                # and never part of the published schema.
                                value = value.replace_schema_metadata({key: item
                                    for key, item in leaf_metadata.items()
                                    if key != b'demiflow.source.rows.v1'} or None)
                            if output_schema is not None:
                                from .output_schema import project_batch
                                value = project_batch(value, output_schema, bounds,
                                    retained=held() + 4 * leaf.size_bytes + 65536)
                            elif not value.schema.equals(expected, check_metadata=True):
                                raise DataflowError('INVALID_CONTRACT', 'native segment differs from row count or schema')
                            for start in range(0, count, batch_rows):
                                output = pa.Table.from_batches([value.slice(start, batch_rows)])
                                offer(output, 0)
                                yield output
                                offer(None, 0)
                                last_output_bytes = output.get_total_buffer_size()
                                del output
                            rows += count
                            total += leaf.size_bytes
                            del raw, buffer, value
                            scan_bytes = 0
                        if rows != partition['rows'] or total != partition['bytes']:
                            raise DataflowError('INVALID_CONTRACT', 'native terminal segment totals changed')
                        continue
            stream = frame_stream(block_chunks(store, ref, bounds,
                chunk_bytes=read_chunk_bytes(bounds),
                frame_call=index_call if publication_workspace else None,
                on_retained=retain_index if publication_workspace else None), bounds,
                check_workspace=(lambda amount: call(admit_workspace, amount, bounds))
                                if publication_workspace else None)
            try:
                while True:
                    line = stream.readline(line_limit(bounds))
                    if not line:
                        break
                    raw, item = call(decode_frame, line, bounds, finite=finite,
                                     _frame_retained=stream.buffered_bytes)
                    del line
                    record = call(decode_document, raw, record_id=item['record_id'],
                        sequence=item['sequence'], bounds=bounds,
                        _frame_retained=stream.buffered_bytes)
                    del raw, item
                    # The next row remains alive while the previous window is
                    # converted. Count its original typed dependencies and
                    # native owner through the shared Record accounting too.
                    held_record_bytes = retained_record_bytes(record, bounds)
                    if is_arrow_record(record):
                        if batch:
                            for output in tables():
                                offer(output, output.get_total_buffer_size())
                                yield output
                                offer(None, 0)
                                last_output_bytes = output.get_total_buffer_size()
                                del output
                            batch, size = [], 0
                            batch_resident = check_size(batch, bounds.max_resident_bytes)
                        # Derived rows may share a source offset (expansion) or cross
                        # fragments. Contiguity belongs to the authenticated IPC batch.
                        located = arrow.locate(record) if record.payload_ref == arrow.ref else None
                        if pending is not None and (record.payload_ref != pending[0]
                                or located[1] != pending[4]
                                or pending[3] >= batch_rows
                                or pending[5] + record.encoded_bytes > bounds.max_batch_bytes // 2):
                            output = arrow_table(pa.Table.from_batches([pending[1].slice(pending[2], pending[3])]))
                            offer(output, output.get_total_buffer_size() if output_schema is not None else 0)
                            yield output
                            offer(None, 0)
                            last_output_bytes = output.get_total_buffer_size()
                            del output
                            pending = None
                        if record.payload_ref != arrow.ref:
                            arrow.close()
                            if publication_workspace:
                                # IPC is uncompressed and at most the original
                                # Arrow window; admit raw/header/object peaks
                                # before the cache reads or opens the batch.
                                call(admit_workspace, 12 * record.payload_ref.size_bytes + 16384,
                                     bounds, _frame_retained=stream.buffered_bytes)
                        native_batch, index = located or arrow.locate(record)
                        if pending is None:
                            pending = [record.payload_ref, native_batch, index, 0, index, 0]
                        pending[3] += 1
                        pending[4] += 1
                        pending[5] += record.encoded_bytes
                        del native_batch, index, record, located
                        held_record_bytes = 0
                        continue
                    if pending is not None:
                        output = arrow_table(pa.Table.from_batches([pending[1].slice(pending[2], pending[3])]))
                        offer(output, output.get_total_buffer_size() if output_schema is not None else 0)
                        yield output
                        offer(None, 0)
                        last_output_bytes = output.get_total_buffer_size()
                        del output
                        pending = None
                        arrow.close()
                    # Flush the previous window before constructing the
                    # next mutable row; its record already has an admitted
                    # immutable owner included in held_record_bytes.
                    if batch and (record.schema_ref != schema_ref or len(batch) >= batch_rows
                            or size + record.encoded_bytes > bounds.max_batch_bytes // 2):
                        for output in tables():
                            offer(output, output.get_total_buffer_size())
                            yield output
                            offer(None, 0)
                            last_output_bytes = output.get_total_buffer_size()
                            del output
                        batch, size = [], 0
                        batch_resident = check_size(batch, bounds.max_resident_bytes)
                    if record.inline is None:
                        raw = call(read_document, record.payload_ref, store, bounds,
                                   _maximum=bounds.max_row_bytes,
                                   _frame_retained=stream.buffered_bytes)
                        call(admit_workspace, raw_workspace(raw), bounds,
                             _frame_retained=stream.buffered_bytes)
                        row = _decode_payload(raw, max_bytes=bounds.max_row_bytes)
                        del raw
                    else:
                        call(admit_workspace, 2 * held_record_bytes, bounds,
                             _frame_retained=stream.buffered_bytes)
                        row = thaw_record_value(record.inline)
                    schema_ref = record.schema_ref
                    if schema_ref is not None and schemas._input[0] != schema_ref:
                        call(admit_workspace, 8 * schema_ref.size_bytes + 512, bounds,
                             _frame_retained=stream.buffered_bytes)
                        schema_bytes = 8 * schema_ref.size_bytes + 512
                    schema = schemas.read(schema_ref)
                    if output_schema is not None:
                        from .output_schema import project_row
                        row = project_row(row, schema, output_schema, bounds)
                        schema = output_schema
                    declared = declared_schema
                    if schema is None and declared is not None:
                        extra = set(row) - set(declared.names)
                        if extra:
                            raise ValueError('Lance output has undeclared fields: ' + ', '.join(sorted(extra)))
                        schema = declared
                    row_bytes = check_size(row, bounds.max_resident_bytes)
                    call(admit_workspace, row_bytes + 64, bounds,
                         _frame_retained=stream.buffered_bytes)
                    batch.append(row)
                    size += record.encoded_bytes
                    batch_resident = check_size(batch, bounds.max_resident_bytes)
                    del record, row
                    held_record_bytes = 0
            finally:
                stream.close()
        if batch:
            for output in tables():
                offer(output, output.get_total_buffer_size())
                yield output
                offer(None, 0)
                last_output_bytes = output.get_total_buffer_size()
                del output
        if pending is not None:
            output = arrow_table(pa.Table.from_batches([pending[1].slice(pending[2], pending[3])]))
            offer(output, output.get_total_buffer_size() if output_schema is not None else 0)
            yield output
            offer(None, 0)
            del output
    finally:
        offer(None, 0)
        arrow.close()




class _HistoricalNativePublication:
    """Inspect original terminal material and its native receipt without write methods."""
    def __init__(self, native, artifact):
        self.native, self.artifact = native, artifact
        self.sink_id = artifact._sink_id

    def inspect(self, prepared, context):
        artifact = self.artifact.inspect(prepared, context)
        if prepared['native'] is None:
            return artifact
        if 'publication' in prepared['native']:
            from demiflow.execution.storage.segments import segment_refs
            if (prepared['native']['publication'] != prepared['ref']
                    or prepared['native']['rows'] != prepared['manifest']['total_rows']
                    or hashlib.sha256(self.artifact._publication_bytes(prepared['manifest'], context)).hexdigest()
                        != prepared['ref']['digest']):
                raise DataflowError('CORRUPT_ARTIFACT', 'Native merge input differs from the sealed publication')
            witness = self.artifact._store.object_signature(_artifact_from_json(prepared['ref']))
            for part in prepared['manifest']['partitions']:
                # Traversal authenticates each index; leaves use the same
                # inode proof as prepare, including a cold checksum on reopen.
                for ref in segment_refs(self.artifact._store, _artifact_from_json(part['data_ref']), self.artifact._bounds):
                    if not self.artifact._leaf_present(ref, witness):
                        raise DataflowError('CORRUPT_ARTIFACT', 'Native merge input segment disappeared')
        native = self.native.inspect(prepared['native'], context)
        if native is None and artifact is not None:
            # The exact original rows receipt is written only after native
            # commit returned. It cannot prove that external publication;
            # neither may recovery replay that ambiguous invocation.
            raise UnresolvedCommit('Sink publication returned without matching native inspect evidence')
        if native is None or artifact is None:
            return None
        return {**artifact, 'data': {**artifact['data'], 'native_receipt': native}}


def inspect_native_publication(native_action, prepared, *, store, bounds, make_context):
    """Inspect the original terminal target and composite receipt without selecting history."""
    from demiflow.execution.outputs.lance_sink import LanceSink, spec_from_identity
    native = LanceSink(native_action, spec_from_identity(native_action.declaration['sink']))
    artifact = _DataflowArtifactSink(sink_id='write_lance', store=store,
        action=native_action, bounds=bounds, configuration={})
    sink = _HistoricalNativePublication(native, artifact)
    composite = type(prepared) is dict and {'objects', 'rows'} <= set(prepared)
    if composite:
        from demiflow.execution.outputs.object_sink import ObjectRowsSink
        sink = ObjectRowsSink.for_inspection(native_action, sink, prepared)
    receipt = sink.inspect(prepared, make_context())
    if receipt is None:
        return None
    data = receipt['data']['rows'] if composite else receipt['data']
    native_receipt = data.get('native_receipt')
    return native_receipt['data'] if native_receipt is not None else None
