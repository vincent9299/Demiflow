"""Sinks implementation."""
from __future__ import annotations

import hashlib
import inspect
import json
from collections.abc import Mapping
from demiflow.data.datasink import Datasink, WriteContext
from demiflow.execution.contracts.dataflow import FIXED_SCAN_BATCHES, ArtifactRef, DriverServices, KernelSpec, Record, RuntimeServices, stage_resident_bytes
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, UnresolvedCommit, document, identifier, identity
from demiflow.execution.storage.state_artifacts import atomic_bytes
from demiflow.execution.contracts.record_codec import encode_record as _encode_record
from demiflow.execution.storage.reading import read_sink_json as _read_json
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields as _artifact_json, decode_sink_reference as _artifact_from_json, sink_non_mapping_values as _manifest_non_mapping_values
from demiflow.execution.contracts.dataflow_codec import RECORDS_MEDIA, MANIFEST_MEDIA, PUBLICATION_MEDIA, _MANIFEST_SCHEMA, _COMBINED_SCHEMA, _PUBLICATION_SCHEMA
_DURABLE_METHODS = ("prepare", "commit", "inspect", "abort")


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
            self.target.on_write_start(None)
            result = self.target.write(blocks, context)
            if not isinstance(result, WriteResult):
                raise RecoveryContractError('Datasink.write must return WriteResult')
            validate_write_result(result)
            if result.failed_rows:
                raise UnresolvedCommit('Datasink.write reported unsuccessful rows')
            self.target.on_write_complete(result)
            receipt = dict(commit_id=context.commit_id, sink_id=self.sink_id,
                           status='committed', data=asdict(result))
            document(receipt, self.action.context.limits['max_state_bytes'])
            return receipt
        except BaseException as error:
            try:
                self.target.on_write_failed(error)
            except BaseException:
                pass  # A notification cannot replace the publication failure.
            raise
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


def publication_has_no_lookup(sink, prepared):
    """Trusted adapter fact used by 13, never a user-provided capability flag."""
    from demiflow.collect.document_publication import DocumentPublicationSink
    from .material_batches import MaterialBatchSink
    return (type(sink) in (_CallbackSink, DocumentPublicationSink)
            or type(sink) is MaterialBatchSink and sink.native is not None or type(sink) is NativeTerminalSink
            and prepared.get('native') is not None and type(sink.native) is _CallbackSink)


def inspect_recorded_publication(sink, prepared, context, receipt):
    """Keep independently verifiable local material beside a recorded callback receipt."""
    from demiflow.execution.contracts.recovery_contract import validate_receipt
    from demiflow.collect.document_publication import DocumentPublicationSink
    from .material_batches import MaterialBatchSink
    if type(sink) in (DocumentPublicationSink, MaterialBatchSink):
        return sink.inspect_recorded(prepared, context, receipt)
    if type(sink) is NativeTerminalSink:
        artifact = _DataflowArtifactSink.inspect(sink, prepared, context)
        if artifact is None or any(artifact[key] != receipt[key] for key in ('commit_id', 'sink_id', 'status')):
            raise RecoveryContractError('Recorded callback publication lost its original result material')
        if artifact['data'] != {key: value for key, value in receipt['data'].items() if key != 'native_receipt'}:
            raise RecoveryContractError('Recorded callback result material differs')
        validate_receipt(receipt['data']['native_receipt'], context, sink.native.sink_id)
    elif type(sink) is _CallbackSink:
        return sink.inspect_recorded(prepared, context, receipt)
    return receipt


def _require_durable(sink) -> None:
    """A legacy write callback is never proof of a recoverable four-method sink."""
    kind = type(sink)
    if Datasink not in type.__getattribute__(kind, '__mro__'):
        raise DataflowError("INVALID_CONTRACT",
                            "Sink declaration is not a native Datasink; a write callback cannot commit durably")
    for method in _DURABLE_METHODS:
        impl = inspect.getattr_static(kind, method, None)
        if type(impl) in (staticmethod, classmethod):
            impl = impl.__func__
        if not callable(impl) or impl is getattr(Datasink, method):
            raise DataflowError("INVALID_CONTRACT",
                                "Sink lacks native durable " + method + "; legacy write is not recoverable")


def describe_target(target, *, mode: str, commit_scope: str) -> Mapping:
    """Read passive capabilities of the existing target adapters."""
    from demiflow.execution.outputs.file_sink import FileSink, FileWriteTarget
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.lance.model import LanceWriteSpec

    if type(mode) is not str or type(commit_scope) is not str:
        raise DataflowError('INVALID_CONTRACT', 'Write mode and commit scope must be strings')
    if type(target) is NativeTerminalSink:
        return describe_target(target.native, mode=mode, commit_scope=commit_scope)
    if type(target) is LanceSink:
        target = target.spec
    from demiflow.collect.document_library_target import DocumentLibraryTarget
    if type(target) is DocumentLibraryTarget:
        if mode != 'write' or commit_scope != 'batch':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Document target supports only an original fixed batch')
        return dict(modes=('write',), scopes=('batch',), commit_lookup='none', durable_prepare=True,
                    output_ref=True, controlled_attempts=False, fixed_input_batch_rows=target.batch_rows,
                    reference_kind='material')
    lookup, prepared, output_ref = 'none', False, False
    if type(target) is LanceWriteSpec:
        modes = ('create', 'append', 'overwrite', 'merge')
        if mode in modes and mode != target.mode:
            raise DataflowError('INVALID_CONTRACT', 'Write mode differs from its sealed Lance declaration')
        lookup, prepared, output_ref = ('limited' if mode == 'merge' else 'supported'), True, True
    elif type(target) in (FileWriteTarget, FileSink):
        modes, lookup, prepared = ('create', 'overwrite'), 'supported', True
    else:
        custom = _custom_kind(target)
        # Such a sink may prove a particular receipt under the formal
        # protocol. Its Python declarations do not prove backend guarantees.
        modes = ('write',)
        lookup = 'limited' if custom == 'durable' else 'none'
    scopes = ('whole', 'batch') if type(target) is LanceWriteSpec and mode != 'merge' else ('whole',)
    if mode not in modes or commit_scope not in scopes:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write mode or commit scope is not supported by this target',
                            context={'mode': mode, 'commit_scope': commit_scope})
    return dict(modes=modes, scopes=scopes, commit_lookup=lookup, durable_prepare=prepared,
                output_ref=output_ref, controlled_attempts=False)


def terminal_write_target(request):
    """Project the actual target declaration of an existing write action."""
    from demiflow.execution.outputs.file_sink import FileWriteTarget
    from demiflow.lance.model import LanceWriteSpec

    if request.kind == 'write_lance':
        programs = [program for program in request.programs if program.name == 'write_lance']
        if (len(programs) != 1 or programs[0].kind != 'sink'
                or type(programs[0].value) is not LanceWriteSpec):
            raise DataflowError('INVALID_CONTRACT', 'write_lance requires its sealed LanceWriteSpec')
        target = programs[0].value
        mode = target.mode
    elif request.kind == 'write_file':
        target, mode = FileWriteTarget.from_arguments(request.arguments), 'overwrite'
    elif request.kind == 'write_datasink':
        target, mode = request.sink, 'write'
    else:
        raise DataflowError('INVALID_CONTRACT', 'unknown native terminal adapter')
    options = dict(mode=request.arguments.get('mode', mode),
                   commit_scope=request.arguments.get('commit_scope', 'whole'),
                   request_policy=request.arguments.get('request_policy'))
    _check_target_options(target, options)
    return target, options


def _check_target_options(target, options):
    capabilities = describe_target(target, mode=options['mode'], commit_scope=options['commit_scope'])
    if options.get('request_policy') is not None and not capabilities['controlled_attempts']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot control its actual request attempts')


def resolve_native_target(action, target_identity, *, write_options, exact_merge_source=False,
                          schema_merge_disk_bytes=None, material_store=None, material_bounds=None,
                          selected_rows=None, material_sink_id=None):
    """Bind a checked declaration to its existing publication implementation."""
    from demiflow.execution.outputs.file_sink import FileSink, FileWriteTarget
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.lance.model import LanceWriteSpec

    if type(target_identity) is NativeTerminalSink:
        raise DataflowError('INVALID_CONTRACT', 'Native target binding requires the underlying target declaration')
    _check_target_options(target_identity, write_options)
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
    """The default v3 durable terminal sink: confirmed output is a store artifact.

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
        return {"format": _PUBLICATION_SCHEMA, "sink_id": self._sink_id,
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
        schema = _PUBLICATION_SCHEMA
        if type(manifest) is dict and manifest.get('schema') == COMBINED_SCHEMA:
            validate_combined_manifest(manifest, action_id=context.action_id, sink_id=self._sink_id,
                                       bounds=self._bounds, kind='cumulative')
            schema = PUBLICATION_SCHEMA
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
        if type(blocks) is not dict or blocks.get("schema") not in (_COMBINED_SCHEMA, COMBINED_SCHEMA):
            raise DataflowError("INVALID_CONTRACT", "Sink prepare requires a combined manifest")
        if blocks.get("sink_id") != self._sink_id:
            raise DataflowError("INVALID_CONTRACT", "Combined manifest sink id differs")
        raw = self._publication_bytes(blocks, context)
        current = blocks['schema'] == COMBINED_SCHEMA
        pub_ref = self._store.put(iter([raw]), max_bytes=len(raw),
                                  media_type=V4_PUBLICATION_MEDIA if current else PUBLICATION_MEDIA)
        witness = self._store.object_signature(pub_ref)
        from demiflow.execution.storage.gc import validate_material_closure
        from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA, segment_refs

        def material_roots():
            if current:
                # One original root protects cumulative output, delta and all
                # schema/material dependencies through the typed closure.
                yield pub_ref
                return
            for partition in blocks["partitions"]:
                data_ref = _artifact_from_json(partition["data_ref"])
                for ref in segment_refs(self._store, data_ref, self._bounds):
                    if ref.media_type == MATERIAL_RECORDS_MEDIA:
                        yield ref
                    elif not self._leaf_present(ref, witness):
                        raise DataflowError('UNKNOWN_EFFECT', 'Cannot pin an absent artifact')

        validate_material_closure(self._action.context, self._bounds, material_roots())
        self._store.retain(pub_ref, owner=context.commit_id)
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
            raw = marker.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise UnresolvedCommit("Sink receipt is inaccessible") from exc
        try:
            value = json.loads(raw)
        except ValueError as exc:
            raise UnresolvedCommit("Sink receipt is corrupt") from exc
        if value != self._expected_receipt(prepared, context):
            raise UnresolvedCommit("Sink receipt identity differs")
        return value

    def commit(self, prepared, context: WriteContext):
        existing = self.inspect(prepared, context)
        if existing is not None:
            return existing
        receipt = self._expected_receipt(prepared, context)
        atomic_bytes(self._marker(context), document(receipt))
        if getattr(self, '_checkpoint', None) is not None:
            marker = self._marker(context)
            self._action.context.release_temporaries([marker.with_name(marker.name + '.staging')])
        return receipt

    def abort(self, prepared, context: WriteContext):
        if type(prepared) is not dict or "ref" not in prepared:
            return
        if self.inspect(prepared, context) is not None:
            return  # never undo committed data
        pub_ref = _artifact_from_json(prepared["ref"])
        self._store.release(pub_ref, owner=context.commit_id)
        for partition in prepared.get("manifest", {}).get("partitions", ()):
            from demiflow.execution.storage.segments import tree_refs
            for ref in tree_refs(self._store, _artifact_from_json(partition["data_ref"]), self._bounds):
                self._store.release(ref, owner=context.commit_id)

def _partition_id(spec: KernelSpec, services: RuntimeServices) -> str:
    lease = services.assignment.lease
    configured = spec.configuration.get("partition_id")
    if services.work is not None:
        current = services.work.partition_id
        if configured is not None and configured != current:
            raise DataflowError("FENCED", "Sink partition is not the active work")
        return current
    if configured is not None:
        if configured not in lease.partition_ids:
            raise DataflowError("FENCED", "Sink partition is not in the worker lease")
        return configured
    if len(lease.partition_ids) == 1:
        return lease.partition_ids[0]
    raise DataflowError("INVALID_CONTRACT", "Sink partition id is ambiguous for this lease")

def chunk_terminal_supported(graph):
    """Prove that the existing consumer can accept ordered chunk row output.

    Whole-result aggregators and native target finalizers are domain boundaries.
    This passive statement does not enable chunk execution or publish a result.
    """
    terminals = [node for node in graph.nodes if node.kind == 'terminal']
    return (not graph.jobs and len(terminals) == 1
            and terminals[0].kernel.kind in {'take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'})


def publication_storage_bound(graph, stages, *, bounds):
    """Bound new publication bytes from one immutable terminal capture.

    Original output bodies remain under their existing owners. Native targets
    own additional preparation and cannot obtain a guessed allowance here.
    One ordinary terminal partition has one writer even when upstream work is
    placed elsewhere. Upstream channel/gap space belongs to its own owners.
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
    if (len(terminals) != 1 or terminals[0].kernel.kind not in ordinary
            or any(n.kernel.kind == 'prompt' and n.kernel.configuration.get('response_format') == 'image'
                   for n in graph.nodes)):
        return None
    owners = [stage for stage in stages if terminals[0].occurrence_id in stage.occurrences]
    if len(owners) != 1:
        return None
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
    # One frozen TerminalBlocks writer's bounded current tail and forest index,
    # one partition manifest, one publication
    # envelope, one existing native receipt with its atomic temporary. Schema
    # bytes use RecordSchemas' original bounded encoding if newly encountered.
    writers = len(owners[0].partitions)
    return (writers * (record_tail_storage_bound(bounds=bounds)
                      + forest_seal_storage_bound(bounds=forest_bounds) + bounds.max_control_bytes
                      + min(65536, bounds.max_control_bytes, bounds.max_batch_bytes))
            + bounds.max_control_bytes + 2 * MAX_DOCUMENT_BYTES)


def completion_business_minimum(*, bounds):
    """Ordinary writer start, independent of a registered checkpoint P.

    Worker completion and natural EOI use the original store.put path, whose
    first staging request is min(max_bytes, 65536). This is a liveness minimum,
    not a promise that an arbitrarily long retained result fits the run.
    """
    return min(bounds.max_spill_bytes, 65536)


def prepare_sink_partition(records, *, spec: KernelSpec, services: RuntimeServices) -> ArtifactRef:
    if not isinstance(spec, KernelSpec):
        raise DataflowError("INVALID_CONTRACT", "prepare_sink_partition requires a KernelSpec")
    bounds = services.bounds
    store = services.store
    partition_id = _partition_id(spec, services)
    sink_id = spec.configuration.get("sink_id") or spec.kind
    identifier(sink_id)
    rows, total, columns = 0, 0, None
    non_mapping_values = has_materials = False
    chunks = []
    for record in records:
        services.check_stop()
        if not isinstance(record, Record):
            raise DataflowError("INVALID_CONTRACT", "Sink staging requires Record values")
        encoded = _encode_record(record, bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=total + 64 * len(chunks))
        has_materials |= bool(record.material_refs)
        rows += 1
        total += len(encoded) + 1
        if rows > bounds.max_output_rows:
            raise DataflowError("BUDGET_EXCEEDED", "Sink partition row count exceeds budget")
        if total > bounds.max_batch_bytes:
            raise DataflowError("BUDGET_EXCEEDED", "Sink partition byte count exceeds budget")
        if record.inline is not None and not isinstance(record.inline, Mapping):
            non_mapping_values = True
            columns = None
        elif not non_mapping_values and columns is None and isinstance(record.inline, Mapping):
            columns = sorted(record.inline)
        chunks.append(encoded + b"\n")
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA
    media = MATERIAL_RECORDS_MEDIA if has_materials else RECORDS_MEDIA
    data_ref = store.put(iter(chunks), max_bytes=bounds.max_batch_bytes, media_type=media)
    manifest = {"schema": _MANIFEST_SCHEMA, "sink_id": sink_id, "partition_id": partition_id,
                "rows": rows, "bytes": total, "columns": columns,
                "data_ref": _artifact_json(data_ref)}
    if non_mapping_values:
        manifest['non_mapping_values'] = True
    raw = document(manifest, bounds.max_control_bytes)
    return store.put(iter([raw]), max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)

def combine_prepared_sinks(refs, *, sink_id: str, store, bounds):
    identifier(sink_id)
    if len(refs) > bounds.max_partitions:
        raise DataflowError("BUDGET_EXCEEDED", "Prepared sink partition count exceeds budget")
    partitions, seen = {}, set()
    total_rows, total_bytes, columns = 0, 0, None
    from demiflow.execution.storage.record_schema import RecordSchemas
    schemas = RecordSchemas(store=store, bounds=bounds)
    schema_ref, declared_schema = None, None
    non_mapping_values = column_drift = schema_drift = False
    for ref in refs:
        manifest = _read_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
        if type(manifest) is not dict or manifest.get("schema") != _MANIFEST_SCHEMA:
            raise DataflowError("CORRUPT_ARTIFACT", "Invalid prepared sink manifest")
        if manifest.get("sink_id") != sink_id:
            raise DataflowError("INVALID_CONTRACT", "Prepared manifest belongs to a different sink")
        non_mapping_values |= _manifest_non_mapping_values(manifest)
        partition_id = manifest["partition_id"]
        if partition_id in seen:
            raise DataflowError("INVALID_CONTRACT",
                                "Duplicate prepared partition; two workers submitted one partition")
        seen.add(partition_id)
        if manifest.get('schema_ref') is not None:
            current_ref = _artifact_from_json(manifest['schema_ref'])
            current = schemas.read(current_ref)
            if declared_schema is not None and not declared_schema.equals(current, check_metadata=True):
                schema_drift = True
            schema_ref, declared_schema = current_ref, current
        manifest_columns = manifest["columns"]
        if manifest_columns is not None:
            if columns is None:
                columns = manifest_columns
            elif manifest_columns != columns:
                column_drift = True
        entries = manifest.get('partitions', [manifest])
        if not isinstance(entries, list) or len(entries) + len(partitions) > bounds.max_partitions:
            raise DataflowError('BUDGET_EXCEEDED', 'logical sink partition count exceeds bound')
        if sum(p['rows'] for p in entries) != manifest['rows'] or sum(p['bytes'] for p in entries) != manifest['bytes']:
            raise DataflowError('CORRUPT_ARTIFACT', 'logical sink partition totals disagree')
        for part in entries:
            pid = part['partition_id']
            if pid in partitions:
                raise DataflowError('INVALID_CONTRACT', 'duplicate logical sink partition')
            _artifact_from_json(part['data_ref'])
            entry = {'partition_id': pid, 'rows': part['rows'], 'bytes': part['bytes'],
                     'data_ref': part['data_ref'], 'scalar': manifest.get('scalar')}
            if 'block_partition' in part:
                from demiflow.execution.contracts.dataflow import BlockPartition
                tag = BlockPartition(**part['block_partition'])
                if tag.count > bounds.max_partitions:
                    raise DataflowError('BUDGET_EXCEEDED', 'logical partition count exceeds bound')
                entry['block_partition'] = dict(part['block_partition'])
            partitions[pid] = entry
        total_rows += manifest["rows"]
        total_bytes += manifest["bytes"]
    if non_mapping_values:
        columns = schema_ref = None
    elif schema_drift:
        raise DataflowError('SOURCE_CHANGED', 'Prepared partition Arrow schema drifted')
    elif column_drift:
        raise DataflowError('SOURCE_CHANGED', 'Prepared partition schema drifted')
    def order(part):
        tag = part.get('block_partition')
        return (tag['occurrence_id'], tag['index']) if tag else (part['partition_id'], -1)
    combined = {"schema": _COMBINED_SCHEMA, "sink_id": sink_id,
                "partitions": sorted(partitions.values(), key=order),
                "total_rows": total_rows, "total_bytes": total_bytes, "columns": columns}
    if schema_ref is not None:
        combined['schema_ref'] = _artifact_json(schema_ref)
    document(combined, bounds.max_control_bytes)
    return combined

def publication_blocks(manifest, *, store, bounds, batch_rows, publication_workspace,
                       publication_metadata, declared_schema=None, fixed_scan_batches=False, finite=False):
    """Read an ACKed or pending row publication inside its admitted memory envelope."""
    import contextlib
    import itertools
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import _decode_payload
    from demiflow.execution.contracts.record_codec import decode_frame, decode_document, line_limit, read_chunk_bytes, admit_workspace, metadata_bytes, raw_workspace, _typed_shape, _json_shape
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
    index_bytes = held_record_bytes = schema_bytes = last_output_bytes = 0

    def cached_bytes():
        if arrow.batch is None:
            return 0
        return arrow.ref.size_bytes + arrow.batch.get_total_buffer_size() + metadata_bytes(arrow.header)

    def held():
        return (control_bytes + index_bytes + batch_resident + held_record_bytes
                + cached_bytes() + schema_bytes + last_output_bytes)

    def call(function, *args, _frame_retained=0, **kwargs):
        retained = held() if publication_workspace else size
        return function(*args, retained=retained + _frame_retained, **kwargs)

    def index_call(function, *args, _frame_retained=0, **kwargs):
        return call(function, *args, _frame_retained=_frame_retained +
                    (stream.buffered_bytes if stream is not None else 0), **kwargs)

    def retain_index(value):
        nonlocal index_bytes
        index_bytes = value

    def table():
        from demiflow.execution.contracts.record_codec import admit_batch_conversion
        from demiflow.execution.outputs.batch_conversion import native_arrow_table, native_writer_workspace
        writer_window = []
        reserved = (held() - batch_resident + stream.buffered_bytes + (0 if publication_metadata else 65536)
                    if publication_workspace else 0)
        admit_batch_conversion(batch, 'pyarrow', schema=schema, bounds=bounds,
            reserved_bytes=reserved, resident_workspace=bool(publication_workspace),
            writer_copies=2 if publication_workspace else 0,
            writer_metadata=publication_metadata,
            observe_writer_workspace=writer_window.append if publication_metadata else None)
        result = native_arrow_table(batch, schema)
        if publication_workspace:
            if size > bounds.max_batch_bytes or result.nbytes > bounds.max_batch_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'native sink payload exceeds max_batch_bytes')
            overhead = writer_window[0] if publication_metadata else 65536
            if publication_metadata and native_writer_workspace(result.schema, bounds) > overhead:
                raise DataflowError('BUDGET_EXCEEDED', 'native writer schema exceeds its constructor admission')
            call(admit_workspace, 3 * result.get_total_buffer_size() + overhead,
                 bounds, _frame_retained=stream.buffered_bytes)
        elif size + result.nbytes > bounds.max_batch_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'native sink conversion coexistence exceeds max_batch_bytes')
        return result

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
                            raw = b''.join(store.read(leaf, max_bytes=leaf.size_bytes))
                            buffer = pa.py_buffer(raw)
                            _uncompressed_ipc(buffer, bounds)
                            options = pa.ipc.IpcReadOptions(ensure_alignment=pa.ipc.Alignment.DataTypeSpecific)
                            with pa.ipc.open_stream(buffer, options=options) as scanner:
                                value = scanner.read_next_batch()
                            value.validate(full=True)
                            if value.num_rows != count or expected is None:
                                raise DataflowError('INVALID_CONTRACT', 'native segment differs from row count or schema')
                            if output_schema is not None:
                                from .output_schema import project_batch
                                value = project_batch(value, output_schema, bounds,
                                    retained=held() + 4 * leaf.size_bytes + 65536)
                            elif not value.schema.equals(expected, check_metadata=True):
                                raise DataflowError('INVALID_CONTRACT', 'native segment differs from row count or schema')
                            for start in range(0, count, batch_rows):
                                output = pa.Table.from_batches([value.slice(start, batch_rows)])
                                yield output
                                last_output_bytes = output.get_total_buffer_size()
                                del output
                            rows += count
                            total += leaf.size_bytes
                            del raw, buffer, value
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
                    held_record_bytes = (_typed_shape(record.inline, bounds.max_row_bytes)[1]
                        if record.inline is not None else 0)
                    held_record_bytes += (_json_shape(record.source_position, bounds.max_control_bytes)[1]
                        + metadata_bytes((record.payload_ref, record.schema_ref, record.record_id)) + 256)
                    if is_arrow_record(record):
                        if batch:
                            output = table()
                            yield output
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
                            yield output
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
                        yield output
                        last_output_bytes = output.get_total_buffer_size()
                        del output
                        pending = None
                        arrow.close()
                    # Flush the previous window before constructing the
                    # next mutable row; its record already has an admitted
                    # immutable owner included in held_record_bytes.
                    if batch and (record.schema_ref != schema_ref or len(batch) >= batch_rows
                            or size + record.encoded_bytes > bounds.max_batch_bytes // 2):
                        output = table()
                        yield output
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
            yield table()
        if pending is not None:
            yield arrow_table(pa.Table.from_batches([pending[1].slice(pending[2], pending[3])]))
    finally:
        arrow.close()

class NativeTerminalSink(_DataflowArtifactSink):
    """Bind a published result manifest and a native destination to one commit.

    Staging streams bounded Arrow batches from worker-produced data. Native
    prepare/inspect/commit/abort retain all destination CAS and recovery rules.
    """
    def __init__(self, *, native, batch_rows=256, native_limits=None, admit_publication=None, **kwargs):
        super().__init__(**kwargs)
        self.native = native
        self._batch_rows = batch_rows
        self._native_limits = dict(native_limits or {})
        self._admit_publication = admit_publication
        from demiflow.execution.scheduler.dataflow_publication_budget import workspace_bytes, phased
        self._publication_workspace = workspace_bytes(self._configuration)
        self._publication_metadata = phased(self._configuration)
        if self._publication_workspace:
            from dataclasses import replace
            self._bounds = replace(self._bounds,
                max_resident_bytes=min(self._bounds.max_resident_bytes, self._publication_workspace))

    def _native_scope(self):
        from demiflow.execution.pipeline.run_context import payload_scope
        limits = dict(self._native_limits, memory_bytes=self._bounds.max_resident_bytes,
                      max_row_bytes=self._bounds.max_row_bytes,
                      max_batch_bytes=self._bounds.max_batch_bytes, batch_rows=self._batch_rows)
        return payload_scope(self._action.context, None, owner_limits=limits)

    def prepare(self, manifest, context):
        result = super().prepare(manifest, context)
        # An intermediate cut commits the durable result prefix, while the
        # external destination publishes exactly once when all inputs finish.
        with self._native_scope():
            if manifest.get('final', True) and self._admit_publication is not None:
                self._admit_publication()
            result['native'] = None
            if manifest.get('final', True):
                blocks = self._batches(manifest)
                if self._has_staged_batches(manifest):
                    result['native'] = self.native.prepare_publication(blocks, context, result['ref'])
                else:
                    result['native'] = self.native.prepare(blocks, context)
        return result

    def _has_staged_batches(self, manifest):
        if (self._sink_id != 'write_lance' or self._configuration.get('input_carrier') != FIXED_SCAN_BATCHES
                or self.native.spec.schema is not None or not manifest['total_rows']
                or len(manifest['partitions']) != 1):
            return False
        from demiflow.execution.storage.segments import ARROW_STREAM_MEDIA, segment_refs
        root = _artifact_from_json(manifest['partitions'][0]['data_ref'])
        entries = segment_refs(self._store, root, self._bounds)
        try:
            leaf = next(entries, None)
            return leaf is not None and leaf.media_type == ARROW_STREAM_MEDIA
        finally:
            entries.close()

    def _batches(self, manifest):
        return publication_blocks(manifest, store=self._store, bounds=self._bounds,
            batch_rows=self._batch_rows, publication_workspace=self._publication_workspace,
            publication_metadata=self._publication_metadata,
            fixed_scan_batches=self._configuration.get('input_carrier') == FIXED_SCAN_BATCHES,
            declared_schema=getattr(getattr(self.native, "spec", None), "schema", None))

    def inspect(self, prepared, context):
        artifact = super().inspect(prepared, context)
        if prepared['native'] is None:
            return artifact
        if 'publication' in prepared['native']:
            from demiflow.execution.storage.segments import segment_refs
            if (prepared['native']['publication'] != prepared['ref']
                    or prepared['native']['rows'] != prepared['manifest']['total_rows']
                    or hashlib.sha256(self._publication_bytes(prepared['manifest'], context)).hexdigest()
                        != prepared['ref']['digest']):
                raise DataflowError('CORRUPT_ARTIFACT', 'Native merge input differs from the sealed publication')
            witness = self._store.object_signature(_artifact_from_json(prepared['ref']))
            for part in prepared['manifest']['partitions']:
                # Traversal authenticates each index; leaves use the same
                # inode proof as prepare, including a cold checksum on reopen.
                for ref in segment_refs(self._store, _artifact_from_json(part['data_ref']), self._bounds):
                    if not self._leaf_present(ref, witness):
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

    def commit(self, prepared, context):
        if prepared['native'] is None:
            return super().commit(prepared, context)
        native = (None if type(self.native) is _CallbackSink
                  else self.native.inspect(prepared['native'], context))
        if native is None:
            with self._native_scope():
                if 'publication' in prepared['native']:
                    native = self.native.commit(prepared['native'], context,
                        blocks=self._batches(prepared['manifest']), batch_rows=self._batch_rows)
                else:
                    native = self.native.commit(prepared['native'], context)
        artifact = super().commit(prepared, context)
        return {**artifact, 'data': {**artifact['data'], 'native_receipt': native}}

    def abort(self, prepared, context):
        if prepared['native'] is not None:
            self.native.abort(prepared['native'], context)
        super().abort(prepared, context)

def make_native_terminal_sink(spec, *, request, services, publication_reserved_bytes=None, admit_publication=None):
    from demiflow.execution.scheduler.dataflow_publication_budget import workspace_bytes
    declaration, write_options = terminal_write_target(request)
    workspace = workspace_bytes(spec.configuration)
    if workspace:
        control = max(1, min(services.bounds.max_control_bytes, services.bounds.max_resident_bytes // 8))
        if (type(publication_reserved_bytes) is not int
                or workspace + control > publication_reserved_bytes
                or publication_reserved_bytes > services.bounds.max_resident_bytes):
            raise DataflowError('INVALID_CONTRACT', 'native publication workspace lacks sealed residency reservation')
    if request.kind == 'write_lance':
        if declaration.expected_version is not None and not services.action.replaying:
            from demiflow.lance.storage import inspect_lance
            from demiflow.errors import LanceWriteConflict
            current = inspect_lance(declaration.uri, None, declaration.storage_options)
            if current.resolved_version != declaration.expected_version:
                raise LanceWriteConflict('Lance CAS baseline changed before source execution')
        # Historical final ACKs are inspected at their original committed
        # version. A later destination head must not reject that replay.
        # Native prepare and commit still enforce the actual publication CAS.
        from demiflow.data.sources import LanceSource
        from demiflow.lance.model import LanceScanSpec
        # The sealed request identifies an exact scan; its already staged
        # output supplies the count. Never rescan source data during commit.
        # Unknown/transformed/filtered streams retain the existing auto mode.
        exact_merge_source = (type(request.source) is LanceSource
            and isinstance(request.source.query, LanceScanSpec)
            and not request.source.query.filter and not request.source.query.projection
            and not request.plan.operations)
        native = resolve_native_target(services.action, declaration,
                                       write_options=write_options, exact_merge_source=exact_merge_source)
        if declaration.mode == 'create':
            from demiflow.lance.storage import inspect_lance
            from demiflow.errors import LanceResourceNotFound, LanceWriteConflict
            action = services.action
            # Before any model call, retain the same absent-target admission
            # fact used by workbench recovery. Actual prepare still checks CAS.
            if not action.replaying:
                try:
                    inspect_lance(declaration.uri, None, declaration.storage_options)
                except LanceResourceNotFound:
                    from demiflow.execution.outputs.lance_sink import create_target_absent_binding
                    view = action.context.journal.execution_view(detail='summary', action_ids=[action.action_id])
                    intent = next((e['value'] for e in view['events'] if e['kind'] == 'intent'), None)
                    if intent is None and action.record['declaration']['kind'] == 'write_table':
                        from demiflow.execution.contracts.recovery_contract import identity
                        intent = {'kind': 'write_table', 'spec': declaration.to_dict(),
                                  'request_hash': declaration.content_hash,
                                  'operation_id': identity([action.context.ref.run_id, action.action_id, 1])}
                        action.context.journal.action_event(action.action_id, 'intent', intent)
                    binding = create_target_absent_binding(action.context.ref.run_id,
                        action.action_id, action.record['declaration'], intent)
                    if binding is not None:
                        action.context.journal.bind_source(action.context.fence,
                            action.action_id + '-create-target-absent', binding)
                else:
                    raise LanceWriteConflict('Create target already exists')
    else:
        native = resolve_native_target(services.action, declaration, write_options=write_options)
    batch_rows = min(256, (services.policy.native_limits or {}).get("batch_rows", 256),
                     services.action.context.limits['batch_rows'])
    if spec.configuration.get('input_carrier') == FIXED_SCAN_BATCHES:
        requested = request.source.query.batch_size or batch_rows
        batch_rows = min(requested, (services.policy.native_limits or {}).get('batch_rows', requested))
        if 'batch_rows' in services.action.context.explicit_limits:
            batch_rows = min(batch_rows, services.action.context.limits['batch_rows'])
    return NativeTerminalSink(native=native, batch_rows=batch_rows, native_limits=services.policy.native_limits,
        admit_publication=admit_publication,
        sink_id=request.kind, store=services.store,
        action=services.action, bounds=services.bounds, configuration=dict(spec.configuration))


def inspect_native_publication(native_action, prepared, *, store, bounds, make_context):
    """Inspect the original terminal target and composite receipt without selecting history."""
    from demiflow.execution.outputs.lance_sink import LanceSink, spec_from_identity
    native = LanceSink(native_action, spec_from_identity(native_action.declaration['sink']))
    sink = NativeTerminalSink(native=native, sink_id='write_lance', store=store,
        action=native_action, bounds=bounds, configuration={})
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
