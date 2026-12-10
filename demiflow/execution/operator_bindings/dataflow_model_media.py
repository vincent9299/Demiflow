"""Image declarations and received bytes over the original bound capabilities.

This module does not create a run, reserve an account, or authenticate a worker.
The common driver binding owns the lifetime of the finite maps and proof cache.
"""

from collections.abc import Mapping
import hashlib

from demiflow.execution.contracts.dataflow import Bounds, GraphNode, NativeJournalCommand, NativeJournalReply, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import metadata_bytes
from demiflow.execution.operator_bindings.image_validation import ImageValidator
from demiflow.operator_llm.image_port import BoundImageWriter
from demiflow.operator_llm.media import image_decode_policy, media_limits


# Encoded input, a fixed read buffer, and conversion/verification can coexist.
# The isolated decoder has a separate process limit. Its request/result JSON,
# paths, Python metadata and subprocess arguments share this finite allowance.
_METADATA_WORKSPACE = 1024 * 1024
_PROOF_WORKSPACE = 256 * 4096


def _image_policy(options, bounds):
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Image declaration requires original finite bounds')
    return image_decode_policy(media_limits(options), memory_bytes=bounds.max_resident_bytes,
                               timeout_s=options['timeout_s'])


def image_operation_workspace(options, bounds):
    """Return the original decoder ceiling plus simultaneous finite buffers.

    This is a passive size, not an allocation. The authenticated driver must
    obtain it before reading received bytes or starting their isolated decoder.
    """
    policy = _image_policy(options, bounds)
    return policy['decode_memory_bytes'] + 3 * policy['max_bytes'] + _METADATA_WORKSPACE


def declaration_driver_workspace(declaration, bounds):
    """Measure image work in exact passive prompt factories, including private.

    Routed declarations contribute their largest child requirement. This query
    never constructs actors and does not enable otherwise rejected image routes.
    Ordinary non-image factories contribute zero bytes.
    """
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.operator_bindings.dataflow_model_factory import PromptFactory, RoutedPromptFactory
    from demiflow.operator_llm.declaration import PromptCallSpec
    from demiflow.operator_llm.model import PromptPack, PromptDefinition

    if type(declaration) is not CallableSpec:
        return 0
    if declaration.target is RoutedPromptFactory:
        args = declaration.constructor_args
        children = args[0] if len(args) == 5 else None
        if (type(children) is not dict or not 1 <= len(children) <= 32
                or any(type(name) is not str or not name or type(child) is not CallableSpec
                       or child.target is not PromptFactory for name, child in children.items())):
            raise DataflowError('INVALID_CONTRACT', 'Image workspace requires original routed declarations')
        return max(declaration_driver_workspace(child, bounds) for child in children.values())
    if declaration.target is not PromptFactory:
        return 0
    args = declaration.constructor_args
    if (len(args) != 2 or type(args[0]) is not PromptCallSpec
            or type(args[0].config) is not PromptPack):
        raise DataflowError('INVALID_CONTRACT', 'Image workspace requires an original passive prompt')
    operation = args[0]
    prompt = operation.config.prompt_definitions[operation.prompt_name]
    if type(prompt) is not PromptDefinition:
        raise DataflowError('INVALID_CONTRACT', 'Image workspace requires a platform prompt definition')
    if prompt.response_format != 'image':
        return 0
    # Private storage is unrelated to image residency; do not filter children
    # based on diagnostic/history mode or obtain a journal here.
    options = operation.options or {}
    policy_options = {'limits': options.get('limits', {}),
                      'timeout_s': options.get('timeout_s', prompt.model.provider.get('timeout_s', 600))}
    return image_operation_workspace(policy_options, bounds)


def _image_nodes(nodes, bounds):
    if (type(bounds) is not Bounds or type(nodes) not in (tuple, list)
            or len(nodes) > bounds.max_nodes):
        raise DataflowError('INVALID_CONTRACT', 'Image binding requires bounded sealed nodes')
    for node in nodes:
        if type(node) is not GraphNode:
            raise DataflowError('INVALID_CONTRACT', 'Image binding requires original graph nodes')
        config = node.kernel.configuration
        if node.kernel.kind == 'prompt' and config.get('response_format') == 'image':
            yield node, config
        elif node.kernel.kind == 'routed_prompt':
            # Existing routed execution forbids image children. Do not silently
            # ignore one if an invalid sealed caller nevertheless presents it.
            routes = config.get('routes', {})
            if any(child.get('response_format') == 'image' for child in routes.values()):
                raise DataflowError('INVALID_CONTRACT', 'Routed image execution is not supported')


def image_binding_workspace_bound(nodes, bounds):
    """Bound copied declarations, writer maps and the complete finite proof cache.

    Trusted assembly acquires this control hold before constructing the handler
    and keeps it until all consumers have exited. This function grants nothing.
    """
    size, count = 8192, 0
    for node, config in _image_nodes(nodes, bounds):
        count += 1
        size += 2 * metadata_bytes((node.occurrence_id, config['options'])) + 8192
    return size + _PROOF_WORKSPACE if count else 0


class BoundOutputImageWriter(BoundImageWriter):
    """Validate and stage received bytes using only pre-bound narrow operations.

    The authenticated caller already holds the operation workspace. It supplies
    this exact declaration's policy, a shared bounded validator and fixed root.
    No field contains an action, run, journal, store or budget account.
    """

    def __init__(self, *, options, policy, validator, temporary_bytes, persist_received, publish_received):
        self._options = options
        self._limits = media_limits(options)
        self._policy = policy
        self._validator = validator
        self._temporary_bytes = temporary_bytes
        self._persist_received = persist_received
        self._publish_received = publish_received

    def store_image(self, raw, options):
        """Preserve a received effect under its original content policy and root."""
        if options != self._options:
            raise DataflowError('INVALID_CONTRACT', 'Image options differ from the sealed declaration')
        if type(raw) is not bytes or len(raw) > self._limits['max_image_bytes']:
            raise ValueError('Image exceeds max_image_bytes')
        with self._persist_received():
            self._validator.validate(raw, limits=self._limits,
                policy_factory=lambda: self._policy,
                scratch=lambda encoded: self._temporary_bytes(encoded,
                    max_bytes=self._limits['max_image_bytes'],
                    metadata_file_bytes=32768, max_metadata_files=2))
            return self._publish_received(raw)


class ImageCommandHandler:
    """Handle only authenticated image commands through fixed narrow closures.

    ``bounds`` and ``limits`` are passive sealed values, never permission to use
    memory. Trusted assembly owns the binding control hold and calls this only
    after the original worker identity check. Each call acquires its actual
    operation workspace before it reads, validates or publishes received bytes.
    """

    operations = frozenset({'stage_image'})

    def __init__(self, nodes, *, bounds, limits, read_artifact, temporary_bytes,
                 persist_received, bind_object_outputs, reserve_storage,
                 effect_watermark, driver_operation_workspace):
        if (type(bounds) is not Bounds or not isinstance(limits, Mapping)
                or set(limits) != {'max_requests'} or type(limits['max_requests']) is not int
                or limits['max_requests'] < 0):
            raise DataflowError('INVALID_CONTRACT', 'Image handler requires sealed finite limits')
        for capability in (read_artifact, temporary_bytes, persist_received,
                           bind_object_outputs, reserve_storage, effect_watermark,
                           driver_operation_workspace):
            if not callable(capability):
                raise DataflowError('INVALID_CONTRACT', 'Image handler lacks an original bound capability')
        # The value is an admission requirement for the trusted common binder;
        # constructor execution must be inside that binder's control hold.
        self.workspace_bound = image_binding_workspace_bound(nodes, bounds)
        self._read_artifact = read_artifact
        self._operation_workspace = driver_operation_workspace
        self._entries = {}
        self._closed = False
        declarations, specs = {}, {}
        for node, config in _image_nodes(nodes, bounds):
            if node.occurrence_id in declarations:
                raise DataflowError('INVALID_CONTRACT', 'Image occurrence is duplicated')
            options = thaw_record_value(config['options'])
            policy = _image_policy(options, bounds)
            root = options['object_store']
            if type(root) is not str or not root or len(root.encode()) > 4096:
                raise DataflowError('INVALID_CONTRACT', 'Image destination is not a bounded sealed root')
            maximum = config.get('max_requests')
            if maximum is None:
                maximum = limits['max_requests']
            if type(maximum) is not int or maximum < 0:
                raise DataflowError('INVALID_CONTRACT', 'Image request declaration must be finite')
            declarations[node.occurrence_id] = options, policy, maximum
            specs[root] = max(specs.get(root, 0), policy['max_bytes'])
        if not declarations:
            return
        if len(specs) > 64:
            raise DataflowError('INVALID_CONTRACT', 'Image destinations exceed the original participant bound')
        for node_id, (_options, policy, maximum) in declarations.items():
            reserve_storage(maximum, policy['max_bytes'], node_id)
        outputs = bind_object_outputs(specs, effect_watermark)
        if (not isinstance(outputs, Mapping) or set(outputs) != set(specs)
                or any(not callable(publish) for publish in outputs.values())):
            raise DataflowError('INVALID_CONTRACT', 'Object binding returned different destinations')
        validator = ImageValidator()
        for node_id, (options, policy, _maximum) in declarations.items():
            writer = BoundOutputImageWriter(options=options, policy=policy, validator=validator,
                temporary_bytes=temporary_bytes, persist_received=persist_received,
                publish_received=outputs[options['object_store']])
            self._entries[node_id] = options, writer, image_operation_workspace(options, bounds)

    def __call__(self, command, request):
        """Return the original reply only after authenticated bytes are persisted."""
        from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields
        if (self._closed or type(command) is not NativeJournalCommand
                or command.operation != 'stage_image' or not isinstance(request, Mapping)
                or set(request) != {'image_ref'} or command.node_id not in self._entries):
            raise DataflowError('INVALID_CONTRACT', 'Image command has no sealed image declaration')
        options, writer, required = self._entries[command.node_id]
        ref = artifact_reference_from_fields(request['image_ref'])
        maximum = media_limits(options)['max_image_bytes']
        if ref.size_bytes > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Image artifact exceeds its sealed byte ceiling')
        with self._operation_workspace(required) as granted:
            if type(granted) is not int or granted < required:
                raise DataflowError('BUDGET_EXCEEDED', 'Image operation has insufficient actual workspace')
            raw = _read_encoded(ref, maximum=maximum, read_artifact=self._read_artifact)
            result = writer.store_image(raw, options)
            # The same physical hold covers read buffers, decoder and staging.
            del raw
        return NativeJournalReply(command.operation_id, result, None)

    def close(self):
        """Drop finite binding state after the original owner drains consumers."""
        self._closed = True
        self._entries.clear()


def _read_encoded(ref, *, maximum, read_artifact):
    """Read a verified reference without retaining an unbounded list of chunks."""
    if ref.size_bytes > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Image artifact exceeds its sealed byte ceiling')
    buffer = bytearray(ref.size_bytes)
    view = memoryview(buffer)
    stream = read_artifact(ref, max_bytes=maximum)
    offset = 0
    digest = hashlib.sha256()
    try:
        for chunk in stream:
            if type(chunk) is not bytes or offset + len(chunk) > len(buffer):
                raise DataflowError('INVALID_CONTRACT', 'Image artifact differs from its bounded reference')
            view[offset:offset + len(chunk)] = chunk
            digest.update(chunk)
            offset += len(chunk)
        if offset != ref.size_bytes or digest.hexdigest() != ref.digest:
            raise DataflowError('INVALID_CONTRACT', 'Image artifact differs from its original digest or size')
    finally:
        view.release()
        if hasattr(stream, 'close'):
            stream.close()
    return bytes(buffer)
