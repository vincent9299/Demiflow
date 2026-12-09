"""Authenticate saved local boundaries using 14 before 15 confirms them.

Pure value relationships live in 16. This unit verifies original saved bytes
and segment selections; it never synthesizes missing material by computation.
"""
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    MANIFEST_MEDIA_TYPES, operator_manifest_media, inline_operator_runtime,
    decode_operator_manifest,
    operator_segment_media, validate_operator_transition, validate_operator_segment_selection,
)
from demiflow.execution.storage.streams import read_document
from contextlib import nullcontext


def _hold(workspace, value):
    return nullcontext(value) if workspace is None else workspace.holding(value)


def _read_value(reference, *, store, bounds, decoder, workspace, maximum=None, **decode_options):
    raw = read_document(reference, store, bounds, _maximum=maximum,
        resident_bytes=None if workspace is None else workspace.capacity)
    if workspace is not None:
        from ..contracts.record_codec import raw_workspace
        # Closed decoders detach/freeze the same metadata. Admit the six
        # parse/validation/copy owners before constructing any of those trees.
        workspace.admit(6 * raw_workspace(raw, typed=False))
    return decoder(raw, bounds=bounds, **decode_options)


def operator_verification_memory(unit_limits, *, bounds, unit_counts=None, restore_memberships=None):
    """Compose the original serial verifier's complete immutable material peak.

    The current and previous heads may coexist while runtime/terminal prefixes
    are compared. Each side retains its complete manifest, candidate/closure
    descriptions and one segment/index/Record decoding peak. The original unit
    capture/save/spool/control declarations already include their format's
    copying peaks. Conservatively retain both sides rather than discounting
    shared images or native bodies. The original operation lane admits this
    maximum once; it is not a per-unit Driver allocation.
    """
    if not unit_limits:
        raise DataflowError('INVALID_CONTRACT', 'Operator verification requires original unit declarations')
    counts = {key: 1 for key in unit_limits} if unit_counts is None else unit_counts
    if (set(counts) != set(unit_limits)
            or any(type(count) is not int or not 0 < count <= bounds.max_partitions for count in counts.values())):
        raise DataflowError('INVALID_CONTRACT', 'Operator verification requires exact declared partition counts')
    peak = max(2 * sum(value[name] for name in (
        'capture_bytes', 'save_bytes', 'spool_metadata_bytes', 'control_bytes'))
        for value in unit_limits.values())
    # Final target publication retains every independently completed head.
    # Captures include each head's complete metadata codec proof; keep that
    # aggregate beside the largest serial save/publication format workspace.
    if all(value.get('progress_revision', 0) >= 4 for value in unit_limits.values()):
        # final_heads retains decoded manifests and references, not each
        # unit's output bodies, kernel image and frozen business capture.
        # The existing restore metadata bound covers the head plus runtime,
        # carrier and projections. Keep its full aggregate beside the largest
        # serial decoder/save workspace; no native-body sharing is assumed.
        final_heads = sum(counts[key] * value['restore_metadata_bytes']
            for key, value in unit_limits.items())
        final_codec = max(max(value['restore_workspace_bytes'],
            value['save_bytes'] + value['control_bytes']) for value in unit_limits.values())
    else:
        final_heads = sum(counts[key] * value['capture_bytes'] for key, value in unit_limits.items())
        final_codec = max(value['save_bytes'] + value['control_bytes'] for value in unit_limits.values())
    peak = max(peak, final_heads + final_codec)
    # Tracing a semantic kernel image also decodes its typed state tree. The
    # original image owner supplies that peak; small pure images remain below
    # the existing manifest/segment verification window.
    peak = max(peak, max(value['capture_bytes'] + value['control_bytes']
        + value['image_workspace_bytes'] for value in unit_limits.values()))
    if any('restore_metadata_bytes' in value for value in unit_limits.values()):
        # Selection keeps all chosen heads, one growing carrier/forest and one
        # serial page codec. The original O lane remains the sole workspace.
        memberships = (counts,) if restore_memberships is None else restore_memberships
        if not memberships or any(not member or not set(member) <= set(counts)
                or any(type(count) is not int or not 0 < count <= counts[key] for key, count in member.items())
                for member in memberships):
            raise DataflowError('FENCED', 'Recovery workspace requires exact original work and upstream membership')
        for member in memberships:
            peak = max(peak, sum(count * unit_limits[key]['restore_metadata_bytes'] for key, count in member.items())
                + max(max(unit_limits[key]['restore_workspace_bytes'] for key in member),
                      sum(count * unit_limits[key]['restore_carrier_workspace_bytes'] for key, count in member.items())))
    if type(peak) is not int or not 0 < peak <= bounds.max_resident_bytes:
        return None
    return peak


def validate_saved_operator_manifest(reference, *, store, bounds, unit_spec=None, node=None, workspace=None,
                                    graph=None, physical=None, authorize_demand=None, previous=None):
    """Read a head, prove its new segments and compare its original predecessor.

    The caller retains the typed material closures before using this result in
    a confirmation transaction. Runner and terminal transitions use the same
    decoded current material; reading bytes alone cannot confirm progress.
    """
    if reference.media_type not in MANIFEST_MEDIA_TYPES:
        raise DataflowError('INVALID_CONTRACT', 'Local confirmation requires its typed manifest')
    value = _read_value(reference, store=store, bounds=bounds, decoder=decode_operator_manifest, workspace=workspace)
    if reference.media_type != operator_manifest_media(value):
        raise DataflowError('CORRUPT_ARTIFACT', 'Manifest schema differs from its storage type')
    with _hold(workspace, value):
        _validate_saved_operator_material(value, store=store, bounds=bounds, unit_spec=unit_spec,
            node=node, workspace=workspace, graph=graph, physical=physical,
            authorize_demand=authorize_demand, previous=previous)
    return value


def validate_selected_operator_manifest(reference, *, selection, unit_spec=None, node=None, workspace=None):
    """Verify selected state while honoring positively retired output history.

    An immutable head records its original output delta as evidence. That
    delta may leave material custody once its consumer saved every input.
    Only the original protected ledger selection can prove this distinction;
    missing bytes without that proof still fail normal material validation.
    """
    from ..contracts.operator_checkpoint import operator_unit_id, operator_stream_id, operator_ranges_contain
    from dataclasses import asdict
    ledger, bounds = selection.ledger, selection.bounds
    if reference.media_type not in MANIFEST_MEDIA_TYPES or not selection.active:
        raise DataflowError('FENCED', 'Selected material requires its original protected view')
    value = _read_value(reference, store=selection.store, bounds=bounds,
        decoder=decode_operator_manifest, workspace=workspace)
    if reference.media_type != operator_manifest_media(value):
        raise DataflowError('CORRUPT_ARTIFACT', 'Manifest schema differs from its storage type')
    candidate = value['candidate']
    selected = ledger.selected_head(operator_unit_id(candidate['unit'], bounds=bounds), owner=selection.owner)
    if (selected is None or selected['reference'] != asdict(reference)
            or selected['version'] != candidate['version'] or selected['unit'] != candidate['unit']):
        raise DataflowError('FENCED', 'Restore material differs from its independently selected head')
    retired = {}
    with _hold(workspace, value):
        for output in value['outputs']:
            stream_id = operator_stream_id(output['stream'])
            stream = ledger.selected_stream(stream_id, owner=selection.owner)
            if (stream is None or stream['stream'] != output['stream']
                    or not operator_ranges_contain(stream['coverage'], output['coverage'], bounds=bounds)):
                raise DataflowError('CORRUPT_ARTIFACT', 'Selected output lost its original stream coverage')
            retired[stream_id] = stream['retired']
        with _hold(workspace, retired):
            _validate_saved_operator_material(value, store=selection.store, bounds=bounds,
                unit_spec=unit_spec, node=node, workspace=workspace, retired=retired,
                graph=ledger.graph, physical=ledger.physical)
    return value


def _validate_saved_operator_material(value, *, store, bounds, unit_spec, node, workspace, retired=None,
                                      graph=None, physical=None, authorize_demand=None, previous=None):
    if node is not None and node.kernel.state == 'nonrecoverable':
        from ..contracts.operator_checkpoint_spec import ATTEMPT_ONLY_SCHEMAS
        if (physical is None or physical.recovery != 'attempt_only'
                or physical.operator_checkpoint['schema'] not in ATTEMPT_ONLY_SCHEMAS):
            raise DataflowError('FENCED', 'Opaque state progress requires its original attempt-only plan')
    if unit_spec is not None:
        from ..contracts.operator_checkpoint_spec import validate_operator_output_limits
        validate_operator_output_limits(value['outputs'], limits=unit_spec['limits'])
        adapter = unit_spec['state_adapter']
        required = (set() if 'runtime' in value else {'runtime'}) | (
            {adapter} if adapter in ('kernel', 'terminal') and not (adapter == 'kernel' and 'kernel' in value) else set())
        if graph is not None and physical is not None:
            from ..contracts.operator_routes import operator_finite_outputs
            required.update(operator_finite_outputs(physical, graph, value['candidate']['unit']['occurrence_id']))
        if not required <= set(value['state_refs']) or set(value['state_refs']) - required - {'demand'}:
            raise DataflowError('FENCED', 'Operator snapshot differs from its sealed state adapter')
        if adapter == 'kernel' and 'kernel' not in value:
            from ..kernels.operator import IMAGE_MEDIA_TYPE
            image = value['state_refs']['kernel']
            if image['media_type'] != IMAGE_MEDIA_TYPE or image['size_bytes'] > unit_spec['limits']['image_bytes']:
                raise DataflowError('BUDGET_EXCEEDED', 'Operator state exceeds its sealed image format or limit')
            if 'format_capacity_bytes' in unit_spec['limits']:
                from ..contracts.state_codec import image_decode_workspace
                from ..contracts.record_codec import admit_workspace
                from ..storage.streams import read_kernel_image
                capacity = unit_spec['limits']['image_workspace_bytes']
                def admit_image(size):
                    admit_workspace(size, bounds, resident_bytes=capacity)
                unit = value['candidate']['unit']
                raw = read_kernel_image(store, ArtifactRef(**image), bounds,
                    occurrence=unit['occurrence_id'], partition=unit['partition_id'], admit=admit_image)
                # Prove reconstruction without creating a second business
                # state tree. Only a fully readable image can advance a head.
                admit_image(image_decode_workspace(raw))
                del raw
    if 'kernel' in value:
        from ..kernels.operator import _pure_image_spec
        from ..contracts.state_codec import measure
        from ..contracts.operator_kernel_image import PURE_BYTES
        if node is not None and (node.kernel.kind != value['kernel']['kind'] or not _pure_image_spec(node.kernel)):
            raise DataflowError('FENCED', 'Inline kernel differs from its sealed state owner')
        maximum = min(PURE_BYTES, bounds.max_state_bytes,
            PURE_BYTES if unit_spec is None else unit_spec['limits']['image_bytes'])
        # This only checks the old image's format limit. No encoded copy is
        # needed during confirmation; restoration owns the actual encoding.
        image = dict(value['kernel'], operator_inputs=dict(version=1, batch=[]))
        measure(image, max_bytes=maximum,
            workspace_bytes=bounds.max_resident_bytes if workspace is None else workspace.capacity - workspace.retained)
    runtime = _runtime(value, store=store, bounds=bounds, workspace=workspace)
    if (unit_spec is not None and unit_spec['state_adapter'] == 'source'
            and (runtime is None or 'source_window_usage' not in runtime)):
        raise DataflowError('FENCED', 'Sealed source checkpoint omits its original stopped grant use')
    _validate_runtime_transition(previous, value, runtime, store=store, bounds=bounds, workspace=workspace)
    if runtime is not None:
        if physical is not None and graph is not None:
            from ..contracts.operator_routes import validate_operator_output_counts
            occurrence = value['candidate']['unit']['occurrence_id']
            for edge in graph.edges:
                if edge.producer != occurrence:
                    continue
                spec = next((spec for spec in physical.exchanges if spec.edge_id == edge.edge_id), None)
                if spec is not None:
                    validate_operator_output_counts(value['outputs'], runtime, edge=edge, spec=spec,
                        partition=value['candidate']['unit']['partition_id'], bounds=bounds)
            from .operator_finite import validate_finite_spools
            with _hold(workspace, runtime):
                validate_finite_spools(value, physical=physical, graph=graph, store=store,
                                      bounds=bounds, workspace=workspace, previous=previous)
    with _hold(workspace, runtime):
        if runtime is not None:
            from .operator_demand import validate_demand
            validate_demand(value, runtime, graph=graph, physical=physical, store=store, bounds=bounds,
                workspace=workspace, authorize=authorize_demand)
        terminal = _terminal(value, store=store, bounds=bounds, workspace=workspace)
    if terminal is not None:
        if (runtime is None or terminal['rows'] != runtime['metrics']['rows_output']
                or node is not None and (node.kind != 'terminal' or terminal['sink_id'] !=
                    node.kernel.configuration.get('sink_id', node.kernel.kind))
                or unit_spec is not None and terminal['stage_id'] != unit_spec['stage_id']):
            raise DataflowError('FENCED', 'Terminal state differs from its original runner or sealed sink')
    with _hold(workspace, runtime):
        _validate_terminal_transition(previous, terminal, store=store, bounds=bounds, workspace=workspace)
    del terminal, runtime
    # Keep only the current segment's bounded position map live. Multiple
    # routes may share a segment body; their selections stay independently exact.
    for output in value['outputs']:
        for descriptor in output['segments']:
            if retired is not None:
                from ..contracts.operator_checkpoint import operator_stream_id, operator_ranges_contain
                if operator_ranges_contain(retired.get(operator_stream_id(output['stream']), ()),
                                           descriptor['coverage'], bounds=bounds):
                    continue
            from ..contracts.operator_checkpoint import operator_output_index
            if operator_output_index(descriptor) is None:
                _validate_output_segment(descriptor, stream=output['stream'], store=store,
                    bounds=bounds, unit_spec=unit_spec, workspace=workspace)
                continue
            from ..exchange.operator_replay_index import OperatorOutputIndex
            call = (lambda function, *args, **kwargs: function(*args, **kwargs)) if workspace is None else workspace.frame_call
            index = OperatorOutputIndex(descriptor, stream=output['stream'], store=store,
                bounds=bounds, frame_call=call)
            try:
                for leaf in index:
                    with _hold(workspace, index.metadata):
                        _validate_output_segment(leaf, stream=output['stream'], store=store,
                            bounds=bounds, unit_spec=unit_spec, workspace=workspace)
            finally:
                index.close()


def _validate_output_segment(descriptor, *, stream, store, bounds, unit_spec, workspace):
    """Verify one original data window beneath either inline or indexed output."""
    from ..contracts.operator_checkpoint import inline_operator_segment, operator_segment_positions
    segment = inline_operator_segment(descriptor, stream, bounds=bounds)
    if segment is None:
        reference = ArtifactRef(**descriptor['material'])
        segment = _read_value(reference, store=store, bounds=bounds,
            decoder=validate_operator_segment_selection, descriptor=descriptor, workspace=workspace)
        if operator_segment_media(segment) != reference.media_type:
            raise DataflowError('CORRUPT_ARTIFACT', 'Saved segment type differs from its original format')
    positions = operator_segment_positions(segment)
    if unit_spec is not None and len(positions) > unit_spec['limits']['output_rows']:
        raise DataflowError('BUDGET_EXCEEDED', 'Operator segment exceeds its sealed original row window')
    if (segment['producer_unit_id'] != stream['producer_unit_id']
            or segment['output_port'] != stream['output_port']):
        raise DataflowError('CORRUPT_ARTIFACT', 'Saved segment has another original producer')
    from demiflow.execution.storage.operator_records import inspect_operator_records
    record_call = None if workspace is None else workspace.frame_call
    capacity = None if unit_spec is None else unit_spec['limits'].get('format_capacity_bytes')
    if capacity is not None:
        def record_call(function, *args, retained=0, **kwargs):
            # Inspection uses the exact same pre-allocation admission
            # as a materializing cold reader. Prove each original row
            # can replay in its sealed serial codec window before
            # confirming it, while keeping the existing outer O hold.
            if workspace is not None:
                workspace.admit(0)
            return function(*args, resident_bytes=capacity, retained=retained, **kwargs)
    with _hold(workspace, segment):
        count = inspect_operator_records(store, ArtifactRef(**segment['records_ref']), bounds=bounds,
            frame_call=record_call,
            expected_rows=len(positions))
    if count != len(positions):
        raise DataflowError('CORRUPT_ARTIFACT', 'Position map differs from its original record count')


def _runtime(manifest, *, store, bounds, workspace=None):
    from ..contracts.operator_runtime import MEDIA, decode_operator_runtime
    if 'runtime' in manifest:
        if workspace is not None:
            from ..contracts.record_codec import metadata_bytes
            workspace.admit(6 * metadata_bytes(manifest['runtime']) + 4096)
        return inline_operator_runtime(manifest, bounds=bounds)
    raw = manifest['state_refs'].get('runtime')
    if raw is None:
        return None
    reference = ArtifactRef(**raw)
    if reference.media_type != MEDIA:
        raise DataflowError('CORRUPT_ARTIFACT', 'Operator runtime state requires its original typed carrier')
    return _read_value(reference, store=store, bounds=bounds, decoder=decode_operator_runtime, workspace=workspace)


def saved_source_window_usage(manifest, *, store, bounds, workspace=None):
    """Read exact stopped grants from original source material, without refund.

    Only 13 calls 07 after validating this immutable candidate. Missing fields
    remain distinguishable from a source that legitimately consumed no grant.
    """
    if manifest['candidate']['unit']['scope_kind'] != 'source':
        return None
    runtime = _runtime(manifest, store=store, bounds=bounds, workspace=workspace)
    if runtime is None or 'source_window_usage' not in runtime:
        return None
    from ..contracts.execution_shares import decode_source_window_usage
    return decode_source_window_usage(thaw_json(runtime['source_window_usage']), bounds=bounds)


def _terminal(manifest, *, store, bounds, workspace=None):
    from ..outputs.manifests import MANIFEST_MEDIA, validate_work_shape
    from ..contracts.record_codec import decode_metadata
    raw = manifest['state_refs'].get('terminal')
    if raw is None:
        return None
    reference = ArtifactRef(**raw)
    if reference.media_type != MANIFEST_MEDIA:
        raise DataflowError('CORRUPT_ARTIFACT', 'Terminal state requires its original typed work manifest')
    def decode(raw, *, bounds):
        return validate_work_shape(decode_metadata(raw, bounds), bounds=bounds)
    value = _read_value(reference, store=store, bounds=bounds, decoder=decode,
        workspace=workspace, maximum=bounds.max_control_bytes)
    unit, origin = manifest['candidate']['unit'], manifest['candidate']['origin']
    if (unit['scope_kind'] == 'source' or value['work_id'] != origin['work_id']
            or value['action_id'] != unit['action_id'] or value['partition_id'] != unit['partition_id']
            or (unit['scope_kind'] == 'chunk') != (value['chunk'] is not None)):
        raise DataflowError('FENCED', 'Terminal state changed its original candidate work')
    return value


def validate_saved_operator_runtime_transition(previous, current, *, store, bounds, workspace=None):
    """Read original immutable runner states outside the confirmation transaction."""
    runtime = _runtime(current, store=store, bounds=bounds, workspace=workspace)
    _validate_runtime_transition(previous, current, runtime, store=store, bounds=bounds, workspace=workspace)
    del runtime
    terminal = _terminal(current, store=store, bounds=bounds, workspace=workspace)
    _validate_terminal_transition(previous, terminal, store=store, bounds=bounds, workspace=workspace)


def _validate_runtime_transition(previous, current, new, *, store, bounds, workspace):
    from ..contracts.operator_runtime import validate_operator_runtime_head
    with _hold(workspace, new):
        old = None if previous is None else _runtime(previous, store=store, bounds=bounds, workspace=workspace)
    if previous is not None and (old is None) != (new is None):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Operator runtime protocol changed between local versions')
    if new is not None:
        validate_operator_runtime_head(new, current, bounds=bounds, previous=old)


def _validate_terminal_transition(previous, new_terminal, *, store, bounds, workspace):
    with _hold(workspace, new_terminal):
        old_terminal = None if previous is None else _terminal(previous, store=store, bounds=bounds, workspace=workspace)
    if previous is not None and (old_terminal is None) != (new_terminal is None):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Terminal state adapter changed between local versions')
    if old_terminal is not None:
        from ..outputs.ranges import verify_prefix
        if any(old_terminal[name] != new_terminal[name] for name in
               ('sink_id', 'work_id', 'stage_id', 'partition_id', 'chunk')):
            raise DataflowError('FENCED', 'Terminal continuation changed its original output identity')
        if old_terminal['rows'] and any(old_terminal[name] != new_terminal[name]
                for name in ('columns', 'schema_ref', 'non_mapping_values')):
            raise DataflowError('CORRUPT_ARTIFACT', 'Terminal continuation changed its confirmed output format')
        parts = {part['partition_id']: part for part in new_terminal['partitions']}
        for before in old_terminal['partitions']:
            after = parts.get(before['partition_id'])
            if after is None or before['block_partition'] != after['block_partition']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Terminal continuation dropped its confirmed block layout')
            with _hold(workspace, (old_terminal, new_terminal)):
                verify_prefix(before, after, store=store, bounds=bounds, schema_ref=new_terminal['schema_ref'])
