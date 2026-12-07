"""Pure semantic roots of original output declarations, preparations and receipts.

Only named protocol slots carry material authority. A URI, custom sink metadata
or a dictionary that resembles ArtifactRef is never traversed recursively.
Native Lance/file/object/model paths stay in their original physical ledgers.
"""
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.record_codec import _json_shape
from demiflow.execution.contracts.write_material import MATERIAL_SCHEMA, material_reference


def write_material_roots(*, declaration, prepared, receipt, bounds):
    """Return bounded typed material roots for one original sink participant.

    ``prepared`` is prepared.sinks[sink_id]; ``receipt`` is that participant's
    original receipt or None. The caller selects the actual action/commit scope
    declaration; this function neither grants commit authority nor performs IO.
    """
    roots, seen = [], set()
    for value in (declaration, prepared, receipt):
        if value is not None:
            _json_shape(value, bounds.max_state_bytes)

    def ref(value):
        if type(value) is ArtifactRef:
            item = value
        elif isinstance(value, Mapping) and set(value) == {'store_id', 'key', 'digest', 'size_bytes', 'media_type'}:
            item = ArtifactRef(**value)
        else:
            raise UnprovenGC('Write material slot has no original closed ArtifactRef')
        if item not in seen:
            if len(roots) >= bounds.max_nodes:
                raise UnprovenGC('Write material roots exceed the original bounded control window')
            roots.append(item)
            seen.add(item)

    def reference(value):
        if value is None:
            return
        if isinstance(value, Mapping) and value.get('schema') == MATERIAL_SCHEMA:
            ref(material_reference(value))
        elif isinstance(value, Mapping) and set(value) == {'uri', 'version'}:
            # Lance reference: immutable external table metadata, not store IO.
            if type(value['uri']) is not str or type(value['version']) is not int or value['version'] < 1:
                raise UnprovenGC('Write table reference has invalid original version')
        else:
            raise UnprovenGC('Unknown original write reference grammar')

    def scope(value):
        if not isinstance(value, Mapping):
            return
        if value.get('schema') == 'demiflow.stream_lance.v3':
            # Original producer: stream_lance.py@53b7c32f. Retired execution
            # stays retired; its confirmed input edge is still a material root.
            if set(value) != {'schema', 'node_id', 'request', 'request_key', 'fresh',
                              'spec', 'schema_identity', 'reference'}:
                raise UnprovenGC('Historical stream scope has unknown fields')
            request = value['request']
            if (not isinstance(request, Mapping) or set(request) != {'schema', 'invocation',
                    'ordinal', 'partition', 'records', 'selected', 'batch', 'finish'}
                    or request['schema'] != value['schema'] or type(request['finish']) is not bool
                    or type(request['ordinal']) is not int or request['ordinal'] < 0
                    or type(request['records']) not in (list, tuple)
                    or len(request['records']) > bounds.max_output_rows
                    or any(type(item) is not str for item in request['records'])):
                raise UnprovenGC('Historical stream scope lost its original fixed membership')
            selected, fresh = request['selected'], value['fresh']
            if any(type(indices) not in (list, tuple)
                   or any(type(i) is not int or not 0 <= i < len(request['records']) for i in indices)
                   or list(indices) != sorted(set(indices)) for indices in (selected, fresh)):
                raise UnprovenGC('Historical stream selection has invalid original indices')
            if not set(fresh) <= set(selected) or request['finish'] and request['records']:
                raise UnprovenGC('Historical stream selection changed its original members')
            original = ArtifactRef(**request['batch'])
            if (original.media_type != 'application/x-demiflow-stream-lance-batch'
                    or original.size_bytes > bounds.max_batch_bytes):
                raise UnprovenGC('Historical stream batch has an unknown original media or bound')
            ref(request['batch'])
            reference(value['reference'])
            return
        if value.get('schema') != 'demiflow.write.v1':
            return
        request = value.get('request')
        if not isinstance(request, Mapping) or request.get('schema') != 'demiflow.write.v1':
            raise UnprovenGC('Write scope has no original closed request')
        if request.get('scope') == 'whole':
            ref(request['manifest'])
        elif request.get('scope') == 'batch':
            batch = value.get('batch')
            if (not isinstance(batch, Mapping) or batch.get('schema') not in
                    {'demiflow.write-batch.v1', 'demiflow.write-batch.v2', 'demiflow.write-batch.v3'}):
                raise UnprovenGC('Write batch scope has no original fixed input')
            if batch.get('data_ref') is not None:
                ref(batch['data_ref'])
            if batch['schema'] == 'demiflow.write-batch.v3':
                from .write_selection_replay import STATE_MEDIA
                state = ArtifactRef(**batch['selection_state'])
                if state.media_type != STATE_MEDIA or state.size_bytes > bounds.max_state_bytes:
                    raise UnprovenGC('Write selection state escaped its original material format')
                ref(state)
            reference(value.get('reference'))
        else:
            raise UnprovenGC('Unknown original write scope')
        # request.manifest in batch scope is opaque command evidence. Its
        # authenticated data_ref above is the actual material edge; the journal
        # preserves command bytes under its original evidence-root role.

    def preparation(value, depth=0):
        if value is None:
            return
        if not isinstance(value, Mapping) or depth > bounds.max_depth:
            raise UnprovenGC('Unknown original sink preparation grammar')
        keys, schema = set(value), value.get('schema')
        if {'ref', 'sink_id', 'rows', 'bytes', 'manifest'} <= keys and keys <= {
                'ref', 'sink_id', 'rows', 'bytes', 'manifest', 'native'}:
            from .manifests import COMBINED_SCHEMA, validate_combined_manifest
            manifest = value['manifest']
            if manifest.get('schema') == COMBINED_SCHEMA:
                validate_combined_manifest(manifest, action_id=manifest['action_id'],
                    sink_id=value['sink_id'], bounds=bounds)
            elif manifest.get('schema') != 'demiflow.dataflow_sink_manifest.v3':
                raise UnprovenGC('Unknown original output manifest')
            ref(value['ref'])
            preparation(value.get('native'), depth + 1)
        elif keys == {'native', 'reference', 'request_key', 'no_effect'}:
            preparation(value['native'], depth + 1)
            reference(value['reference'])
        elif (keys == {'native', 'reference', 'request_key'}
              and declaration.get('schema') == 'demiflow.stream_lance.v3'):
            if any(value[key] != declaration[key] for key in ('reference', 'request_key')):
                raise UnprovenGC('Historical preparation differs from its original scope')
            preparation(value['native'], depth + 1)
            reference(value['reference'])
        elif {'rows', 'objects'} <= keys and keys <= {'rows', 'objects', 'additional_objects',
                                                     'schema', 'parent_action_id', 'scope_id'}:
            preparation(value['rows'], depth + 1)
            preparation(value['objects'], depth + 1)
            for item in value.get('additional_objects', {}).values():
                preparation(item, depth + 1)
        elif schema == 'demiflow.document-publication.v1':
            if keys != {'schema', 'run_id', 'action_id', 'commit_id', 'sink_id', 'rows',
                        'target', 'scope', 'prepared_ref'}:
                raise UnprovenGC('Document preparation has unknown fields')
            ref(value['prepared_ref'])
            scope(value['scope'])
        elif schema == 'demiflow.callback-write.v1':
            if keys != {'schema', 'run_id', 'action_id', 'commit_id', 'sink_id', 'target', 'scope'}:
                raise UnprovenGC('Callback preparation has unknown fields')
            scope(value['scope'])
        elif schema == 'demiflow.empty-write-selection.v1':
            if keys != {'schema', 'declaration', 'commit_id', 'sink_id'}:
                raise UnprovenGC('Empty selection preparation has unknown fields')
            scope(value['declaration'])
        elif 'publication' in value and 'rows' in value:
            # Original historical native terminal wrapper.
            ref(value['publication'])
        elif ({'path', 'bytes', 'sha256', 'rows', 'schema_hash', 'base_version'} <= keys
                and keys <= {'path', 'bytes', 'sha256', 'rows', 'schema_hash', 'base_version',
                    'inferred_schema', 'schema_merge', 'input_schema_hash', 'target_rows_after', 'effect'}):
            pass  # Lance IPC/sidecars: original run-owned physical artifact paths.
        elif keys == {'path', 'bytes', 'sha256', 'rows', 'inode', 'device', 'target', 'baseline'}:
            pass  # File sink owned inode, not an ArtifactRef.
        elif keys == {'blocks', 'rows'}:
            pass  # Historical native block paths remain in their original ledger.
        elif value.get('format') == 1 and keys == {'format', 'logical_root', 'root',
                'max_object_bytes', 'max_objects', 'objects', 'image_requests'}:
            pass  # Original object namespace, never an inferred store ref.
        elif keys == {'instance', 'fit_key', 'request_key', 'manifest'}:
            pass  # ProjectObject and TrainingIndex retain model ownership.
        else:
            raise UnprovenGC('Sink preparation requires a registered output material grammar')

    def output(value, depth=0):
        if value is None:
            return
        if not isinstance(value, Mapping) or depth > bounds.max_depth:
            raise UnprovenGC('Unknown original write receipt grammar')
        if set(value) != {'commit_id', 'sink_id', 'status', 'data'} or value['status'] != 'committed':
            raise UnprovenGC('Write root needs its original closed committed receipt')
        output_body(value['data'], depth)

    def output_body(body, depth):
        if depth > bounds.max_depth or not isinstance(body, Mapping):
            raise UnprovenGC('Write receipt body is not a control document')
        if set(body) in ({'ref', 'rows', 'bytes'}, {'ref', 'rows', 'bytes', 'native_receipt'}):
            ref(body['ref'])
            output(body.get('native_receipt'), depth + 1)
        elif body.get('schema') == MATERIAL_SCHEMA:
            ref(material_reference(body))
        elif set(body) == {'native', 'reference', 'request_key', 'no_effect'}:
            output(body['native'], depth + 1)
            reference(body['reference'])
        elif (set(body) == {'native', 'reference', 'request_key'}
              and declaration.get('schema') == 'demiflow.stream_lance.v3'):
            if body['request_key'] != declaration['request_key']:
                raise UnprovenGC('Historical receipt differs from its original request')
            reference(body['reference'])
            if body['native'] is not None:
                from demiflow.lance.model import LanceWriteReceipt
                LanceWriteReceipt.from_dict(body['native'])
        elif 'rows' in body and 'objects' in body:
            output_body(body['rows'], depth + 1)
        # All other native receipts are target facts. Their arbitrary metadata
        # cannot promote dataflow-store roots; prepared and scope carry those.

    scope(declaration)
    opaque_target = (declaration.get('schema') == 'demiflow.write.v1'
                     and declaration.get('target_kind') == 'datasink'
                     and declaration.get('request', {}).get('scope') == 'whole')
    # The authenticated output-owner declaration identifies custom metadata.
    # It is bounded above, but cannot name store roots even when its shape
    # resembles a native preparation or receipt. The original input manifest
    # remains a typed root. Unknown historical preparations stay unresolved.
    if not opaque_target:
        preparation(prepared)
        output(receipt)
    return tuple(roots)
