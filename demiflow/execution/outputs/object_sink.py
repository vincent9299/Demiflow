"""Run-owned objects using the existing Datasink/RunJournal commit protocol.

This adapter stages binary artifacts, not model requests/results. It has no
HTTP, image execution, scheduling or recovery engine. The first slice owns
    only this run's namespace under a stable logical object destination.
"""

from demiflow.execution.contracts.dataflow_errors import DataflowError
import json
from pathlib import Path
import threading

from demiflow.data.datasink import Datasink
from demiflow.objects import LocalObjectStore
from demiflow.execution.outputs.block_sink import BlockSink
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, UnresolvedCommit, document, identifier, identity
from demiflow.execution.storage.state_artifacts import atomic_bytes
from demiflow.execution.storage.object_resources import object_name, stage_object, verify_object


def fault_point(name, commit_id):
    """Internal test seam, never a caller-selected recovery mode."""


class ObjectSink(Datasink):
    """One action's immutable blobs; bytes and metadata have separate quotas."""
    def __init__(self, action, *, logical_root=None, sink_id='objects', max_object_bytes=32*1024**2, max_objects=128,
                 object_action_id=None, effect_watermark=None):
        self.action, self.run = action, action.context
        if effect_watermark is not None and not callable(effect_watermark):
            raise RecoveryContractError('Object effect watermark must be a bound reader')
        self._effect_watermark = effect_watermark
        self.sink_id = identifier(sink_id)
        if type(max_object_bytes) is not int or not 1 <= max_object_bytes <= 64*1024**2:
            raise RecoveryContractError('Object byte ceiling must be 1..64 MiB')
        if type(max_objects) is not int or not 1 <= max_objects <= 1024:
            raise RecoveryContractError('Object manifest count exceeds ceiling')
        self.maximum, self.count = max_object_bytes, max_objects
        from demiflow.execution.storage.object_resources import namespace_record
        self.resource=namespace_record(self.run,logical_root or self.run.directory/'objects')
        owner = object_action_id or action.action_id
        if owner not in {action.action_id, action.action_id + '-stream'}:
            raise RecoveryContractError('Object owner must be the action or its native stream child')
        # The action under whose directory this root physically lives.
        self.owner_action_id = owner
        self.root=Path(self.resource['physical_root'])/owner/sink_id
        self.store = LocalObjectStore(self.root)
        if self.store.directory != self.root:
            raise RecoveryContractError('Object write root must not use relocation or symlinks')
        self.objects = {}
        self.manifest = None
        self._objects_lock=threading.RLock()
        from collections import OrderedDict
        self._synced_directories = OrderedDict()

    def recovery_identity(self):
        return dict(format=1, logical_root=self.resource['logical_root'], root=object_name(self.resource, self.root),
                    max_object_bytes=self.maximum, max_objects=self.count)


    def write(self, blocks, context):
        raise RecoveryContractError('Objects require the native commit protocol')

    def stage(self, raw, *, admitted=False):
        reference, fact = stage_object(self.run, raw, root=self.root, resource=self.resource,
            store=self.store, maximum=self.maximum, synced=self._synced_directories, admitted=admitted)
        self._record_object(fact['sha256'], fact)
        return reference.to_dict()

    def stage_material(self, raw, *, store, bounds):
        """Return original business reference and its typed material dependency.

        The new body is registered as run-owned content through the storage
        module's engine-owned binding, with this sink's own namespace, the
        fact its staging registered and the original ObjectRef; no root is
        guessed from a business URI. The reply keeps its ``value`` /
        ``material_ref`` shape. A registration that does not confirm raises:
        the paid result and its storage charge stay, nothing is re-requested.
        """
        from demiflow.execution.contracts.dataflow_codec import encode_record_material_reference
        from demiflow.execution.storage.owned_content import bind_engine_owned_content
        reference, fact = stage_object(self.run, raw, root=self.root, resource=self.resource,
            store=self.store, maximum=self.maximum, synced=self._synced_directories, admitted=True)
        self._record_object(fact['sha256'], fact)
        # The registration is bound to the original sealed dataflow action,
        # also when the root physically lives under its native stream child.
        material = bind_engine_owned_content(self.run, store, action_id=self.action.action_id,
            resource=self.resource, content_store=self.store, object_ref=reference, fact=fact, bounds=bounds)
        return {'value': reference.to_dict(), 'material_ref': encode_record_material_reference(material)}

    def reference_name(self, path, sha, *, register=False):
        """Verify an owned output reference and optionally adopt its receipt."""
        if path != self.root / sha[:2] / sha:
            return None
        fact = dict(path=object_name(self.resource, path), bytes=path.stat().st_size, sha256=sha)
        verify_object(fact, root=self.root, resource=self.resource, store=self.store, maximum=self.maximum)
        if register:
            self._record_object(sha, fact)
        return fact['path']

    def _record_object(self, sha, fact):
        with self._objects_lock:
            if sha not in self.objects and len(self.objects) >= min(self.count, 256):
                self._flush_page()
            self.objects[sha] = fact

    def adopt(self, prepared):
        """Carry durable child references into the final publication receipt."""
        self._validate(prepared)
        from demiflow.execution.storage.artifact_manifest import entries
        for fact in entries(self.run, prepared['objects']):
            self._record_object(fact['sha256'], fact)


    def _validate(self, prepared):
        from demiflow.execution.storage.object_resources import inspect_namespace
        inspect_namespace(self.resource)
        required = {'format', 'logical_root', 'root', 'max_object_bytes', 'max_objects', 'objects','image_requests'}
        if type(prepared) is not dict or set(prepared) != required:
            raise RecoveryContractError('Invalid prepared object set')
        if {k: v for k, v in prepared.items() if k not in {'objects','image_requests'}} != self.recovery_identity():
            raise RecoveryContractError('Prepared object policy differs')
        if type(prepared['image_requests']) is not int or not 0<=prepared['image_requests']<=self.run.limits['max_requests']:
            raise RecoveryContractError('Invalid external request watermark')
        values = prepared['objects']
        if type(values) is list and len(values) > self.count:
            raise RecoveryContractError('Prepared object count exceeds ceiling')
        document(prepared)
        from demiflow.execution.storage.artifact_manifest import manifest_pages
        pages = [(None, values)] if type(values) is list else manifest_pages(self.run.directory, values,
            maximum=self.run.limits['max_artifacts'])
        for _, page in pages:
            if len(page) > self.count:
                raise RecoveryContractError('Prepared object page exceeds ceiling')
            hashes = []
            for fact in page:
                verify_object(fact, root=self.root, resource=self.resource, store=self.store, maximum=self.maximum)
                hashes.append(fact['sha256'])
            if hashes != sorted(set(hashes)):
                raise RecoveryContractError('Object manifest identity is not canonical')

    def _flush_page(self):
        from demiflow.execution.storage.artifact_manifest import ArtifactManifest
        if self.manifest is None:
            self.manifest = ArtifactManifest(self.run,
                self.run.directory / 'materializations' / self.action.action_id / (self.sink_id + '-index'))
        if self.objects:
            self.manifest.append([self.objects[k] for k in sorted(self.objects)])
            self.objects = {}

    def _descriptor(self):
        if self.manifest is None:
            return [self.objects[k] for k in sorted(self.objects)]
        self._flush_page()
        return self.manifest.seal()

    def _marker(self, context):
        return self.root / '.receipts' / (identifier(context.commit_id) + '.json')

    def prepare(self, blocks, context):
        self.run.object_namespace(self.resource['logical_root'])
        if blocks is not None:
            for raw in blocks:
                self.stage(raw)
        with self._objects_lock:
            prepared = {**self.recovery_identity(), 'objects': self._descriptor(),
                        'image_requests':getattr(self, 'image_requests', None)}
            if prepared['image_requests'] is None:
                prepared['image_requests'] = self._effect_watermark() if self._effect_watermark is not None else 0
            # Seal transfers this generation. Later producers append to fresh
            # pages; reset of this receipt cannot erase their equal-hash rows.
            self.objects, self.manifest = {}, None
        self._validate(prepared)
        self.run.reserve('object_metadata_bytes', len(document(prepared)),
            reservation_id=identity({'commit': context.commit_id, 'sink': self.sink_id}),
            ceiling=self.run.limits['max_control_bytes'])
        self.run.allocate_artifact(self._marker(context), commit_id=context.commit_id)
        return prepared

    def inspect(self, prepared, context):
        self._validate(prepared)
        marker = self._marker(context)
        try:
            if any(p.is_symlink() for p in (marker, *marker.parents)):
                raise UnresolvedCommit('Object receipt path contains a symlink')
            with marker.open('rb') as stream:
                raw = stream.read(1024**2+1)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise UnresolvedCommit('Object receipt is inaccessible') from exc
        if len(raw) > 1024**2:
            raise UnresolvedCommit('Object receipt exceeds metadata ceiling')
        expected = dict(commit_id=context.commit_id, sink_id=self.sink_id, status='committed', data=prepared)
        try:
            value = json.loads(raw)
        except ValueError as exc:
            raise UnresolvedCommit('Object receipt is corrupt') from exc
        if value != expected:
            raise UnresolvedCommit('Object receipt identity differs')
        return value

    def commit(self, prepared, context):
        existing = self.inspect(prepared, context)
        if existing is not None:
            return existing
        receipt = dict(commit_id=context.commit_id, sink_id=self.sink_id, status='committed', data=prepared)
        raw = document(receipt)
        self.run.allocate_artifact(self._marker(context), commit_id=context.commit_id, size=len(raw))
        atomic_bytes(self._marker(context), raw)
        from demiflow.execution.storage.object_resources import sync_directories
        sync_directories(self.resource,self._marker(context).parent, synced=self._synced_directories)
        return receipt

    def abort(self, prepared, context):
        # Execution cleanup is intentionally centralized. Only after all started
        # I/O has drained can RunContext.clean_orphans reclaim registered files;
        # prepared/committed references protect shared hashes within this run.
        self._validate(prepared)

    def detach(self):
        from copy import copy
        with self._objects_lock:
            sealed = copy(self)
            sealed._objects_lock = threading.RLock()
            sealed.image_requests = self._effect_watermark() if self._effect_watermark is not None else 0
            self.objects = {}
            self.manifest = None
            return sealed

    def reset(self,prepared=None):
        with self._objects_lock:
            if prepared is None:
                self.objects={}
                self.manifest=None


class ObjectRowsSink(Datasink):
    """A single native participant: objects publish before their row references."""
    def __init__(self, action, *, object_specs=None, rows_sink=None, input_factory=None,
                 object_action_id=None, effect_watermark=None, **object_limits):
        self._write_scope = None
        self._object_blocks = None
        self.rows = rows_sink or BlockSink(action,'rows')
        self.sink_id=getattr(rows_sink,'sink_id','output')
        self.input_factory=input_factory
        object_action_id = object_action_id or (action.action_id + '-stream' if input_factory is not None else None)
        self.object_sinks={}
        if object_specs:
            for index,(root,maximum) in enumerate(sorted(object_specs.items())):
                self.object_sinks[root]=ObjectSink(action,logical_root=root,max_object_bytes=maximum,
                    max_objects=1024,sink_id='objects' if index==0 else 'objects-'+str(index),
                    object_action_id=object_action_id, effect_watermark=effect_watermark)
            self.objects=next(iter(self.object_sinks.values()))
        else:
            self.objects=ObjectSink(action,object_action_id=object_action_id,
                                    effect_watermark=effect_watermark,**object_limits)
            self.object_sinks[self.objects.resource['logical_root']]=self.objects

    @classmethod
    def for_inspection(cls, action, rows_sink, prepared):
        """Rebuild only native inspection participants from bounded run facts.

        Forge observes the same objects/rows receipt as the driver. It neither
        claims a namespace nor prepares/publishes artifacts during projection.
        Every object location must already belong to this run's registry.
        """
        if type(prepared) is not dict or set(prepared)-{'additional_objects'}!={'rows','objects'}:
            raise RecoveryContractError('Invalid object/rows preparation')
        document(prepared)
        more=prepared.get('additional_objects',{})
        if type(more) is not dict or len(more)>63 or any(type(k) is not str for k in more):
            raise RecoveryContractError('Invalid bounded object resource set')
        parts=[prepared['objects']]+[more[k] for k in sorted(more)]
        registered={r['logical_root']:r for r in action.context.journal.object_roots()}
        from demiflow.execution.storage.object_resources import namespace_record
        names=[]
        owners=[]
        for index,part in enumerate(parts):
            if type(part) is not dict or type(part.get('logical_root')) is not str:
                raise RecoveryContractError('Invalid prepared object resource')
            name=part['logical_root'];names.append(name)
            if index and name!=sorted(more)[index-1]:
                raise RecoveryContractError('Additional object resource identity differs')
            record=namespace_record(action.context,name)
            if name!=record['logical_root'] or registered.get(name)!=record:
                raise UnresolvedCommit('Object inspection requires its registered run namespace')
            root_parts = Path(part.get('root', '')).parts
            if len(root_parts) != 4 or root_parts[2] not in {action.action_id, action.action_id + '-stream'}:
                raise UnresolvedCommit('Prepared objects have an unrelated action owner')
            owner = root_parts[2]
            if owner != action.action_id:
                child = action.context.journal.execution_action(owner)
                if child is None or child['declaration'].get('parent') != action.semantic_id:
                    raise UnresolvedCommit('Prepared objects have no bound native stream child')
            owners.append(owner)
        if names!=sorted(set(names)):
            raise RecoveryContractError('Object resource order or identity differs')
        def limits(part):
            return dict(logical_root=part['logical_root'],max_object_bytes=part.get('max_object_bytes'),
                        max_objects=part.get('max_objects'))
        sink=cls(action,rows_sink=rows_sink,object_action_id=owners[0],**limits(parts[0]))
        for index,part in enumerate(parts[1:],1):
            sink.object_sinks[part['logical_root']]=ObjectSink(action,sink_id='objects-'+str(index),object_action_id=owners[index],**limits(part))
        return sink

    def append(self,row):
        return self.rows.append(row)

    def reset(self,prepared=None):
        self.rows.reset()
        for key,store in self.object_sinks.items():
            part=(prepared['objects'] if store is self.objects else prepared['additional_objects'][key]) if prepared else None
            store.reset(part)

    def recovery_identity(self):
        return dict(format=1, objects=self.objects.recovery_identity(), rows='native-blocks')

    def write(self, blocks, context):
        raise RecoveryContractError('Object rows require the native commit protocol')

    def with_checkpoint_store(self, store):
        """Keep external object publication unchanged while borrowing row candidate storage."""
        from copy import copy
        view = copy(self)
        view.rows = self.rows.with_checkpoint_store(store)
        return view

    def prepare(self, blocks, context):
        # Row production may stage real objects; both descriptors become durable
        # in one existing prepared record before either publication receipt.
        if self._object_blocks is not None:
            self._collect_write_objects()
        if self.input_factory is not None:blocks=self.input_factory(context)
        rows = self.rows.prepare(blocks, context)
        objects = self.objects.prepare(None, context)
        prepared=dict(rows=rows,objects=objects)
        more={key:store.prepare(None,context) for key,store in self.object_sinks.items() if store is not self.objects}
        if more:prepared['additional_objects']=more
        if self._write_scope is not None:
            prepared.update(schema=_OBJECT_WRITE_SCHEMA,
                            parent_action_id=self._write_scope[0], scope_id=self._write_scope[1])
        return prepared

    def _object_parts(self, prepared, context):
        if type(prepared) is not dict or set(prepared)-{'additional_objects'} != {'rows', 'objects'}:
            raise RecoveryContractError('Invalid object/rows preparation')
        objects = self.objects.inspect(prepared['objects'], context)
        expected={key:store for key,store in self.object_sinks.items() if store is not self.objects}
        if set(prepared.get('additional_objects',{}))!=set(expected):
            raise RecoveryContractError('Object resource set changed')
        more={key:store.inspect(prepared['additional_objects'][key],context) for key,store in expected.items()}
        return objects, more

    def _parts(self, prepared, context):
        objects, more = self._object_parts(prepared, context)
        rows = self.rows.inspect(prepared['rows'], context)
        if (rows is not None and (objects is None or any(v is None for v in more.values()))
                and not (self._write_scope is not None and self._write_no_effect)):
            raise UnresolvedCommit('Rows exist without their object publication receipt')
        return objects, rows,more

    def _receipt(self, objects, rows, context, more):
        if self._write_scope is not None:
            return rows
        data=dict(objects=objects['data'],rows=rows['data'])
        if more:data['additional_objects']={k:v['data'] for k,v in more.items()}
        return dict(commit_id=context.commit_id,sink_id=self.sink_id,status='committed',data=data)

    def inspect(self, prepared, context):
        prepared = self.write_preparation(prepared, context)
        objects, rows,more = self._parts(prepared, context)
        return self._receipt(objects,rows,context,more) if objects is not None and rows is not None and all(v is not None for v in more.values()) else None

    def commit(self, prepared, context):
        prepared = self.write_preparation(prepared, context)
        from .sinks import publication_has_no_lookup
        no_lookup = self._write_scope is not None and publication_has_no_lookup(self.rows, prepared['rows'])
        if no_lookup:
            objects, more = self._object_parts(prepared, context)
            rows = None  # Only the original coordinator's first dispatch can call commit.
        else:
            objects, rows,more = self._parts(prepared, context)
        if objects is None:
            objects = self.objects.commit(prepared['objects'], context)
        if self.objects.inspect(prepared['objects'], context) != objects:
            raise UnresolvedCommit('Object publication returned without inspect evidence')
        for key,receipt in more.items():
            store=self.object_sinks[key]
            if receipt is None:receipt=store.commit(prepared['additional_objects'][key],context)
            if store.inspect(prepared['additional_objects'][key],context)!=receipt:
                raise UnresolvedCommit('Object publication returned without inspect evidence')
            more[key]=receipt
        fault_point('objects_committed_before_rows', context.commit_id)
        if rows is None:
            rows = self.rows.commit(prepared['rows'], context)
        fault_point('rows_committed_before_return', context.commit_id)
        return self._receipt(objects,rows,context,more)

    def abort(self, prepared, context):
        prepared = self.write_preparation(prepared, context)
        self.objects.abort(prepared['objects'], context)

    def write_preparation(self, prepared, context=None):
        """Validate the exact original child binding before unwrapping its rows."""
        if self._write_scope is None:
            if is_object_write_preparation(prepared):
                raise RecoveryContractError('Object envelope requires its bound write scope')
            return prepared
        if (not is_object_write_preparation(prepared)
                or (prepared['parent_action_id'], prepared['scope_id']) != self._write_scope
                or context is not None and context.action_id != self._write_scope[1]):
            raise RecoveryContractError('Object publication differs from its original write scope')
        _check_write_scope(self._write_parent, self._write_action)
        body = {key: prepared[key] for key in ('objects', 'rows', 'additional_objects') if key in prepared}
        self.objects._validate(body['objects'])
        more = body.get('additional_objects', {})
        expected = {root: store for root, store in self.object_sinks.items() if store is not self.objects}
        if type(more) is not dict or set(more) != set(expected):
            raise RecoveryContractError('Object resource set changed')
        for root, store in expected.items():
            store._validate(more[root])
        return body

    def inspect_recorded(self, prepared, context, receipt):
        """Object evidence remains independently verifiable beside a callback ACK."""
        from .sinks import inspect_recorded_publication
        body = self.write_preparation(prepared, context)
        objects, more = self._object_parts(body, context)
        if objects is None or any(value is None for value in more.values()):
            raise UnresolvedCommit('Recorded rows lack their original object publication receipt')
        return inspect_recorded_publication(self.rows, body['rows'], context, receipt)

    def close(self):
        close = getattr(self.rows, 'close', None)
        if close is not None:
            close()

    def _collect_write_objects(self):
        from dataclasses import replace
        from demiflow.execution.contracts.record_codec import metadata_bytes, admit_workspace
        # Reserve collection, bounded tree traversal, one object verification
        # buffer and one original artifact-page serialization before input read.
        reserved = 512 * 1024 + 2 * metadata_bytes(
            {root: store.recovery_identity() for root, store in self.object_sinks.items()})
        bounds = self._object_bounds
        admit_workspace(reserved + 1024, bounds, resident_bytes=bounds.max_resident_bytes)
        scan_bounds = replace(bounds, max_resident_bytes=bounds.max_resident_bytes - reserved)
        stream = self._object_blocks(scan_bounds)
        queued = 0
        try:
            for block in stream:
                self.objects.run.check_stop()
                for reference in _block_object_references(block, scan_bounds):
                    if self._collect_reference(reference):
                        queued += 1
                    # Bound all roots together, not 256 retained facts per root.
                    if queued >= 128:
                        for store in self.object_sinks.values():
                            if store.objects:
                                store._flush_page()
                        queued = 0
        finally:
            close = getattr(stream, 'close', None)
            if close is not None:
                close()

    def _collect_reference(self, value):
        from demiflow.objects import ObjectRef, _local_path
        from urllib.parse import urlsplit
        try:
            reference = ObjectRef(**value)
        except (TypeError, ValueError) as exc:
            raise RecoveryContractError('Invalid original object reference') from exc
        if urlsplit(reference.uri).scheme != 'file':
            return False
        path = _local_path(reference.uri)
        for store in self.object_sinks.values():
            if not path.is_relative_to(store.root):
                continue
            if store.resource not in store.run.journal.object_roots():
                raise RecoveryContractError('Object reference lacks its registered run namespace')
            expected = store.root / reference.sha256[:2] / reference.sha256
            if path != expected:
                raise RecoveryContractError('Object reference differs from its original root')
            name = object_name(store.resource, path)
            from demiflow.execution.journal.artifact_facts import artifact_registration
            with artifact_registration(store.run.journal, name) as size:
                if size is None:
                    raise RecoveryContractError('Object reference lacks original artifact ownership')
            fact = dict(path=name, bytes=size, sha256=reference.sha256)
            verify_object(fact, root=store.root, resource=store.resource, store=store.store, maximum=store.maximum)
            store._record_object(reference.sha256, fact)
            return True
        return False  # External references do not acquire this parent's authority.


_OBJECT_WRITE_SCHEMA = 'demiflow.object-write.v1'


def is_object_write_preparation(prepared):
    return (type(prepared) is dict and prepared.get('schema') == _OBJECT_WRITE_SCHEMA
            and set(prepared) - {'additional_objects'} ==
            {'schema', 'parent_action_id', 'scope_id', 'objects', 'rows'})


def _check_write_scope(parent, scope):
    from demiflow.execution.journal.dataflow_stage_facts import stream_scope
    if scope.context is not parent.context or scope.action_id == parent.action_id:
        raise RecoveryContractError('Objects require the original parent write scope')
    recorded = stream_scope(parent.context.journal, parent.action_id, scope.action_id)
    # bind_commit_scope persists this canonical document. In-memory previous
    # batch links can be tuples; its JSON representation is the original fact.
    if recorded is None or document(recorded, 65536) != document(scope.declaration, 65536):
        raise RecoveryContractError('Objects require the original parent write scope')


def object_rows_for_write_scope(parent, scope, rows_sink, *, blocks_factory=None,
                                bounds=None, prepared=None, status=None):
    """Reuse original object ownership inside one native write commit.

    Historical ACKs keep their exact native shape. A prepared object envelope
    reconstructs only its original participants; live bindings cannot repair it.
    """
    _check_write_scope(parent, scope)
    if prepared is not None:
        if is_object_write_preparation(prepared):
            if (prepared['parent_action_id'], prepared['scope_id']) != (parent.action_id, scope.action_id):
                raise RecoveryContractError('Prepared objects have another write scope')
            body = {key: prepared[key] for key in ('objects', 'rows', 'additional_objects') if key in prepared}
            sink = ObjectRowsSink.for_inspection(parent, rows_sink, body)
        else:
            if type(prepared) is dict and prepared.get('schema') == _OBJECT_WRITE_SCHEMA:
                raise RecoveryContractError('Invalid object write preparation')
            if status != 'acked' and getattr(parent, 'object_sinks', None):
                raise UnresolvedCommit('Unconfirmed original write lacks prepared object evidence')
            return rows_sink
    else:
        stores = getattr(parent, 'object_sinks', {})
        if not stores:
            return rows_sink
        if status is not None:
            raise UnresolvedCommit('Unconfirmed original write lacks prepared object evidence')
        if (not callable(blocks_factory) or bounds is None or len(stores) > 64
                or any(type(store) is not ObjectSink for store in stores.values())):
            raise RecoveryContractError('Object write requires its bounded original input and stores')
        specs = {root: store.maximum for root, store in stores.items()}
        first = next(iter(stores.values()))
        sink = ObjectRowsSink(parent, object_specs=specs, rows_sink=rows_sink,
                              object_action_id=first.root.parent.name)
        registered = {entry['logical_root']: entry for entry in parent.context.journal.object_roots()}
        for root, store in sink.object_sinks.items():
            original = stores[root]
            if (store.root != original.root or store.resource != original.resource
                    or root in registered and registered[root] != store.resource):
                raise RecoveryContractError('Object write changed its original registered root')
            store._effect_watermark = original._effect_watermark
        sink._object_blocks, sink._object_bounds = blocks_factory, bounds
    sink._write_scope = parent.action_id, scope.action_id
    sink._write_parent, sink._write_action = parent, scope
    # Original no-effect adapters can inspect their receipt before commit;
    # that receipt is not evidence that this scope published target rows.
    from .write_projection import NoEffectSink
    from .lance_sink import _BatchSink
    from .material_batches import MaterialBatchSink
    sink._write_no_effect = (type(rows_sink) is NoEffectSink
        or type(rows_sink) in (_BatchSink, MaterialBatchSink) and rows_sink.native is None)
    return sink


def inspect_write_preparation(action, rows_sink, prepared, context, *, parent_action_id):
    """Inspect the original write scope, including its run-owned objects.

    The parent comes from the caller's fixed target grant and its original action
    fact, never from a new binding or the untrusted envelope alone.
    """
    if type(prepared) is dict and prepared.get('schema') == _OBJECT_WRITE_SCHEMA:
        from demiflow.execution.pipeline.run_context import RunAction
        original = action.context.journal.execution_action(parent_action_id)
        if original is None:
            raise RecoveryContractError('Object inspection requires its original parent action')
        parent = RunAction(action.context, parent_action_id, original['declaration'])
        rows_sink = object_rows_for_write_scope(parent, action, rows_sink,
                                                prepared=prepared, status='prepared')
    return rows_sink.inspect(prepared, context)


def _block_object_references(block, bounds):
    """Walk Arrow structure without expanding rows, binary values or whole lists."""
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import _MAX_DEPTH, _MAX_NODES
    if not isinstance(block, (pa.Table, pa.RecordBatch)):
        raise RecoveryContractError('Object publication requires original bounded Arrow blocks')
    if block.get_total_buffer_size() > bounds.max_resident_bytes:
        raise RecoveryContractError('Object input exceeds the original publication workspace')

    def walk(value, depth, remaining):
        remaining[0] -= 1
        if depth > _MAX_DEPTH or remaining[0] < 0:
            raise RecoveryContractError('Object reference structure exceeds original row bounds')
        if not value.is_valid:
            return
        kind = value.type
        if pa.types.is_struct(kind):
            if len(kind) == 2 and set(kind.names) == {'uri', 'sha256'}:
                fields = {name: value[name] for name in ('uri', 'sha256')}
                if all(pa.types.is_string(item.type) or pa.types.is_large_string(item.type)
                       for item in fields.values()):
                    if any(not item.is_valid for item in fields.values()):
                        raise RecoveryContractError('Object reference has a null identity')
                    if len(fields['uri'].as_buffer()) > 8192 or len(fields['sha256'].as_buffer()) != 64:
                        raise RecoveryContractError('Object reference exceeds bounded identity')
                    yield {name: item.as_py() for name, item in fields.items()}
                    return
            for field in kind:
                yield from walk(value[field.name], depth + 1, remaining)
        elif (pa.types.is_list(kind) or pa.types.is_large_list(kind)
              or pa.types.is_fixed_size_list(kind)):
            for child in value.values:
                yield from walk(child, depth + 1, remaining)
    for index in range(block.num_rows):
        remaining = [_MAX_NODES]
        for column in block.columns:
            yield from walk(column[index], 0, remaining)


def bind_object_outputs(action, sinks, passive_specs, effect_watermark, *, store, bounds):
    """Bind finite object destinations before the original row participant.

    Trusted assembly binds ``action``, ``sinks``, the artifact ``store`` and
    the same original ``bounds``. The domain sees only a root-to-received-byte
    writer mapping, never a participant or run owner. Existing object query
    consumers keep the original action.object_sinks.
    """
    from functools import partial
    from collections.abc import Mapping
    if (not isinstance(passive_specs, Mapping) or not 1 <= len(passive_specs) <= 64
            or any(type(root) is not str or not root or len(root.encode()) > 4096
                   or type(size) is not int or not 1 <= size <= 64 * 1024**2
                   for root, size in passive_specs.items())):
        raise DataflowError('INVALID_CONTRACT', 'Object destinations require bounded passive facts')
    if len(sinks) != 1:
        raise DataflowError('INVALID_CONTRACT', 'Object outputs require one native terminal owner')
    key, rows = next(iter(sinks.items()))
    owner = ObjectRowsSink(action, object_specs=passive_specs, rows_sink=rows,
                           effect_watermark=effect_watermark)
    owner.sink_id = key
    sinks[key] = owner
    action.object_sinks = owner.object_sinks
    return {root: partial(sink.stage_material, store=store, bounds=bounds)
            for root, sink in owner.object_sinks.items()}


def row_preparation(sink, prepared):
    """The confirmed row artifact is inside the original composite protocol."""
    return prepared['rows'] if isinstance(sink, ObjectRowsSink) else prepared


def object_reference_name(action, path, sha, *, register=False):
    """Resolve one reference against the action's original bounded participants."""
    if (not isinstance(path, Path) or type(sha) is not str or len(sha) != 64
            or any(char not in '0123456789abcdef' for char in sha) or type(register) is not bool):
        raise DataflowError('INVALID_CONTRACT', 'Object reference requires an exact path and digest')
    stores = getattr(action, 'object_sinks', {})
    if len(stores) > 64:
        raise DataflowError('INVALID_CONTRACT', 'Object reference owners exceed their sealed bound')
    for store in stores.values():
        name = store.reference_name(path, sha, register=register)
        if name is not None:
            return name
    return None
