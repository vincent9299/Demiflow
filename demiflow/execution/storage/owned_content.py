"""Typed material receipts for files already owned by the original run.

The receipt is a real small ArtifactRef, never a substitute for file bytes.
It binds the existing file registration to the ordinary material closure.
"""
import hashlib
import os
import stat
from contextlib import contextmanager

from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import document

MEDIA = 'application/vnd.demiflow.owned-content.v1'
MAX_BYTES = 16384


def bind_owned_content(run, store, *, fact):
    """Create one bounded descriptor after the original writer verified content."""
    value = dict(schema='demiflow.owned-content.v1', run_id=run.ref.run_id, **fact)
    raw = document(value, MAX_BYTES)
    ref = store.put(iter((raw,)), max_bytes=MAX_BYTES, media_type=MEDIA)
    run.journal.bind_owned_content(run.fence, ref, fact=fact)
    return ref


def inspect_owned_content(journal, ref, value, *, check):
    """Validate original ownership and immutable bytes without URI discovery."""
    if (type(value) is not dict or set(value) != {'schema', 'run_id', 'path', 'bytes', 'sha256'}
            or value['schema'] != 'demiflow.owned-content.v1'
            or value['run_id'] != journal.recovery_identity()['run_id']
            or ref.media_type != MEDIA or ref.size_bytes > MAX_BYTES):
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned material descriptor differs from its run')
    fact = {k: value[k] for k in ('path', 'bytes', 'sha256')}
    path = journal.inspect_owned_content(ref, fact=fact)
    # Preserve the original object verifier's held-directory walk. Checking
    # ancestors then opening an absolute path would admit a substituted parent.
    parent = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            os.close(parent)
            parent = child
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    finally:
        os.close(parent)
    with os.fdopen(fd, 'rb') as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size != value['bytes']:
            raise DataflowError('CORRUPT_ARTIFACT', 'Owned material size differs')
        consumed, digest = 0, hashlib.sha256()
        while True:
            check()
            chunk = stream.read(min(65536, value['bytes'] - consumed + 1))
            check(len(chunk))
            if not chunk:
                break
            consumed += len(chunk)
            if consumed > value['bytes']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Owned material grew during inspection')
            digest.update(chunk)
            del chunk
        after = os.fstat(stream.fileno())
    if (before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns):
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned material changed during inspection')
    if consumed != value['bytes'] or digest.hexdigest() != value['sha256']:
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned material checksum differs')


def _content_version(info):
    return dict(dev=info.st_dev, ino=info.st_ino, size=info.st_size,
                mtime_ns=info.st_mtime_ns, ctime_ns=info.st_ctime_ns)


def _open_content_root(path, check):
    from pathlib import Path
    path = Path(path)
    if not path.is_absolute() or '..' in path.parts or len(path.parts) > 64:
        raise DataflowError('INVALID_CONTRACT', 'External root is not a bounded original absolute path')
    descriptor = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for part in path.parts[1:]:
            check()
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _open_publication_root(action, occurrence, declaration, bounds, check):
    """Open an original root; only a sealed write target may create it.

    The caller already holds the original pending-challenge SQL transaction.
    A reader declaration never makes a missing input namespace writable.
    """
    from pathlib import Path
    from ..seal.sealed_plans import load_execution_plan
    from ..outputs.sinks import write_external_content_declarations
    directory = Path(declaration['store_identity']['directory'])
    try:
        return _open_content_root(directory, check)
    except FileNotFoundError:
        sealed = load_execution_plan(action.context.journal.directory, action.action_id,
                                     _max_carrier_bytes=bounds.max_control_bytes)
        node = next((node for node in sealed['graph'].nodes
                     if node.occurrence_id == occurrence), None)
        if node is None or declaration not in write_external_content_declarations(node.kernel):
            raise DataflowError('FENCED', 'A missing reader namespace is not a declared write destination')
    # The same bounded, no-follow walk as an existing root. Each new directory
    # entry is persisted before descending; failure keeps the original intent.
    parent = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for part in directory.parts[1:]:
            check()
            try:
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                dir_fd=parent)
            except FileNotFoundError:
                try:
                    os.mkdir(part, mode=0o700, dir_fd=parent)
                except FileExistsError:
                    pass
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                dir_fd=parent)
                try:
                    os.fsync(child)
                    os.fsync(parent)
                except BaseException:
                    os.close(child)
                    raise
            os.close(parent)
            parent = child
        return parent
    except BaseException:
        os.close(parent)
        raise


class _ExternalChallengeObservation:
    """A held physical observation, never a second source of budget authority."""
    def __init__(self, *, root, shard, body, identity, reference, pending, observation, store, check):
        self.root, self.shard, self.body = root, shard, body
        self.identity, self.reference, self.pending = identity, reference, pending
        self.observation, self.store, self.check = observation, store, check
        self.root_version = os.fstat(root)
        self.shard_version = os.fstat(shard)

    def current(self):
        from ..contracts.recovery_contract import identity
        self.check()
        with self.store.file_slots(2):
            live = _open_content_root(self.identity['directory'], self.check)
            try:
                actual = os.fstat(live)
                if (actual.st_dev, actual.st_ino) != (self.root_version.st_dev, self.root_version.st_ino):
                    raise DataflowError('FENCED', 'Original external root changed during publication')
                namespace = identity(['local-sha256-domain-v1', dict(self.identity),
                                      os.fstatvfs(live).f_fsid, actual.st_ino])
                shard = os.stat(self.reference.sha256[:2], dir_fd=live, follow_symlinks=False)
                if (not stat.S_ISDIR(shard.st_mode) or (shard.st_dev, shard.st_ino) != (
                        self.shard_version.st_dev, self.shard_version.st_ino)):
                    raise DataflowError('FENCED', 'Original external shard changed during publication')
            finally:
                os.close(live)
        current = os.stat(self.reference.sha256, dir_fd=self.shard, follow_symlinks=False)
        expected = self.observation['physical_version']
        if (namespace != self.observation['namespace_digest'] or not stat.S_ISREG(current.st_mode)
                or _content_version(current) != expected or _content_version(os.fstat(self.body)) != expected):
            raise DataflowError('FENCED', 'Original external challenge changed its physical version')
        if self.pending is not None:
            try:
                os.stat(self.pending, dir_fd=self.shard, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                raise DataflowError('UNKNOWN_EFFECT', 'Original external challenge retains pending bytes')
        self.check()
        return self.observation


def external_challenge_here(journal_directory, *, operation_id):
    """Read this thread's live original challenge observation inside SQL."""
    from pathlib import Path
    from .lease import _LOCAL
    key = (str(Path(journal_directory).absolute()), operation_id)
    observation = getattr(_LOCAL, 'external_challenges', {}).get(key)
    if observation is None:
        raise DataflowError('FENCED', 'No original external challenge observation is held here')
    return observation.current()


def _publish_challenge_body(root, shard, reference, nonce, pending, check):
    """Publish the fixed original intent using held, no-follow directories."""
    check()
    # Even a well-shaped foreign pending file is not an original closed writer.
    try:
        os.stat(pending, dir_fd=shard, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        raise DataflowError('UNKNOWN_EFFECT', 'Original external challenge has an unresolved pending writer')
    try:
        present = os.stat(reference.sha256, dir_fd=shard, follow_symlinks=False)
    except FileNotFoundError:
        present = None
    if present is not None:
        if not stat.S_ISREG(present.st_mode):
            raise DataflowError('FENCED', 'External challenge destination is not an immutable regular file')
        os.fsync(shard)
        os.fsync(root)
        return  # The original full-byte inspector validates it before settlement.
    descriptor, created = None, None
    try:
        try:
            descriptor = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                                 0o600, dir_fd=shard)
        except FileExistsError as exc:
            raise DataflowError('UNKNOWN_EFFECT', 'Original external pending writer is unresolved') from exc
        created = os.fstat(descriptor)
        check()
        if os.write(descriptor, nonce) != len(nonce):
            raise OSError('External challenge body was not fully written')
        os.fsync(descriptor)
        os.close(descriptor)
        descriptor = None  # No publication or refund precedes the last write-FD close.
        check()
        try:
            os.link(pending, reference.sha256, src_dir_fd=shard, dst_dir_fd=shard, follow_symlinks=False)
        except FileExistsError:
            pass
        os.fsync(shard)
    finally:
        if descriptor is not None:
            os.close(descriptor)
        if created is not None:
            actual = os.stat(pending, dir_fd=shard, follow_symlinks=False)
            if (not stat.S_ISREG(actual.st_mode)
                    or (actual.st_dev, actual.st_ino) != (created.st_dev, created.st_ino)):
                raise DataflowError('UNKNOWN_EFFECT', 'External pending identity changed; original charge retained')
            os.unlink(pending, dir_fd=shard)
            os.fsync(shard)
    os.fsync(root)
    check()


@contextmanager
def publish_external_challenge(action, *, occurrence_id, declaration, store, bounds, deadline):
    """Keep original admission and actual closed publication through its caller.

    ``store`` is the original run artifact store only for its FD/workspace
    account. The challenge remains in the explicitly sealed external namespace.
    """
    import math
    import time
    from pathlib import Path
    from contextlib import ExitStack
    from dataclasses import asdict
    from demiflow.objects import LocalObjectStore, ObjectRef, validate_external_content_declaration, inspect_local_content
    from ..contracts.dataflow import _json_map, thaw_json
    from ..contracts.recovery_contract import identity
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..hosts.store_capabilities import external_content_namespace
    from .staging import _command_deadline
    from .lease import _LOCAL

    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise DataflowError('INVALID_CONTRACT', 'External challenge requires its original finite deadline')
    deadline = min(deadline, _command_deadline(action, bounds))
    def check():
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'External challenge exhausted its original deadline')
        action.context.check_stop()
    check()
    original = validate_external_content_declaration(declaration)
    intent = action.context.journal.prepare_external_challenge(action.context.fence,
        action_id=action.action_id, occurrence_id=occurrence_id, declaration=original, bounds=bounds)
    admit_workspace(4 * metadata_bytes(intent) + 65536, bounds)
    intent = thaw_json(intent)
    operation = identity(['external-content-challenge-v1', action.action_id, occurrence_id, thaw_json(original)])
    if (type(intent) is not dict or set(intent) != {'schema', 'operation_id', 'action_id', 'occurrence_id',
            'declaration', 'nonce_hex', 'challenge_ref', 'pending_name'}
            or (intent['schema'], intent['operation_id'], intent['action_id'], intent['occurrence_id']) != (
                'demiflow.external_content_challenge.v1', operation, action.action_id, occurrence_id)
            or intent['declaration'] != thaw_json(original)
            or type(intent['nonce_hex']) is not str or len(intent['nonce_hex']) != 64
            or any(char not in '0123456789abcdef' for char in intent['nonce_hex'])
            or type(intent['challenge_ref']) is not dict or set(intent['challenge_ref']) != {'uri', 'sha256'}
            or intent['pending_name'] != '.pending-demiflow-challenge-' + operation):
        raise DataflowError('FENCED', 'External challenge differs from its original admitted intent')
    nonce = bytes.fromhex(intent['nonce_hex'])
    reference = ObjectRef(**intent['challenge_ref'])
    provider_identity = original['store_identity']
    directory = Path(provider_identity['directory'])
    if (hashlib.sha256(nonce).hexdigest() != reference.sha256
            or reference.uri != (directory / reference.sha256[:2] / reference.sha256).as_uri()):
        raise DataflowError('FENCED', 'External challenge path or digest differs from its original nonce')
    provider = LocalObjectStore(**{key: value for key, value in provider_identity.items() if key != 'layout'})
    if LocalObjectStore.recovery_identity(provider) != dict(provider_identity):
        raise DataflowError('FENCED', 'External challenge cannot relocate its original namespace')
    check()
    with store.file_slots(3), ExitStack() as held:
        previous = getattr(_LOCAL, 'external_challenges', {})
        try:
            with action.context.journal.external_challenge_publication(action.context.fence,
                    operation_id=operation, bounds=bounds) as published:
                check()
                root = (_open_publication_root(action, occurrence_id, original, bounds, check)
                        if published is None else _open_content_root(directory, check))
                held.callback(os.close, root)
                if published is None:
                    try:
                        os.mkdir(reference.sha256[:2], mode=0o700, dir_fd=root)
                    except FileExistsError:
                        pass
                shard = os.open(reference.sha256[:2], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                dir_fd=root)
                held.callback(os.close, shard)
                if published is None:
                    _publish_challenge_body(root, shard, reference, nonce, intent['pending_name'], check)
                # An original 32-byte publication permits only reinspection.
                # Missing paths never regain mkdir/write permission on retry.
                body = os.open(reference.sha256, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                               dir_fd=shard)
                held.callback(os.close, body)
                with store.file_slots(5):
                    try:
                        observed = inspect_local_content(provider, reference, expected_size=32, check_stop=check)
                    except ValueError as exc:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Original external challenge failed full-byte inspection') from exc
                    namespace = external_content_namespace(provider_identity, deadline=deadline)
                observation = _json_map(dict(declaration=thaw_json(original), challenge_ref=asdict(reference),
                    namespace_digest=namespace, physical_version=dict(observed['physical_version']), pending_absent=True),
                    'Original external challenge observation')
                handle = _ExternalChallengeObservation(root=root, shard=shard, body=body, identity=provider_identity,
                    reference=reference, pending=intent['pending_name'], observation=observation, store=store, check=check)
                handle.current()
                key = (str(action.context.journal.directory.absolute()), operation)
                _LOCAL.external_challenges = {**previous, key: handle}
                # 15 settles in this same writer transaction on context exit.
                # The live physical observation and read FDs outlive that exit.
            yield reference, observation
        finally:
            _LOCAL.external_challenges = previous


def prepare_external_bindings(action, *, graph, hosts, store, bounds, deadline, provider=None):
    """Prove only sealed external declarations before their workers can read.

    The caller supplies its existing actual host provider and preparation
    deadline. Equal declarations within this action share one admitted challenge;
    each original occurrence still receives its own authenticated binding.
    """
    from demiflow.objects import validate_external_content_declaration
    from ..contracts.dataflow import DataflowGraph, HostDescriptor, thaw_json
    from ..contracts.recovery_contract import identity
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..hosts.configuration import verify_external_content_domain, verify_external_publication_domain
    from ..outputs.sinks import write_external_content_declarations
    if (type(graph) is not DataflowGraph or graph.action_id != action.action_id
            or len(graph.nodes) > bounds.max_nodes or type(hosts) is not tuple
            or any(type(host) is not HostDescriptor for host in hosts)):
        raise DataflowError('FENCED', 'External preparation requires its original graph and host descriptors')
    # All declarations are already passive sealed values. Admit only the finite
    # local grouping and original occurrence links before copying those values.
    retained = 4096 + sum(4 * len(host.host_id) + 256 for host in hosts)
    admit_workspace(retained, bounds)
    groups = {}
    for node in graph.nodes:
        action.context.check_stop()
        declarations = node.kernel.configuration.get('external_content_stores', ())
        if (type(declarations) is not tuple
                or declarations and node.kernel.configuration.get('material_output') is not True):
            raise DataflowError('FENCED', 'External declaration lacks its original material producer')
        writing = write_external_content_declarations(node.kernel)
        for declaration in (*declarations, *writing):
            amount = 4 * metadata_bytes(declaration) + 512
            admit_workspace(retained + amount, bounds)
            original = validate_external_content_declaration(declaration)
            key = identity(thaw_json(original))
            if key not in groups:
                retained += amount
                groups[key] = (original, [], [])
            retained += 256
            admit_workspace(retained, bounds)
            groups[key][1].append(node.occurrence_id)
            if declaration in writing:
                groups[key][2].append(node.occurrence_id)
    if groups and not hosts:
        raise DataflowError('FENCED', 'External preparation has no actual admitted host')
    for declaration, occurrences, publications in groups.values():
        # When a reader and a writer share the same target, use the actual
        # sealed writer as the original challenge owner. Only it may create a
        # previously absent destination, never an arbitrary reader alias.
        original_occurrence = publications[0] if publications else occurrences[0]
        with publish_external_challenge(action, occurrence_id=original_occurrence, declaration=declaration,
                store=store, bounds=bounds, deadline=deadline) as (challenge, observed):
            for host in hosts:
                proof = verify_external_content_domain(host, declaration=declaration, challenge_ref=challenge,
                    store=store, bounds=bounds, deadline=deadline, provider=provider)
                if proof.namespace_digest != observed['namespace_digest']:
                    raise DataflowError('FENCED', 'External host proof differs from the held original namespace')
                for occurrence in occurrences:
                    action.context.journal.register_external_content_binding(action.context.fence,
                        action_id=action.action_id, occurrence_id=occurrence, declaration=declaration,
                        proof=proof, challenge_ref=challenge, bounds=bounds)
            if publications:
                proof = verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                    store=store, bounds=bounds, deadline=deadline, provider=provider)
                if proof.namespace_digest != observed['namespace_digest']:
                    raise DataflowError('FENCED', 'Publication host differs from the held original namespace')
                for occurrence in publications:
                    action.context.journal.register_external_content_binding(action.context.fence,
                        action_id=action.action_id, occurrence_id=occurrence, declaration=declaration,
                        proof=proof, challenge_ref=challenge, bounds=bounds)



def bind_external_content(store, *, spec, services, occurrence):
    """Authenticate a sealed reader before its first business read.

    The original work-scoped journal resolves the actual admitted host proof.
    The returned maker only verifies content in that one persistent namespace;
    it never admits a provider from a row's URI or opens the driver database.
    """
    import time
    from dataclasses import asdict
    from collections.abc import Mapping
    from demiflow.objects import (LocalObjectStore, ObjectRef, local_content_declaration,
                                  inspect_local_content)
    from ..contracts.dataflow import (KernelSpec, RuntimeServices, PartitionWork, WorkerAssignment,
                                      NativeJournalCommand, NativeJournalReply, DomainProof, ExternalContent, thaw_json)
    from ..contracts.recovery_contract import identity
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..hosts.store_capabilities import external_content_namespace
    if (type(store) is not LocalObjectStore or type(spec) is not KernelSpec
            or type(getattr(services, 'work', None)) is not PartitionWork
            or type(getattr(services, 'assignment', None)) is not WorkerAssignment
            or type(getattr(services, 'assignment_epoch', None)) is not int
            or not 0 < services.assignment_epoch < 2**63):
        raise DataflowError('FENCED', 'External reader requires its original admitted work')
    # Kernels borrow authenticated ports through a lightweight view. Reuse
    # the contract's complete work/epoch/bounds validation without rebuilding
    # RuntimeServices or copying its programs and constants into another owner.
    RuntimeServices._validate_work_view(services)
    bounds = services.bounds
    stages = tuple(stage for stage in services.assignment.stages
                   if stage.stage_id == services.work.stage_id)
    if len(stages) != 1 or occurrence not in stages[0].occurrences:
        raise DataflowError('FENCED', 'External reader differs from its original work occurrence')
    original = local_content_declaration(store, dict(root=str(store.directory), relocations=(),
                                                      layout='sha256_prefix2'))
    declarations = spec.configuration.get('external_content_stores', ())
    if (type(declarations) is not tuple or len(declarations) > bounds.max_nodes
            or spec.configuration.get('material_output') is not True
            or sum(declaration == original for declaration in declarations) != 1):
        raise DataflowError('FENCED', 'External reader lacks its exact sealed provider declaration')
    retained = 4 * metadata_bytes(original) + 4096
    admit_workspace(retained, bounds)
    request_key = identity(['external-content-binding-query-v1', original['provider'],
                            thaw_json(original['store_identity'])])
    operation_id = identity(['external-content-binding-query-v1', services.assignment.action_id,
                             occurrence, request_key])
    command = NativeJournalCommand(operation_id=operation_id, operation='external_content_binding',
        action_id=services.assignment.action_id, node_id=occurrence, request_key=request_key,
        request_ref=None, value_ref=None, reservation=None,
        options=dict(provider=original['provider'], store_identity=thaw_json(original['store_identity'])))
    services.check_stop()
    deadline = time.monotonic() + bounds.timeout_ms / 1000
    reply = services.journal.native_request(command)
    services.check_stop()
    if (type(reply) is not NativeJournalReply or reply.operation_id != operation_id or reply.value_ref is not None
            or not isinstance(reply.value, Mapping) or set(reply.value) != {'provider', 'store_identity', 'proof'}
            or reply.value['provider'] != original['provider']
            or reply.value['store_identity'] != original['store_identity']):
        raise DataflowError('FENCED', 'External reader lost its original provider query reply')
    retained += 4 * metadata_bytes(reply.value)
    admit_workspace(retained + 65536, bounds)
    proof = DomainProof(**reply.value['proof'])
    if (not proof.durable or proof.host_id != services.assignment.lease.host_id
            or proof.store_id != original['store_identity']['store_id']):
        raise DataflowError('FENCED', 'External reader proof differs from its original admitted host')
    def current(limit):
        services.check_stop()
        if time.monotonic() >= limit:
            raise DataflowError('DEADLINE_EXCEEDED', 'External reader exhausted its original operation deadline')
    current(deadline)
    with services.store.file_slots(3):
        if external_content_namespace(original['store_identity'], deadline=deadline) != proof.namespace_digest:
            raise DataflowError('FENCED', 'External reader lost its original physical namespace')
    current(deadline)

    def make_reference(object_ref, size_bytes):
        services.check_stop()
        if (type(object_ref) is not ObjectRef or type(size_bytes) is not int or not 0 <= size_bytes < 2**63
                or LocalObjectStore.recovery_identity(store) != dict(original['store_identity'])):
            raise DataflowError('FENCED', 'External material differs from its bound original provider')
        reference = ExternalContent('external_content', original['provider'], proof.store_id,
                                    asdict(object_ref), size_bytes, proof, original['retention'])
        admit_workspace(retained + 4 * metadata_bytes(reference) + 65536, bounds)
        limit = time.monotonic() + bounds.timeout_ms / 1000
        with services.store.file_slots(5):
            if external_content_namespace(original['store_identity'], deadline=limit) != proof.namespace_digest:
                raise DataflowError('FENCED', 'External material lost its original physical namespace')
            try:
                inspect_local_content(store, object_ref, expected_size=size_bytes, check_stop=lambda: current(limit))
            except (OSError, ValueError) as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'External material failed its original full-byte inspection') from exc
            if external_content_namespace(original['store_identity'], deadline=limit) != proof.namespace_digest:
                raise DataflowError('FENCED', 'External material namespace changed during inspection')
        current(limit)
        return reference
    return make_reference


def bind_external_publication_content(content_store, *, action, parent_action_id,
                                      occurrence, target_identity, artifact_store, bounds):
    """Bind an original write child to its already prepared persistent domain.

    12 calls this once before business preparation. The actual Driver host
    comes from 08's original run carrier; 15 authenticates its parent, target
    and occurrence. This narrow maker retains that one operation deadline.
    """
    import time
    from collections.abc import Mapping
    from dataclasses import asdict
    from demiflow.objects import (LocalObjectStore, ObjectRef, local_content_declaration,
                                  inspect_local_content)
    from ..contracts.dataflow import DomainProof, ExternalContent, thaw_json
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..hosts.configuration import current_publication_host
    from ..hosts.store_capabilities import external_content_namespace
    from .staging import _command_deadline

    if type(content_store) is not LocalObjectStore:
        raise DataflowError('FENCED', 'Publication requires its exact declared content provider')
    deadline = _command_deadline(action, bounds)
    run = action.context

    def check():
        run.check_stop()
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Publication exhausted its original preparation deadline')

    check()
    original = local_content_declaration(content_store,
        dict(root=str(content_store.directory), relocations=(), layout='sha256_prefix2'))
    retained = 4 * metadata_bytes(original) + 4096
    admit_workspace(retained, bounds)
    host_id = current_publication_host(worker_host=run.worker_host, deadline=deadline)
    result = run.journal.external_publication_binding(run.fence,
        parent_action_id=parent_action_id, scope_action_id=action.action_id,
        occurrence_id=occurrence, target_identity=target_identity,
        provider=original['provider'], store_identity=thaw_json(original['store_identity']),
        host_id=host_id, bounds=bounds)
    if (not isinstance(result, Mapping) or set(result) != {'provider', 'store_identity', 'proof'}
            or result['provider'] != original['provider']
            or result['store_identity'] != original['store_identity']):
        raise DataflowError('FENCED', 'Publication lost its original provider binding')
    retained += 4 * metadata_bytes(result)
    admit_workspace(retained + 65536, bounds)
    proof = DomainProof(**result['proof'])
    if not proof.durable or proof.host_id != host_id or proof.store_id != original['store_identity']['store_id']:
        raise DataflowError('FENCED', 'Publication proof differs from its actual original Driver')
    with artifact_store.file_slots(3):
        if external_content_namespace(original['store_identity'], deadline=deadline) != proof.namespace_digest:
            raise DataflowError('FENCED', 'Publication lost its prepared physical namespace')
    check()

    def make_reference(object_ref, size_bytes):
        check()
        if (type(object_ref) is not ObjectRef or type(size_bytes) is not int or not 0 <= size_bytes < 2**63
                or LocalObjectStore.recovery_identity(content_store) != dict(original['store_identity'])
                or current_publication_host(worker_host=run.worker_host, deadline=deadline) != host_id):
            raise DataflowError('FENCED', 'Published material differs from its original provider or Driver')
        reference = ExternalContent('external_content', original['provider'], proof.store_id,
            asdict(object_ref), size_bytes, proof, original['retention'])
        admit_workspace(retained + 4 * metadata_bytes(reference) + 65536, bounds)
        with artifact_store.file_slots(5):
            if external_content_namespace(original['store_identity'], deadline=deadline) != proof.namespace_digest:
                raise DataflowError('FENCED', 'Published material lost its original physical namespace')
            try:
                inspect_local_content(content_store, object_ref, expected_size=size_bytes, check_stop=check)
            except (OSError, ValueError) as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Published material failed full-byte inspection') from exc
            if external_content_namespace(original['store_identity'], deadline=deadline) != proof.namespace_digest:
                raise DataflowError('FENCED', 'Published material namespace changed during inspection')
        check()
        return reference

    return make_reference


class _EngineOwnedObservation:
    """Original object namespace and body held across one authority boundary."""
    def __init__(self, *, resource, content_identity, fact, reference, version,
                 artifact_store_id, root, content_root, shard, body, store, deadline, check):
        from ..contracts.dataflow import _json_map
        self.resource, self.content_identity, self.fact = resource, content_identity, fact
        self.reference = reference
        self.version = _json_map(dict(version), 'Original owned physical version')
        self.artifact_store_id = artifact_store_id
        self.root, self.content_root, self.shard, self.body = root, content_root, shard, body
        self.name = reference.object_ref['sha256']
        self.store, self.deadline, self.check = store, deadline, check
        self.root_info, self.content_info, self.shard_info = (
            os.fstat(root), os.fstat(content_root), os.fstat(shard))
        self.observation = _json_map(dict(namespace_digest=reference.domain.namespace_digest,
            physical_version=dict(self.version)), 'Original owned held observation')

    def current_namespace(self):
        from ..hosts.store_capabilities import owned_content_namespace
        self.check()
        with self.store.file_slots(4):
            namespace = owned_content_namespace(self.resource, deadline=self.deadline)
        if namespace != self.reference.domain.namespace_digest:
            raise DataflowError('FENCED', 'Owned content lost its original namespace')
        with self.store.file_slots(2):
            for directory, expected in ((self.resource['physical_root'], self.root_info),
                                        (self.content_identity['directory'], self.content_info)):
                live = _open_content_root(directory, self.check)
                try:
                    actual = os.fstat(live)
                    if (actual.st_dev, actual.st_ino) != (expected.st_dev, expected.st_ino):
                        raise DataflowError('FENCED', 'Owned content lost its held original root')
                finally:
                    os.close(live)
        digest = self.reference.object_ref['sha256']
        shard = os.stat(digest[:2], dir_fd=self.content_root, follow_symlinks=False)
        if (not stat.S_ISDIR(shard.st_mode) or (shard.st_dev, shard.st_ino) != (
                self.shard_info.st_dev, self.shard_info.st_ino)):
            raise DataflowError('FENCED', 'Owned content changed its held original shard')
        self.check()
        return namespace

    def current(self):
        self.current_namespace()
        body = os.stat(self.name, dir_fd=self.shard, follow_symlinks=False)
        if (not stat.S_ISREG(body.st_mode) or _content_version(body) != self.version
                or _content_version(os.fstat(self.body)) != self.version):
            raise DataflowError('FENCED', 'Owned content changed its held original physical version')
        self.check()
        return self.observation


@contextmanager
def _hold_engine_owned_body(reference, binding, *, store, bounds, deadline, check,
                           version=None, verify=False, retained=0, _quarantine=None):
    """Open only an exact original registered object; never infer a business URI."""
    import math
    import time
    from contextlib import ExitStack
    from collections.abc import Mapping
    from pathlib import Path
    from demiflow.objects import LocalObjectStore, ObjectRef
    from ..contracts.dataflow import ExternalContent, thaw_json
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..contracts.recovery_contract import identity
    from .object_resources import object_name, owner_bytes

    if (type(reference) is not ExternalContent or reference.provider != 'run_owned_sha256_v1'
            or reference.retention != 'engine_owned' or not reference.domain.durable
            or reference.domain.online_reclamation or not isinstance(binding, Mapping)
            or type(deadline) not in (int, float) or not math.isfinite(deadline)):
        raise DataflowError('FENCED', 'Owned material lacks its original fixed provider binding')
    kept = 4096 + 4 * (metadata_bytes(reference) + metadata_bytes(binding))
    admit_workspace(kept + (65536 if verify else 0), bounds, retained=retained,
                    resident_bytes=bounds.max_resident_bytes // 4)
    resource, original, fact = (thaw_json(binding[name])
                               for name in ('resource', 'content_identity', 'fact'))
    provider = LocalObjectStore(**{key: value for key, value in original.items() if key != 'layout'})
    content = ObjectRef(**reference.object_ref)
    root = Path(resource['physical_root'])
    directory = Path(original['directory'])
    expected = directory / content.sha256[:2] / content.sha256
    parts = directory.relative_to(root).parts if directory.is_relative_to(root) else ()
    if (LocalObjectStore.recovery_identity(provider) != original or len(parts) != 2
            or parts[0] not in (binding['action_id'], binding['action_id'] + '-stream')
            or binding['artifact_store_id'] != store.store_id
            or reference.store_id != resource['root_id']
            or reference.domain.challenge_digest != hashlib.sha256(owner_bytes(resource)).hexdigest()
            or content.uri != expected.as_uri() or fact != {
                'path': object_name(resource, expected), 'bytes': reference.size_bytes, 'sha256': content.sha256}):
        raise DataflowError('FENCED', 'Owned material differs from its original action and object path')
    if version is not None and (not isinstance(version, Mapping)
            or set(version) != {'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns'}
            or any(type(value) is not int or not 0 <= value < 2**63 for value in version.values())
            or version['size'] != reference.size_bytes):
        raise DataflowError('FENCED', 'Owned material has no original physical version')
    name = content.sha256
    if _quarantine is not None:
        operation = identity(['run-owned-reclamation-v1', _external_version_key(reference),
                              thaw_json(binding['physical_version'])])
        if _quarantine != '.reclaim-' + operation:
            raise DataflowError('FENCED', 'Owned quarantine differs from the original physical incarnation')
        name = _quarantine

    def current():
        check()
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Owned material exhausted its original operation deadline')

    with store.file_slots(4), ExitStack() as held:
        try:
            current()
            root_fd = _open_content_root(root, current)
            held.callback(os.close, root_fd)
            content_fd = _open_content_root(directory, current)
            held.callback(os.close, content_fd)
            shard_fd = os.open(content.sha256[:2], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                               dir_fd=content_fd)
            held.callback(os.close, shard_fd)
            body_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                              dir_fd=shard_fd)
            held.callback(os.close, body_fd)
            info = os.fstat(body_fd)
            physical = _content_version(info)
            if (not stat.S_ISREG(info.st_mode) or info.st_size != reference.size_bytes
                    or version is not None and physical != version):
                raise DataflowError('FENCED', 'Owned content differs from its original size or physical version')
            handle = _EngineOwnedObservation(resource=resource, content_identity=original, fact=fact,
                reference=reference, version=physical, artifact_store_id=binding['artifact_store_id'],
                root=root_fd, content_root=content_fd, shard=shard_fd, body=body_fd,
                store=store, deadline=deadline, check=current)
            handle.name = name
            handle.retained_bytes = kept
            handle.current()
            if verify:
                consumed, digest = 0, hashlib.sha256()
                while True:
                    current()
                    chunk = os.read(body_fd, min(65536, reference.size_bytes - consumed + 1))
                    current()
                    if not chunk:
                        break
                    consumed += len(chunk)
                    if consumed > reference.size_bytes:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Owned content grew during full-byte verification')
                    digest.update(chunk)
                    del chunk  # The next read must fit the same single admitted buffer.
                if consumed != reference.size_bytes or digest.hexdigest() != content.sha256:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Owned content failed its original full-byte checksum')
                handle.current()
        except OSError as exc:
            raise DataflowError('FENCED', 'Owned material lost its original physical file') from exc
        yield handle


def engine_owned_content_registration_here(journal_directory, *, reference):
    """Reobserve a full verified original body inside its registration SQL."""
    from pathlib import Path
    from .lease import _LOCAL
    key = (str(Path(journal_directory).absolute()), _external_version_key(reference))
    handle = getattr(_LOCAL, 'engine_owned_registrations', {}).get(key)
    if handle is None:
        raise DataflowError('FENCED', 'No original engine-owned registration is held here')
    try:
        handle.current()
    except OSError as exc:
        raise DataflowError('FENCED', 'Owned registration lost its original held physical version') from exc
    return dict(resource=dict(handle.resource), content_identity=dict(handle.content_identity),
        fact=dict(handle.fact), physical_version=dict(handle.version), artifact_store_id=handle.artifact_store_id)


class _OwnedReclamationObservation:
    """One physical phase held through the original short journal transaction."""
    def __init__(self, body, *, intent, phase):
        self.body, self.intent, self.phase = body, intent, phase

    def _absent(self, name):
        try:
            os.stat(name, dir_fd=self.body.shard, follow_symlinks=False)
        except FileNotFoundError:
            return
        raise DataflowError('UNKNOWN_EFFECT', 'Owned reclamation retains an unexpected original path')

    def current(self):
        body, intent = self.body, self.intent
        namespace = body.current_namespace()
        if self.phase == 'original':
            self._absent(intent['quarantine_name'])
            observed = body.current()['physical_version']
            if observed != intent['physical_version']:
                raise DataflowError('FENCED', 'Owned reclamation changed its original verified body')
        elif self.phase == 'quarantined':
            self._absent(body.reference.object_ref['sha256'])
            observed = body.current()['physical_version']
            if any(observed[key] != intent['physical_version'][key] for key in ('dev', 'ino', 'size', 'mtime_ns')):
                raise DataflowError('FENCED', 'Owned quarantine changed its original physical incarnation')
            if intent['quarantine_version'] is not None and observed != intent['quarantine_version']:
                raise DataflowError('FENCED', 'Owned quarantine changed its verified physical version')
        elif self.phase == 'deleted':
            if intent['status'] != 'quarantined' or intent['quarantine_version'] is None:
                raise DataflowError('FENCED', 'Owned deletion lacks its original durable quarantine')
            self._absent(body.reference.object_ref['sha256'])
            self._absent(intent['quarantine_name'])
            observed = intent['quarantine_version']
            if body.body is not None:
                actual = os.fstat(body.body)
                # The unlink changes ctime. The held actual inode must still
                # be that verified body and must have lost its last link.
                physical = _content_version(actual)
                if actual.st_nlink != 0 or any(physical[key] != observed[key]
                        for key in ('dev', 'ino', 'size', 'mtime_ns')):
                    raise DataflowError('FENCED', 'Owned deletion did not release its original physical body')
        else:
            raise DataflowError('FENCED', 'Unknown original owned reclamation phase')
        body.check()
        return dict(reference_identity=intent['reference_identity'], operation_id=intent['operation_id'],
            phase=self.phase, physical_version=dict(observed), quarantine_name=intent['quarantine_name'],
            namespace_digest=namespace)

    def quarantine(self):
        self.current()
        if self.phase != 'original' or self.intent['status'] != 'prepared':
            raise DataflowError('FENCED', 'Only an original prepared body may enter quarantine')
        os.rename(self.body.name, self.intent['quarantine_name'],
                  src_dir_fd=self.body.shard, dst_dir_fd=self.body.shard)
        os.fsync(self.body.shard)
        self.body.name = self.intent['quarantine_name']
        self.body.version = _content_version(os.fstat(self.body.body))
        self.body.observation = dict(namespace_digest=self.body.reference.domain.namespace_digest,
                                     physical_version=self.body.version)
        self.phase = 'quarantined'
        self.current()

    def delete(self):
        self.current()
        if self.phase != 'quarantined' or self.intent['status'] != 'quarantined':
            raise DataflowError('FENCED', 'Only a durably confirmed original quarantine may be deleted')
        if os.fstat(self.body.body).st_nlink != 1:
            raise DataflowError('UNKNOWN_EFFECT', 'Owned quarantine still has an unproved physical link')
        os.unlink(self.body.name, dir_fd=self.body.shard)
        os.fsync(self.body.shard)
        self.phase = 'deleted'
        self.current()


def engine_owned_reclamation_here(journal_directory, *, reference, operation_id):
    """Return only the current held physical phase of the original operation."""
    from pathlib import Path
    from .lease import _LOCAL
    key = (str(Path(journal_directory).absolute()), _external_version_key(reference), operation_id)
    observed = getattr(_LOCAL, 'engine_owned_reclamations', {}).get(key)
    if observed is None:
        raise DataflowError('FENCED', 'No original engine-owned reclamation is held here')
    try:
        return observed.current()
    except OSError as exc:
        raise DataflowError('UNKNOWN_EFFECT', 'Owned reclamation lost its original physical phase') from exc


def _owned_reclamation_intent(reference, binding, *, retiring_closure, value=None):
    from collections.abc import Mapping
    from ..contracts.dataflow import thaw_json
    from ..contracts.recovery_contract import identity
    version = thaw_json(binding['physical_version'])
    if (type(version) is not dict or set(version) != {'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns'}
            or any(type(item) is not int or not 0 <= item < 2**63 for item in version.values())
            or version['size'] != reference.size_bytes):
        raise DataflowError('FENCED', 'Owned reclamation lacks its exact original physical version')
    operation = identity(['run-owned-reclamation-v1', _external_version_key(reference), version])
    expected = dict(schema='demiflow.run-owned-reclamation.v1', operation_id=operation,
        reference_identity=_external_version_key(reference), physical_version=version,
        quarantine_name='.reclaim-' + operation, retiring_closure=retiring_closure)
    if value is None:
        return dict(expected, status='prepared', quarantine_version=None)
    if (not isinstance(value, Mapping) or set(value) != {*expected, 'status', 'quarantine_version'}
            or any(value[key] != item for key, item in expected.items())
            or value['status'] not in ('prepared', 'quarantined')):
        raise DataflowError('FENCED', 'Owned reclamation lost its exact original intent')
    value = thaw_json(value)
    quarantine = value['quarantine_version']
    if value['status'] == 'prepared':
        if quarantine is not None:
            raise DataflowError('FENCED', 'Prepared owned intent invented a quarantine version')
    elif (type(quarantine) is not dict or set(quarantine) != set(version)
            or any(type(item) is not int or not 0 <= item < 2**63 for item in quarantine.values())
            or any(quarantine[key] != version[key] for key in ('dev', 'ino', 'size', 'mtime_ns'))):
        raise DataflowError('FENCED', 'Owned quarantine differs from its original verified body')
    return value


@contextmanager
def _hold_owned_reclamation(reference, binding, intent, *, store, bounds, deadline, check):
    """Recover only the original body, its exact quarantine, or proved absence."""
    from contextlib import ExitStack
    from ..contracts.dataflow import thaw_json
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    resource, original, fact = (thaw_json(binding[key]) for key in ('resource', 'content_identity', 'fact'))
    admit_workspace(8192 + 4 * (metadata_bytes(binding) + metadata_bytes(intent)), bounds,
                    resident_bytes=bounds.max_resident_bytes // 4)
    digest = reference.object_ref['sha256']
    # Inspect through held no-follow parents. Opening a temporary body root
    # here also gives the deletion-recovery case actual namespace descriptors.
    with store.file_slots(3), ExitStack() as held:
        root = _open_content_root(resource['physical_root'], check)
        held.callback(os.close, root)
        content = _open_content_root(original['directory'], check)
        held.callback(os.close, content)
        shard = os.open(digest[:2], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                        dir_fd=content)
        held.callback(os.close, shard)

        def exists(name):
            try:
                info = os.stat(name, dir_fd=shard, follow_symlinks=False)
            except FileNotFoundError:
                return False
            if not stat.S_ISREG(info.st_mode):
                raise DataflowError('FENCED', 'Owned reclamation path is not its original regular file')
            return True

        original_exists, quarantine_exists = exists(digest), exists(intent['quarantine_name'])
        if original_exists and quarantine_exists:
            raise DataflowError('UNKNOWN_EFFECT', 'Original body and quarantine both exist')
        if original_exists and intent['status'] != 'prepared':
            raise DataflowError('UNKNOWN_EFFECT', 'Durably quarantined body returned to its original path')
        if not original_exists and not quarantine_exists:
            if intent['status'] != 'quarantined':
                raise DataflowError('UNKNOWN_EFFECT', 'Missing owned body has no durable quarantine')
            body = _EngineOwnedObservation(resource=resource, content_identity=original, fact=fact,
                reference=reference, version=intent['quarantine_version'],
                artifact_store_id=binding['artifact_store_id'], root=root, content_root=content,
                shard=shard, body=None, store=store, deadline=deadline, check=check)
            observation = _OwnedReclamationObservation(body, intent=intent, phase='deleted')
            observation.current()
            # Recovery may follow unlink before its directory fsync. Persist
            # the actual two-path absence before asking the original ledger.
            os.fsync(shard)
            observation.current()
            yield observation
            return
    # A body exists: all checksum I/O happens outside the short SQL phases.
    version = (intent['physical_version'] if original_exists else intent['quarantine_version'])
    with _hold_engine_owned_body(reference, binding, store=store, bounds=bounds, deadline=deadline,
            check=check, version=version, verify=True,
            _quarantine=intent['quarantine_name'] if quarantine_exists else None) as body:
        observation = _OwnedReclamationObservation(body, intent=intent,
            phase='quarantined' if quarantine_exists else 'original')
        observation.current()
        if quarantine_exists:
            os.fsync(body.shard)  # A prepared->rename crash may precede fsync.
        yield observation


def _owned_reclamation_fault(name, operation_id):
    """Internal crash seam, never a caller-selected reclamation policy."""


def reclaim_engine_owned_content(journal, fence, reference, *, retiring_closure, deadline, materialized_release=None,
                                  plan_cache=None):
    """Settle one original body's actual deletion using the existing ledger.

    Original publication exclusion spans physical phases; each authority check
    remains a short 15 transaction. Missing bytes are accepted only after the
    original durable quarantine, never as a general deletion receipt.
    """
    import math
    import time
    from collections.abc import Mapping
    from contextlib import closing
    from pathlib import Path
    from ..contracts.dataflow import Bounds, thaw_json
    from ..seal.sealed_plans import load_sealed_plan, sealed_read_bounds
    from .objects import readonly_run_store
    from .lease import _LOCAL
    if (type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0):
        raise DataflowError('INVALID_CONTRACT', 'Owned reclamation requires its original finite deadline')

    def check():
        journal._check_maintenance_deadline()
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Owned reclamation exhausted its original deadline')

    def status(bounds):
        check()
        value = journal.engine_owned_reclamation_status(reference,
            retiring_closure=retiring_closure, bounds=bounds)
        if (not isinstance(value, Mapping) or set(value) != {'binding', 'intent', 'done'}
                or type(value['done']) is not bool or not isinstance(value['binding'], Mapping)):
            raise DataflowError('FENCED', 'Owned reclamation lost its original journal status')
        check()
        return value

    bootstrap = sealed_read_bounds()
    initial = status(bootstrap)
    if initial['done']:
        return 0  # 15 authenticated the original closure's definitive receipt.
    binding = initial['binding']
    from dataclasses import replace
    from ..contracts.record_codec import codec_workspace_limit
    # Cleanup reads within the original run's limits, narrowed by a live
    # verification owner's remaining window when called from a save. The
    # independent reader's file cap is not its decoded-plan heap allowance.
    read_bounds = replace(bootstrap, max_resident_bytes=codec_workspace_limit(
        journal.recovery_identity()['limits']['memory_bytes']))
    store_id = binding['artifact_store_id']
    key = (str(journal.directory), binding['action_id'], store_id)
    cached = None if plan_cache is None else plan_cache.get('plan')
    if cached is not None and cached[0] == key:
        if journal.source_binding(binding['action_id'] + '-dataflow-sealed') != cached[1]:
            raise DataflowError('FENCED', 'Owned reclamation changed its authenticated original seal')
        bounds = cached[2]
    else:
        if plan_cache is not None:
            plan_cache.clear()  # At most one original plan per bounded drain.
        sealed = load_sealed_plan(journal.directory, binding['action_id'],
            _max_carrier_bytes=bootstrap.max_control_bytes, _deadline=deadline, bounds=read_bounds)
        if (sealed.get('version') not in ('v3', 'v4')
                or sealed['sealed'].physical_ref.store_id != store_id
                or type(sealed['physical'].get('bounds')) is not Bounds):
            raise DataflowError('FENCED', 'Owned reclamation lacks its original sealed storage bounds')
        bounds = sealed['physical']['bounds']
        if plan_cache is not None:
            from ..contracts.record_codec import admit_workspace, metadata_bytes
            admit_workspace(4096 + 4 * metadata_bytes(sealed['facts']), read_bounds)
            plan_cache['plan'] = (key, thaw_json(sealed['facts']), bounds)
        del sealed
    del initial, binding, cached
    with closing(readonly_run_store(journal.directory, store_id=store_id, bounds=bounds,
                                   journal=journal)) as store:
        check()
        # This is the original publication lock, with the original remaining
        # deadline. 15 prepare/confirm/finish authenticate the supplied fence.
        # The lock is not itself a deletion capability or a new authority.
        with store.file_slots(1), journal._publication_lease(timeout=deadline - time.monotonic()):
            current = status(bounds)
            if current['done']:
                return 0
            binding = current['binding']
            if binding['artifact_store_id'] != store_id:
                raise DataflowError('FENCED', 'Owned reclamation changed its original FD account')
            intent = _owned_reclamation_intent(reference, binding,
                retiring_closure=retiring_closure, value=current['intent'])
            with _hold_owned_reclamation(reference, binding, intent, store=store, bounds=bounds,
                    deadline=deadline, check=check) as observation:
                operation = intent['operation_id']
                key = (str(Path(journal.directory).absolute()), _external_version_key(reference), operation)
                previous = getattr(_LOCAL, 'engine_owned_reclamations', {})
                _LOCAL.engine_owned_reclamations = {**previous, key: observation}
                try:
                    admitted = journal.prepare_engine_owned_reclamation(fence, reference, materialized_release=materialized_release,
                        retiring_closure=retiring_closure, bounds=bounds)
                    if admitted is None:
                        return 0  # Another original holder keeps its body.
                    observation.intent = _owned_reclamation_intent(reference, binding,
                        retiring_closure=retiring_closure, value=admitted)
                    _owned_reclamation_fault('after_prepare', operation)
                    if observation.phase == 'original':
                        observation.quarantine()
                        _owned_reclamation_fault('after_rename', operation)
                    if observation.phase == 'quarantined':
                        journal.confirm_engine_owned_quarantine(fence, reference, materialized_release=materialized_release,
                            operation_id=operation, retiring_closure=retiring_closure, bounds=bounds)
                        observation.intent.update(status='quarantined',
                            quarantine_version=dict(observation.body.version))
                        _owned_reclamation_fault('after_quarantine', operation)
                        observation.delete()
                        _owned_reclamation_fault('after_unlink', operation)
                    observation.current()
                    result = journal.finish_engine_owned_reclamation(fence, reference, materialized_release=materialized_release,
                        operation_id=operation, retiring_closure=retiring_closure, bounds=bounds)
                    check()
                    return result
                finally:
                    _LOCAL.engine_owned_reclamations = previous


def bind_engine_owned_content(run, artifact_store, *, action_id, resource,
                              content_store, object_ref, fact, bounds):
    """Bind one already charged original output to its typed material identity."""
    import time
    from dataclasses import asdict
    from pathlib import Path
    from demiflow.objects import LocalObjectStore, ObjectRef
    from ..contracts.dataflow import ExternalContent
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..hosts.configuration import verify_owned_content_domain
    from .lease import _LOCAL
    if type(content_store) is not LocalObjectStore or type(object_ref) is not ObjectRef:
        raise DataflowError('FENCED', 'Owned registration requires its original object provider and reference')
    run.check_stop()
    now = time.monotonic()
    deadline = now + min(run.deadline - time.time(), run.limits['timeout_s'] - (now - run.started),
                         bounds.timeout_ms / 1000)
    original = LocalObjectStore.recovery_identity(content_store)
    admit_workspace(4096 + 4 * (metadata_bytes(resource) + metadata_bytes(fact) + metadata_bytes(original)), bounds)
    proof = verify_owned_content_domain(resource=resource, store=artifact_store, bounds=bounds,
        deadline=deadline, worker_host=run.worker_host)
    reference = ExternalContent('external_content', 'run_owned_sha256_v1', resource['root_id'],
        asdict(object_ref), fact['bytes'], proof, 'engine_owned')
    binding = dict(action_id=action_id, resource=resource, content_identity=original, fact=fact,
                   artifact_store_id=artifact_store.store_id)
    with _hold_engine_owned_body(reference, binding, store=artifact_store, bounds=bounds,
            deadline=deadline, check=run.check_stop, verify=True) as handle:
        key = (str(Path(run.journal.directory).absolute()), _external_version_key(reference))
        previous = getattr(_LOCAL, 'engine_owned_registrations', {})
        _LOCAL.engine_owned_registrations = {**previous, key: handle}
        try:
            run.journal.register_engine_owned_content(run.fence, action_id=action_id,
                resource=resource, reference=reference, fact=fact, content_identity=original,
                artifact_store_id=artifact_store.store_id, bounds=bounds)
        finally:
            _LOCAL.engine_owned_registrations = previous
    return reference


def engine_owned_material_facts(journal, roots, *, bounds, deadline):
    """Project registered object facts from original typed material carriers.

    12 supplies original RecordBlocks or other declared control roots. Ordinary
    row dictionaries and URI-shaped business values are never searched. The
    complete existing trace verifies all dependencies before any fact escapes.
    This read grants no additional owner, deletion authority or byte credit.
    """
    from itertools import chain
    from dataclasses import replace
    from ..contracts.dataflow import _freeze_json
    from ..contracts.bounded_values import copied
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..contracts.errors import UnprovenGC
    from .gc import _Trace, _TraceBudget
    roots = iter(roots)
    first = next(roots, None)
    if first is None:
        return ()
    try:
        trace = _Trace(journal, bounds, deadline=deadline, typed_roots=True)
        trace.walk(roots=chain((first,), roots))
        # Keep the original bounded trace and the small projection resident
        # together; no second recursive decode or unbounded result container.
        retained = trace._metadata_bytes(trace._container_bytes(), 0) + 4096
        result = []
        for dependency in trace.external_dependencies:
            reference = dependency['reference']
            if reference.provider != 'run_owned_sha256_v1':
                continue
            trace.check()
            remaining = bounds.max_resident_bytes // 4 - retained
            if remaining < 32:
                raise DataflowError('BUDGET_EXCEEDED', 'Owned projection exhausted its original metadata budget')
            lookup = replace(bounds, max_resident_bytes=remaining,
                max_control_bytes=min(bounds.max_control_bytes, remaining // 32),
                max_state_bytes=min(bounds.max_state_bytes, remaining // 32))
            binding = journal.engine_owned_content_binding(reference, bounds=lookup)
            if binding['physical_version'] != dependency['physical_version']:
                raise DataflowError('FENCED', 'Owned projection lost its verified registered version')
            admit_workspace(retained + 6 * metadata_bytes(binding) + 512, bounds,
                            resident_bytes=bounds.max_resident_bytes // 4)
            fact = {key: binding[key] for key in ('action_id', 'resource', 'fact')}
            retained += 4 * metadata_bytes(fact) + 512
            admit_workspace(retained, bounds, resident_bytes=bounds.max_resident_bytes // 4)
            # This is the journal's authenticated, closed JSON carrier, not a
            # business tuple. The original codec freezes lists as tuples and
            # mappings as proxies; admit both copies before thaw/freeze.
            result.append(_freeze_json(copied(fact, bounds=lookup), 'Original owned object material fact'))
        return tuple(result)
    except _TraceBudget as exc:
        raise DataflowError(exc.code, str(exc)) from exc
    except (UnprovenGC, OSError, ValueError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Cannot verify the original owned material closure') from exc


def inspect_external_content(journal, reference, *, store, bounds, deadline, check):
    """Inspect only a persistent provider authenticated by its original journal.

    The observation is not a retained dependency or a deletion permission. The
    closure owner must still keep it through its final original transaction.
    """
    import time
    from demiflow.objects import LocalObjectStore, ObjectRef, inspect_local_content
    from ..contracts.dataflow import ExternalContent
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..hosts.store_capabilities import external_content_namespace
    if type(reference) is ExternalContent and reference.provider == 'run_owned_sha256_v1':
        binding = journal.engine_owned_content_binding(reference, bounds=bounds)
        with _hold_engine_owned_body(reference, binding, store=store, bounds=bounds, deadline=deadline,
                check=check, version=binding['physical_version'], verify=True) as handle:
            return dict(handle.current()['physical_version'])
    if (type(reference) is not ExternalContent or reference.provider != 'local_sha256_v1'
            or reference.retention != 'provider_persistent'):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'External material lacks its original persistent provider')
    check()
    binding = journal.external_content_binding(reference, bounds=bounds)
    admit_workspace(65536 + 4 * (metadata_bytes(reference) + metadata_bytes(binding)), bounds,
                    resident_bytes=bounds.max_resident_bytes // 4)
    original = binding['store_identity']
    provider = LocalObjectStore(**{key: value for key, value in original.items() if key != 'layout'})
    if LocalObjectStore.recovery_identity(provider) != dict(original):
        raise DataflowError('FENCED', 'External material cannot relocate its original namespace')
    def current():
        check()
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'External material exhausted its original deadline')
    current()
    with store.file_slots(5):
        if external_content_namespace(original, deadline=deadline) != reference.domain.namespace_digest:
            raise DataflowError('FENCED', 'External material changed its original namespace')
        try:
            observed = inspect_local_content(provider, ObjectRef(**reference.object_ref),
                                              expected_size=reference.size_bytes, check_stop=current)
        except (OSError, ValueError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'External material failed its original full-byte inspection') from exc
        if external_content_namespace(original, deadline=deadline) != reference.domain.namespace_digest:
            raise DataflowError('FENCED', 'External material namespace changed during inspection')
    return observed['physical_version']


@contextmanager
def _hold_external_version(journal, reference, version, *, store, bounds, deadline, _retained=0):
    """Hold and reobserve a previously inspected original persistent version."""
    import math
    import time
    from collections.abc import Mapping
    from contextlib import ExitStack
    from pathlib import Path
    from dataclasses import replace
    from demiflow.objects import LocalObjectStore, ObjectRef
    from ..contracts.dataflow import ExternalContent, _json_map
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    if (type(reference) is not ExternalContent
            or (reference.provider, reference.retention) not in (
                ('local_sha256_v1', 'provider_persistent'), ('run_owned_sha256_v1', 'engine_owned'))
            or not isinstance(version, Mapping) or set(version) != {'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns'}
            or any(type(value) is not int or not 0 <= value < 2**63 for value in version.values())
            or version['size'] != reference.size_bytes
            or type(deadline) not in (int, float) or not math.isfinite(deadline)):
        raise DataflowError('FENCED', 'External hold lacks its exact original physical version')
    def check():
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'External version hold exhausted its original deadline')
    check()
    remaining = bounds.max_resident_bytes // 4 - _retained
    if remaining < 32:
        raise DataflowError('BUDGET_EXCEEDED', 'External holds exhausted their original metadata workspace')
    # Bound each original SQL text before decoding while earlier handles remain
    # resident. This only narrows the existing lookup's control/state ceilings.
    lookup_bounds = replace(bounds, max_resident_bytes=remaining,
        max_control_bytes=min(bounds.max_control_bytes, remaining // 32),
        max_state_bytes=min(bounds.max_state_bytes, remaining // 32))
    if reference.provider == 'run_owned_sha256_v1':
        binding = journal.engine_owned_content_binding(reference, bounds=lookup_bounds)
        if version != binding['physical_version']:
            raise DataflowError('FENCED', 'Owned hold changed its original registered physical version')
        with _hold_engine_owned_body(reference, binding, store=store, bounds=bounds,
                deadline=deadline, check=check, version=version, retained=_retained) as handle:
            yield handle
        return
    binding = journal.external_content_binding(reference, bounds=lookup_bounds)
    retained_bytes = 4 * (metadata_bytes(reference) + metadata_bytes(binding) + metadata_bytes(version)) + 4096
    admit_workspace(retained_bytes, bounds, retained=_retained,
                    resident_bytes=bounds.max_resident_bytes // 4)
    original = binding['store_identity']
    provider = LocalObjectStore(**{key: value for key, value in original.items() if key != 'layout'})
    content = ObjectRef(**reference.object_ref)
    if (LocalObjectStore.recovery_identity(provider) != dict(original)
            or content.uri != (Path(original['directory']) / content.sha256[:2] / content.sha256).as_uri()):
        raise DataflowError('FENCED', 'External version hold cannot relocate its original content')
    observation = _json_map(dict(namespace_digest=reference.domain.namespace_digest,
                                physical_version=dict(version)), 'Original external physical version')
    with store.file_slots(3), ExitStack() as held:
        try:
            check()
            root = _open_content_root(original['directory'], check)
            held.callback(os.close, root)
            shard = os.open(content.sha256[:2], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=root)
            held.callback(os.close, shard)
            body = os.open(content.sha256, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                           dir_fd=shard)
            held.callback(os.close, body)
            handle = _ExternalChallengeObservation(root=root, shard=shard, body=body, identity=original,
                reference=content, pending=None, observation=observation, store=store, check=check)
            handle.retained_bytes = retained_bytes
            handle.current()
        except OSError as exc:
            raise DataflowError('FENCED', 'External material lost its original held physical version') from exc
        yield handle


def _external_version_key(reference):
    from ..contracts.dataflow import ExternalContent
    from ..contracts.dataflow_codec import encode_record_material_reference
    from ..contracts.recovery_contract import identity
    if type(reference) is not ExternalContent:
        raise DataflowError('FENCED', 'External version observation requires its original typed reference')
    return identity(encode_record_material_reference(reference))


@contextmanager
def hold_external_versions(journal, bounds, dependencies, *, store_id, deadline):
    """Retain actual fresh and inherited versions through final closure SQL."""
    from collections.abc import Mapping
    from contextlib import ExitStack, closing
    from pathlib import Path
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from .objects import readonly_run_store
    from .lease import _LOCAL
    if type(dependencies) is not tuple or len(dependencies) > journal.recovery_identity()['limits']['max_artifacts']:
        raise DataflowError('BUDGET_EXCEEDED', 'External holds exceed the original finite member bound')
    previous = getattr(_LOCAL, 'external_content_versions', {})
    retained = metadata_bytes(dependencies) + 1024 * (len(dependencies) + len(previous)) + 4096
    admit_workspace(retained, bounds, resident_bytes=bounds.max_resident_bytes // 4)
    directory = str(Path(journal.directory).absolute())
    with ExitStack() as held:
        store = None
        current = {}
        for fact in dependencies:
            if (not isinstance(fact, Mapping) or set(fact) != {'reference', 'physical_version', 'role'}
                    or fact['role'] != 'material'):
                raise DataflowError('FENCED', 'External hold lost its original material observation')
            reference, version = fact['reference'], fact['physical_version']
            key = (directory, _external_version_key(reference))
            if key in current:
                if current[key].observation['physical_version'] != version:
                    raise DataflowError('FENCED', 'External holds disagree on the original physical version')
                continue
            if store is None:
                store = held.enter_context(closing(readonly_run_store(journal.directory, store_id=store_id,
                                                                    bounds=bounds, journal=journal)))
            handle = held.enter_context(_hold_external_version(journal, reference, version,
                store=store, bounds=bounds, deadline=deadline, _retained=retained))
            retained += handle.retained_bytes
            current[key] = handle
        _LOCAL.external_content_versions = {**previous, **current}
        try:
            yield
        finally:
            _LOCAL.external_content_versions = previous


def external_content_version_here(journal_directory, *, reference):
    """Reobserve this thread's exact held version inside the original SQL."""
    from pathlib import Path
    from .lease import _LOCAL
    key = (str(Path(journal_directory).absolute()), _external_version_key(reference))
    handle = getattr(_LOCAL, 'external_content_versions', {}).get(key)
    if handle is None:
        raise DataflowError('FENCED', 'No original external content version is held here')
    try:
        return handle.current()['physical_version']
    except OSError as exc:
        raise DataflowError('FENCED', 'External material lost its original held physical version') from exc
