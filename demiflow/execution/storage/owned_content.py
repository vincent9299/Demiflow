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
        while chunk := stream.read(min(65536, value['bytes'] - consumed + 1)):
            check(len(chunk))
            consumed += len(chunk)
            if consumed > value['bytes']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Owned material grew during inspection')
            digest.update(chunk)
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
        try:
            os.stat(self.pending, dir_fd=self.shard, follow_symlinks=False)
        except FileNotFoundError:
            self.check()
            return self.observation
        raise DataflowError('UNKNOWN_EFFECT', 'Original external challenge retains pending bytes')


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
                root = _open_content_root(directory, check)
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
    from ..hosts.configuration import verify_external_content_domain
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
        for declaration in declarations:
            amount = 4 * metadata_bytes(declaration) + 512
            admit_workspace(retained + amount, bounds)
            original = validate_external_content_declaration(declaration)
            key = identity(thaw_json(original))
            if key not in groups:
                retained += amount
                groups[key] = (original, [])
            retained += 256
            admit_workspace(retained, bounds)
            groups[key][1].append(node.occurrence_id)
    if groups and not hosts:
        raise DataflowError('FENCED', 'External preparation has no actual admitted host')
    for declaration, occurrences in groups.values():
        with publish_external_challenge(action, occurrence_id=occurrences[0], declaration=declaration,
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
