"""Local deployment-domain capacity: atomic reserve, bind physical identity,
release only on exit evidence. Unknown cleanup keeps charging.

This is physical admission for one machine domain, not the RunJournal
cumulative cost ledger. Ray placement is charged by Ray Core, never here.
"""
import errno
import fcntl
import hashlib
from contextvars import ContextVar
from contextlib import contextmanager
import json
import math
import os
import stat
from pathlib import Path
import time

from .contracts import ResourceError, document, identifier, spec_hash, decode_allocation_envelope

_thread_tracker = ContextVar("demiflow_owned_threads", default=None)


def track_owned_thread(thread):
    tracker = _thread_tracker.get()
    if tracker is not None:
        tracker(thread)


_thread_envelope = ContextVar("demiflow_allocation_envelope", default=None)
_thread_envelope_path = ContextVar("demiflow_allocation_envelope_path", default=None)


@contextmanager
def allocation_envelope(value, *, track_thread=None, unit_fd=None, envelope_path=None):
    """An admitted same-process host slice, without changing process env."""
    value = decode_allocation_envelope(value)
    if (unit_fd is None) != (envelope_path is None):
        raise ResourceError('INVALID_SPEC', 'Allocation unit and original envelope file must travel together')
    from .process_observation import allocation_unit
    token = _thread_envelope.set(value)
    path_token = _thread_envelope_path.set(envelope_path)
    tracker_token = _thread_tracker.set(track_thread)
    try:
        with allocation_unit(unit_fd):
            yield
    finally:
        _thread_envelope.reset(token)
        _thread_envelope_path.reset(path_token)
        _thread_tracker.reset(tracker_token)


ENVELOPE_ENV = "DEMIFLOW_RESOURCE_ENVELOPE"
MAX_ACTIVE_RECORDS = 1024
# Released records met by one scan that leave the active directory under the
# caller's lock: enough to drain a backlog in a few admissions, bounded I/O.
MAX_ARCHIVED_PER_SCAN = 64
# A release made by the ledger's own observation of a physical exit (see the
# cleanup contract). The reference binds the ledger root and the whole record:
# identity, spec, and the origin naming the scope, unit and observing domain.
OBSERVED_EXIT = "df-capacity-observed-exit:v1:"


def _check_deadline(deadline, *, required=False):
    if required and deadline is None:
        raise ResourceError('INVALID_SPEC', 'Resource operation requires its original deadline')
    if deadline is not None:
        if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
            raise ResourceError('INVALID_SPEC', 'Resource deadline must be a finite monotonic time')
        if time.monotonic() >= deadline:
            raise ResourceError('CLEANUP_UNCONFIRMED', 'Resource operation exceeded its original deadline')



def observed_exit_reference(root, record):
    binding = {"root": str(root), "allocation_id": record["allocation_id"], "spec_hash": record["spec_hash"],
               "identity": record["identity"], "origin": record.get("origin")}
    return OBSERVED_EXIT + hashlib.sha256(document(binding)).hexdigest()


def _save_atomic(path, value):
    raw = document(value)
    temporary = path.with_name(path.name + ".tmp")
    with open(temporary, "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def write_envelope(path, envelope):
    """Parent-owned v2 slice handed to a managed worker before it spawns."""
    value = dict(decode_allocation_envelope(envelope))
    if value['control_reserved'] is not None:
        value['control_reserved'] = dict(value['control_reserved'])
    _save_atomic(Path(path), value)


def inherited_envelope(*, allow_legacy=False):
    """Read the actual parent allocation; invalid/legacy new work fails closed."""
    current = _thread_envelope.get()
    if current is not None:
        return decode_allocation_envelope(current, allow_legacy=allow_legacy)
    value = os.environ.get(ENVELOPE_ENV)
    if value is None:
        return None
    with open(value, 'rb') as stream:
        raw = stream.read(4097)
    return decode_allocation_envelope(raw, allow_legacy=allow_legacy)


def inherited_process_allocation():
    """Carry the same physical unit and v2 grant through a sanitized child env.

    This neither grants a new allocation nor serializes a thread-local slice as
    process authority. A real inherited envelope requires its original held FD
    and unchanged original envelope file.
    """
    from .process_observation import UNIT_ENV, inherited_unit, held_unit
    unit = inherited_unit()
    if unit and unit != held_unit():
        raise ResourceError('OUTCOME_UNKNOWN', 'Inherited allocation unit is not actually held')
    envelope = inherited_envelope()
    result = {UNIT_ENV: str(unit[0])} if unit else {}
    path = _thread_envelope_path.get() or os.environ.get(ENVELOPE_ENV)
    if envelope is not None:
        if not unit or path is None:
            raise ResourceError('UNSUPPORTED_CAPABILITY', 'Process launch requires the original unit and envelope file')
        with open(path, 'rb') as stream:
            original = decode_allocation_envelope(stream.read(4097))
        if original != envelope:
            raise ResourceError('ARTIFACT_MISMATCH', 'Inherited process envelope differs from the current allocation')
        result[ENVELOPE_ENV] = path
    elif path is not None:
        raise ResourceError('ARTIFACT_MISMATCH', 'Inherited allocation file has no current grant')
    return result, unit


class AllocationRecords:
    """Per-allocation record files of one ledger root: live ones in `allocations/`,
    released ones kept byte-for-byte in `released/`. The owning ledger holds its
    own lock around every call.

    A ledger whose released records may move to history must only be shared by
    processes that read history too; an older reader would miss a moved record.
    """

    def _open_records(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self._records = self.root / "allocations"
        self._records.mkdir(exist_ok=True)
        self._released = self.root / "released"

    def _released_path(self, allocation_id):
        # Exact lookup, never a scan of unbounded historical allocations.
        bucket = hashlib.sha256(allocation_id.encode("utf-8")).hexdigest()[:2]
        return self._released / bucket / (allocation_id + ".json")

    @staticmethod
    def _read_file(path, allocation_id):
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        except FileNotFoundError:
            return None
        with os.fdopen(descriptor, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ResourceError("INVALID_SPEC", "allocation record is not a regular file")
            try:
                raw = stream.read(8193)
            except OSError as exc:
                raise ResourceError("INVALID_SPEC", "allocation record cannot be read") from exc
        if len(raw) > 8192:
            raise ResourceError("INVALID_SPEC", "allocation record exceeds byte budget")
        record = json.loads(raw)
        if type(record) is not dict or record.get("allocation_id") != allocation_id:
            raise ResourceError("INVALID_SPEC", "allocation record identity differs")
        return record, raw

    def _read(self, allocation_id):
        current = self._read_file(self._records / (allocation_id + ".json"), allocation_id)
        archive_path = self._released_path(allocation_id)
        if self._released.is_symlink() or archive_path.parent.is_symlink():
            raise ResourceError("INVALID_SPEC", "capacity archive directory is a symlink")
        archived = self._read_file(archive_path, allocation_id)
        if archived is not None:
            if archived[0].get("state") != "RELEASED":
                raise ResourceError("INVALID_SPEC", "archived capacity record is not released")
            if current is not None and current[1] != archived[1]:
                raise ResourceError("INVALID_SPEC", "capacity history conflicts with active directory")
        selected = current if current is not None else archived
        return None if selected is None else selected[0]

    @staticmethod
    def _sync_directory(path):
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def _archive_released(self, allocation_id):
        """Same lock/record authority; interrupted moves remain retryable.

        Link before unlink preserves the original inode and byte-for-byte exit
        evidence. A crash can leave both names, but cannot lose the only durable
        name. Differing duplicates fail closed instead of overwriting history.
        Where links into another directory are refused (Landlock before ABI 2),
        history receives the same bytes under a new inode.
        """
        source = self._records / (allocation_id + ".json")
        current = self._read_file(source, allocation_id)
        if current is None or current[0].get("state") != "RELEASED":
            return
        destination = self._released_path(allocation_id)
        self._released.mkdir(exist_ok=True)
        self._sync_directory(self.root)
        self._sync_directory(self._released)
        destination.parent.mkdir(exist_ok=True)
        self._sync_directory(self._released)
        self._sync_directory(destination.parent)
        try:
            os.link(source, destination, follow_symlinks=False)
        except FileExistsError:
            archived = self._read_file(destination, allocation_id)
            if archived is None or current[1] != archived[1]:
                raise ResourceError("INVALID_SPEC", "capacity archive conflicts with original record")
        except OSError as error:
            if error.errno != errno.EXDEV:
                raise
            self._copy_released(source, current[1], destination, allocation_id)
        self._sync_directory(destination.parent)
        source.unlink()
        self._sync_directory(self._records)

    def _copy_released(self, source, raw, destination, allocation_id):
        pending = destination.with_name("." + destination.name + "." + os.urandom(8).hex() + ".tmp")
        mode = stat.S_IMODE(os.stat(source, follow_symlinks=False).st_mode)
        descriptor = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(pending, destination, follow_symlinks=False)
            except FileExistsError:
                archived = self._read_file(destination, allocation_id)
                if archived is None or raw != archived[1]:
                    raise ResourceError("INVALID_SPEC", "capacity archive conflicts with original record")
        finally:
            pending.unlink(missing_ok=True)

    def _active(self, *, deadline=None):
        # At most two bounded pages per call, independent of total history.
        # Never admit from an incomplete active scan. Large legacy directories
        # make bounded progress and let the normal capacity retry try again.
        for attempt in range(2):
            records, released, overflow = [], [], False
            with os.scandir(self._records) as entries:
                for count, entry in enumerate(entries):
                    _check_deadline(deadline)
                    if count >= MAX_ACTIVE_RECORDS:
                        overflow = True
                        break
                    if not entry.name.endswith(".json"):
                        continue
                    allocation_id = entry.name[:-5]
                    identifier(allocation_id)
                    record = self._read(allocation_id)
                    if record is None:
                        continue
                    if record["state"] == "RELEASED":
                        released.append(allocation_id)
                    else:
                        records.append(record)
            if not overflow:
                # A complete scan already knows every live record. Released ones
                # it met move to history, so later scans read live records only.
                for allocation_id in released[:MAX_ARCHIVED_PER_SCAN]:
                    _check_deadline(deadline)
                    self._archive_released(allocation_id)
                return records
            if not released:
                raise ResourceError("QUOTA_EXCEEDED", "allocation record count exceeds active scan budget")
            for allocation_id in released:
                _check_deadline(deadline)
                self._archive_released(allocation_id)
        raise ResourceError("CAPACITY_PENDING", "allocation history compaction made progress; retry bounded scan",
                            retriable=True, retry_after_ms=1)


class LocalCapacityPool(AllocationRecords):
    """One normalized root, one file lock, bounded atomic per-allocation records."""

    def __init__(self, root, *, capacity, deadline=None):
        if type(capacity) is not dict or not {"cpu_millis", "memory_bytes"} <= set(capacity) or set(capacity) - {
                "cpu_millis", "memory_bytes", "scratch_bytes"}:
            raise ResourceError("INVALID_SPEC", "pool capacity needs cpu_millis/memory_bytes")
        if any(type(v) is not int or not 0 <= v < 2**63 for v in capacity.values()):
            raise ResourceError("INVALID_SPEC", "pool capacity values must be finite nonnegative ints")
        self.capacity = dict(capacity)
        if deadline is not None:
            import math
            if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
                raise ResourceError('INVALID_SPEC', 'capacity deadline must be a finite monotonic time')
        self._deadline = deadline
        self._open_records(root)

    def _lock(self, *, deadline=None):
        if deadline is not None:
            import math
            if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
                raise ResourceError('INVALID_SPEC', 'capacity deadline must be a finite monotonic time')
        if self._deadline is not None:
            deadline = self._deadline if deadline is None else min(deadline, self._deadline)
        path = self.root / "capacity.lock"
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            if deadline is None:
                fcntl.flock(fd, fcntl.LOCK_EX)
            else:
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ResourceError('CLEANUP_UNCONFIRMED', 'capacity cleanup lock deadline expired')
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        time.sleep(min(.01, remaining))
        except BaseException:
            os.close(fd)
            raise
        return fd

    def _charged(self, records):
        charged = {
            "cpu_millis": sum(r["effective"]["cpu_millis"] for r in records),
            "memory_bytes": sum(r["effective"]["memory_bytes"] for r in records),
        }
        # Scratch joins the charge only when the domain declares it or a record
        # carries it; scratch-free domains keep the exact legacy shape.
        if "scratch_bytes" in self.capacity or any("scratch_bytes" in r["effective"] for r in records):
            charged["scratch_bytes"] = sum(r["effective"].get("scratch_bytes", 0) for r in records)
        return charged

    def _view(self, record):
        return {
            "allocation_id": record["allocation_id"], "spec_hash": record["spec_hash"],
            "state": record["state"], "effective": dict(record["effective"]),
            "identity": record.get("identity"),
        }

    def reserve(self, allocation_id, spec_hash_value, effective_profile, deadline_ms, *, origin=None, deadline=None):
        """`origin` is the reserving provider's bounded description of who created
        the allocation and where its unit lives; the ledger stores it verbatim."""
        identifier(allocation_id)
        if origin is not None:
            if type(origin) is not dict:
                raise ResourceError("INVALID_SPEC", "allocation origin must be an object")
            document(origin, 2048)
        if type(spec_hash_value) is not str or len(spec_hash_value) != 64:
            raise ResourceError("INVALID_SPEC", "spec_hash must be sha256 hex")
        if type(effective_profile) is not dict or not {"cpu_millis", "memory_bytes"} <= set(effective_profile):
            raise ResourceError("INVALID_SPEC", "effective profile needs cpu_millis/memory_bytes")
        for name in ('cpu_millis', 'memory_bytes', 'scratch_bytes'):
            if name in effective_profile and (type(effective_profile[name]) is not int
                    or not 0 <= effective_profile[name] < 2**63):
                raise ResourceError('INVALID_SPEC', 'effective resource must be a finite nonnegative int')
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise ResourceError("INVALID_SPEC", "deadline_ms must be positive")
        fd = self._lock(deadline=deadline)
        try:
            existing = self._read(allocation_id)
            if existing is not None:
                if existing["spec_hash"] != spec_hash_value:
                    raise ResourceError("INVALID_SPEC", "allocation spec is immutable", allocation_id=allocation_id)
                if existing["state"] == "RELEASED":
                    raise ResourceError("INVALID_SPEC", "released allocation cannot reserve again", allocation_id=allocation_id)
                return self._view(existing)
            active = self._active(deadline=deadline)
            if len(active) >= MAX_ACTIVE_RECORDS:
                raise ResourceError("QUOTA_EXCEEDED", "active capacity records exceed budget")
            charged = self._charged(active)
            for name in ("cpu_millis", "memory_bytes"):
                if charged[name] + effective_profile[name] > self.capacity[name]:
                    raise ResourceError(
                        "CAPACITY_PENDING", "deployment domain has no free " + name,
                        allocation_id=allocation_id, retriable=True, retry_after_ms=1000,
                    )
            if "scratch_bytes" in effective_profile:
                scratch_capacity = self.capacity.get('scratch_bytes', 0)
                if "scratch_bytes" not in self.capacity and effective_profile['scratch_bytes'] > 0:
                    raise ResourceError(
                        "UNSATISFIABLE_CONSTRAINT", "deployment domain declares no scratch capacity",
                        allocation_id=allocation_id)
                if any('scratch_bytes' in record['effective'] and
                       record.get('scratch_capacity') != scratch_capacity for record in active):
                    raise ResourceError('UNSATISFIABLE_CONSTRAINT',
                        'Active allocation scratch capacity differs from the original deployment declaration',
                        allocation_id=allocation_id)
                if charged.get("scratch_bytes", 0) + effective_profile["scratch_bytes"] > scratch_capacity:
                    raise ResourceError(
                        "CAPACITY_PENDING", "deployment domain has no free scratch_bytes",
                        allocation_id=allocation_id, retriable=True, retry_after_ms=1000,
                    )
            record = {
                "allocation_id": allocation_id, "spec_hash": spec_hash_value,
                "effective": {k: effective_profile[k] for k in ("cpu_millis", "memory_bytes")},
                "state": "RESERVED", "identity": None,
                "created_ms": int(time.time() * 1000), "deadline_ms": deadline_ms,
            }
            if "scratch_bytes" in effective_profile:
                record["effective"]["scratch_bytes"] = effective_profile["scratch_bytes"]
                record['scratch_capacity'] = scratch_capacity
            if origin is not None:
                record["origin"] = origin
            document(record, 8192)
            _check_deadline(deadline)
            _save_atomic(self._records / (allocation_id + ".json"), record)
            return self._view(record)
        finally:
            os.close(fd)

    def cancel_reservation(self, allocation_id, *, deadline=None):
        """Withdraw a never-bound reservation (no host ever existed).

        This is not an exit release: the record must be RESERVED with no physical
        identity, so no process can still be running. Deleting it keeps the
        allocation id reusable, which a release tombstone would forbid.
        """
        identifier(allocation_id)
        fd = self._lock(deadline=deadline)
        try:
            record = self._read(allocation_id)
            if record is None:
                raise ResourceError("INVALID_SPEC", "cancel needs a known reservation", allocation_id=allocation_id)
            if record["state"] != "RESERVED" or record["identity"] is not None:
                raise ResourceError("INVALID_SPEC", "only an unbound reservation can be cancelled",
                                    allocation_id=allocation_id)
            _check_deadline(deadline)
            os.remove(self._records / (allocation_id + ".json"))
            return {"allocation_id": allocation_id, "state": "CANCELLED"}
        finally:
            os.close(fd)

    def bind_identity(self, allocation_id, owned_process_identity, *, deadline=None):
        identifier(allocation_id)
        if type(owned_process_identity) is not dict or not {"pid", "start", "unit"} <= set(owned_process_identity):
            raise ResourceError("INVALID_SPEC", "process identity needs pid/start/unit")
        if type(owned_process_identity["pid"]) is not int or owned_process_identity["pid"] <= 0:
            raise ResourceError("INVALID_SPEC", "identity pid must be positive")
        document(owned_process_identity, 4096)
        fd = self._lock(deadline=deadline)
        try:
            record = self._read(allocation_id)
            if record is None or record["state"] == "RELEASED":
                raise ResourceError("INVALID_SPEC", "bind requires an active reservation", allocation_id=allocation_id)
            if record["identity"] is not None and record["identity"] != owned_process_identity:
                raise ResourceError("INVALID_SPEC", "allocation already bound to another physical identity",
                                    allocation_id=allocation_id)
            record["identity"] = dict(owned_process_identity)
            record["state"] = "BOUND"
            document(record, 8192)
            _check_deadline(deadline)
            _save_atomic(self._records / (allocation_id + ".json"), record)
            return self._view(record)
        finally:
            os.close(fd)

    @staticmethod
    def _transport_reader(reader):
        # Only 08 supplies this process-local projection. No execution service
        # or DTO import belongs in the generic capacity authority.
        try:
            kind = 'worker' if reader.allocation_id is not None else 'controller'
            selected = reader.allocation_id if kind == 'worker' else reader.controller_id
            if (reader.allocation_id is None) == (reader.controller_id is None):
                raise ValueError('ambiguous reader')
            for value in (selected, reader.boot_id):
                identifier(value)
            result = {'identity': [kind, selected, reader.boot_id, reader.process_key],
                      'sharing_domain': reader.sharing_domain, 'host_id': reader.host_id}
            document(result, 2048)
            from .process_observation import transport_process_identity
            transport_process_identity(reader.process_key)
            return spec_hash(result['identity']), result
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise ResourceError('INVALID_SPEC', 'invalid observed transport reader') from error

    def _write_transport_record(self, record):
        try:
            document(record, 8192)
        except ResourceError as error:
            raise ResourceError('CAPACITY_PENDING', 'transport reader metadata exceeds original record budget',
                                retriable=True) from error
        _save_atomic(self._records / (record['allocation_id'] + '.json'), record)

    def bind_transport_reader(self, producer_id, reader, *, deadline):
        """Retain the original allocation before its shared body or probe can escape.

        The caller authenticates the pair and closes it before submitting drain
        evidence. This ledger independently checks visible births and preserves
        the dependency across controller failure. It grants no business work.
        """
        from .process_observation import (transport_process_alive, transport_process_identity,
                                          transport_sharing_domain, visibility)
        from .process_unit import _live
        identifier(producer_id)
        key, entry = self._transport_reader(reader)
        fd = self._lock(deadline=deadline)
        try:
            record = self._read(producer_id)
            if record is None or record['state'] != 'BOUND' or record.get('identity') is None:
                raise ResourceError('INVALID_SPEC', 'transport producer requires an original live allocation')
            origin = record.get('origin') or {}
            visible = visibility()
            birth, _ = transport_process_identity(reader.process_key)
            same_process = all(record['identity'].get(name) == value for name, value in birth.items())
            if ({name: origin.get(name) for name in visible} != visible
                    or not same_process and entry['sharing_domain'] != transport_sharing_domain()
                    or not _live(record['identity']['pid'], record['identity']['start'])
                    or not transport_process_alive(reader.process_key)):
                raise ResourceError('CLEANUP_UNCONFIRMED', 'transport pair births or visibility are unconfirmed')
            if entry['identity'][0] == 'worker':
                receiver = self._read(reader.allocation_id)
                if (receiver is None or receiver['state'] != 'BOUND'
                        or receiver.get('identity') is None
                        or any(receiver['identity'].get(name) != value for name, value in birth.items())):
                    raise ResourceError('INVALID_SPEC', 'reader differs from its original physical allocation')
            closed = record.get('transport_closed', {})
            if key in closed:
                raise ResourceError('INVALID_SPEC', 'closed transport pair cannot reopen within the same birth')
            readers = record.get('transport_readers', {})
            if key in readers:
                if readers[key] != entry:
                    raise ResourceError('INVALID_SPEC', 'transport pair changed its original description')
                return
            record['transport_readers'] = {**readers, key: entry}
            self._write_transport_record(record)
        finally:
            os.close(fd)

    def release_transport_reader(self, producer_id, reader, *, cleanup_evidence, deadline):
        """Close a pair only after both sides reject new borrows and have drained.

        The original cleanup evidence binds the producer's physical identity,
        reader's endpoint identity and the two actual transport close receipts.
        Unknown delivery or a live view retains the original allocation charge.
        """
        identifier(producer_id)
        key, entry = self._transport_reader(reader)
        if (type(cleanup_evidence) is not dict
                or set(cleanup_evidence) != {'confirmed', 'evidence_ref', 'identity'}
                or cleanup_evidence['confirmed'] is not True
                or type(cleanup_evidence['evidence_ref']) is not str
                or not cleanup_evidence['evidence_ref']):
            raise ResourceError('CLEANUP_UNCONFIRMED', 'transport close lacks authenticated drain evidence')
        document(cleanup_evidence, 4096)
        fd = self._lock(deadline=deadline)
        try:
            record = self._read(producer_id)
            if record is None:
                raise ResourceError('INVALID_SPEC', 'transport producer allocation is unknown')
            expected = {'producer': record['identity'], 'reader': entry['identity'], 'pair_closed': True}
            if cleanup_evidence['identity'] != expected:
                raise ResourceError('CLEANUP_UNCONFIRMED', 'transport close names another pair or live borrow')
            proof = spec_hash(cleanup_evidence)
            closed = record.get('transport_closed', {})
            if key in closed:
                if closed[key] != proof:
                    raise ResourceError('CLEANUP_UNCONFIRMED', 'transport close differs from original receipt')
                return
            if record.get('transport_readers', {}).get(key) != entry:
                raise ResourceError('CLEANUP_UNCONFIRMED', 'transport close has no original reader dependency')
            record['transport_readers'] = dict(record['transport_readers'])
            del record['transport_readers'][key]
            record['transport_closed'] = {**closed, key: proof}
            self._write_transport_record(record)
        finally:
            os.close(fd)

    def release(self, allocation_id, cleanup_evidence, *, deadline=None):
        """Exit, kill request, or a vanished PID alone never releases capacity."""
        identifier(allocation_id)
        if type(cleanup_evidence) is not dict or set(cleanup_evidence) != {"confirmed", "evidence_ref", "identity"}:
            raise ResourceError("INVALID_SPEC", "cleanup evidence key set is unsupported")
        fd = self._lock(deadline=deadline)
        try:
            record = self._read(allocation_id)
            if record is None:
                raise ResourceError("INVALID_SPEC", "release needs a known reservation", allocation_id=allocation_id)
            if record["state"] == "RELEASED":
                if cleanup_evidence["confirmed"] and record.get("release_evidence") == cleanup_evidence["evidence_ref"]:
                    return {"allocation_id": allocation_id, "state": "RELEASED", "idempotent": True}
                raise ResourceError("CLEANUP_UNCONFIRMED", "released allocation lacks matching evidence",
                                    allocation_id=allocation_id)
            if not cleanup_evidence["confirmed"] or not cleanup_evidence["evidence_ref"]:
                raise ResourceError("CLEANUP_UNCONFIRMED", "exit evidence is not confirmed; capacity stays charged",
                                    allocation_id=allocation_id, retriable=True)
            if record["identity"] is not None and cleanup_evidence["identity"] != record["identity"]:
                raise ResourceError("CLEANUP_UNCONFIRMED", "cleanup evidence belongs to another physical identity",
                                    allocation_id=allocation_id)
            from .process_observation import transport_process_alive
            for reader in record.get('transport_readers', {}).values():
                try:
                    alive = transport_process_alive(reader['identity'][3])
                except (OSError, ValueError, KeyError):
                    alive = True  # Unobservable is not proof of exit.
                if alive:
                    raise ResourceError('CLEANUP_UNCONFIRMED', 'shared transport still has a possible live reader',
                                        allocation_id=allocation_id, retriable=True)
            record.pop('transport_readers', None)
            record.pop('transport_closed', None)
            record["state"] = "RELEASED"
            record["release_evidence"] = cleanup_evidence["evidence_ref"]
            record["released_ms"] = int(time.time() * 1000)
            self._write_transport_record(record)
            return {"allocation_id": allocation_id, "state": "RELEASED", "idempotent": False}
        finally:
            os.close(fd)

    def snapshot(self):
        fd = self._lock()
        try:
            active = self._active()
            return {"charged": self._charged(active), "capacity": dict(self.capacity),
                    "active": [self._view(r) for r in active]}
        finally:
            os.close(fd)

    def live_records(self, *, deadline=None):
        """Complete live records, including each one's origin, for the provider
        that proves physical exits. A copy: the ledger remains the only writer."""
        fd = self._lock(deadline=deadline)
        try:
            return self._active(deadline=deadline)
        finally:
            os.close(fd)

    def record(self, allocation_id, *, deadline=None):
        identifier(allocation_id)
        fd = self._lock(deadline=deadline)
        try:
            return self._read(allocation_id)
        finally:
            os.close(fd)

    def reservation_view(self, allocation_id, *, deadline=None):
        identifier(allocation_id)
        fd = self._lock(deadline=deadline)
        try:
            record = self._read(allocation_id)
            return None if record is None else self._view(record)
        finally:
            os.close(fd)


from .allocation_scratch import allocation_temporary_file
