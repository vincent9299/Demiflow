"""The original Local physical provider behind a fenced native host session."""

from __future__ import annotations

from contextlib import contextmanager, closing
from dataclasses import asdict
import ctypes
import fcntl
import json
import os
import socket
from pathlib import Path
import sys
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.envelope import check_grant
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity
from demiflow.execution.hosts.capacity import local_capacity
from demiflow.execution.hosts.remote_session import (
    HostRunIdentity, MAX_OPERATION_MS, _DIGEST, _data_address, _fields, _identifier, _remaining, _valid,
)
from demiflow.execution.storage.objects import RunArtifactStore, _no_symlink
from demiflow.resources.capacity import LocalCapacityPool
from demiflow.resources.contracts import ResourceError, parse_plan
from demiflow.resources.local import LocalResourceProvider
from demiflow.resources.evidence import read_evidence_file
from demiflow.resources.process_observation import unit_lock_status
from demiflow.resources.process_unit import ManagedProcessUnit

WORKER_ARGV = (sys.executable, "-B", "-m", "demiflow.execution.hosts.worker_bootstrap")
_GRANT_FIELDS = ("grant_id", "run_id", "attempt", "fence", "scope_id", "allocation_id", "boot_id",
                 "controller_epoch", "expires_at_ms")
_RECORD_BYTES = 8192
_MAX_SESSION_UNITS = 64
_MAX_LEGACY_ENTRIES = 512


def _read_record(path):
    try:
        raw = read_evidence_file(path)
        return json.loads(raw) if raw is not None else None
    except (ValueError, RuntimeError, OSError, ResourceError) as exc:
        raise DataflowError("RESOURCE_INFEASIBLE", "Cannot read native host binding") from exc


@contextmanager
def _session_lock(root, deadline):
    fd = os.open(root / "controller.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        while True:
            duration = _remaining(deadline)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                time.sleep(min(duration, .01))
        yield
    finally:
        os.close(fd)


class RemoteRunRoots:
    """Read deployment-selected run directories from a trusted, preinstalled registry."""

    def __init__(self, shared_root, bindings_root):
        self.shared_root = Path(shared_root)
        self.bindings_root = Path(bindings_root)
        for root in (self.shared_root, self.bindings_root):
            if not root.is_absolute() or not root.is_dir():
                raise DataflowError("INVALID_CONTRACT", "Native host deployment roots must be existing absolute directories")
            _no_symlink(root)

    def resolve(self, run_id):
        _identifier(run_id)
        binding = _read_record(self.bindings_root / (run_id + ".json"))
        if binding is None:
            raise DataflowError("FENCED", "Native host deployment has no admitted run binding")
        fields = ("run", "relative_run", "store_id")
        unstarted = None
        if "unstarted_hosts" in binding:
            fields += ("unstarted_hosts",)
            unstarted = binding["unstarted_hosts"]
            if (type(unstarted) is not list or len(unstarted) > 64
                    or any(not _valid(_DIGEST, item) for item in unstarted)
                    or sorted(set(unstarted)) != unstarted):
                raise DataflowError("INVALID_CONTRACT", "Invalid unstarted native host proof")
            unstarted = frozenset(unstarted)
        _fields(binding, fields)
        declaration = binding["run"]
        _fields(declaration, HostRunIdentity.__dataclass_fields__)
        run = asdict(HostRunIdentity(**declaration))
        if run["run_id"] != run_id:
            raise DataflowError("FENCED", "Native host deployment run identity differs")
        relative = binding["relative_run"]
        if type(relative) is not str or not 0 < len(relative) <= 1024:
            raise DataflowError("INVALID_CONTRACT", "Invalid deployment run directory")
        parts = relative.split("/")
        if any(part in ("", ".", "..") or "\\" in part for part in parts):
            raise DataflowError("INVALID_CONTRACT", "Deployment run directory must stay inside the shared root")
        directory = self.shared_root.joinpath(*parts)
        store_id = _identifier(binding["store_id"])
        root = directory / ".dataflow-store"
        _no_symlink(root)
        if not root.is_dir():
            raise DataflowError("RESOURCE_INFEASIBLE", "Native host deployment shared artifact directory is unavailable")
        return run, (directory, root, store_id), unstarted


class _InterfaceAddress(ctypes.Structure):
    pass


_InterfacePointer = ctypes.POINTER(_InterfaceAddress)
_InterfaceAddress._fields_ = [
    ("next", _InterfacePointer), ("name", ctypes.c_char_p),
    ("flags", ctypes.c_uint), ("address", ctypes.c_void_p),
]


def _owns_ipv4(address):
    # Linux getifaddrs reports every address, including secondary assignments.
    # A bind alone can succeed for a foreign address with ip_nonlocal_bind.
    wanted = socket.inet_aton(address)
    libc = ctypes.CDLL(None, use_errno=True)
    get = libc.getifaddrs
    get.argtypes, get.restype = [ctypes.POINTER(_InterfacePointer)], ctypes.c_int
    free = libc.freeifaddrs
    free.argtypes, free.restype = [_InterfacePointer], None
    head = _InterfacePointer()
    if get(ctypes.byref(head)) != 0:
        raise DataflowError("RESOURCE_INFEASIBLE", "Native host interface addresses are unavailable")
    try:
        current = head
        for _ in range(4096):
            if not current:
                return False
            entry = current.contents
            if (entry.address and ctypes.c_ushort.from_address(entry.address).value == socket.AF_INET
                    and ctypes.string_at(entry.address + 4, 4) == wanted):
                return True
            current = entry.next
        raise DataflowError("RESOURCE_INFEASIBLE", "Native host interface inventory exceeds its probe bound")
    finally:
        free(head)


def _verified_data_ipv4(value):
    address = _data_address(value)
    if not _owns_ipv4(address):
        raise DataflowError("RESOURCE_INFEASIBLE", "Native data IPv4 is not assigned to this host")
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind((address, 0))
    except OSError as exc:
        raise DataflowError("RESOURCE_INFEASIBLE", "Native data IPv4 is not usable by this host") from exc
    return address


class RemoteResources:
    """Retain only host-side binding and process evidence in original unit directories."""

    def __init__(self, roots, run, observed, *, argv=WORKER_ARGV, connector=None,
                 data_ipv4=None, transport_domain=None):
        self.roots = roots
        self.run = run
        self.observed = observed
        published, _, _ = roots.resolve(run["run_id"])
        domain, self.capacity = local_capacity()
        self.pool_root = domain / "capacity"
        unit_root = domain / "remote-units" / run["run_id"]
        if published != run and not unit_root.is_dir():
            raise DataflowError("FENCED", "Native host has no original controller for this run binding")
        self.unit = ManagedProcessUnit(unit_root)
        if data_ipv4 is None and transport_domain is None:
            self.data_ipv4, self.transport_domain = None, None
        else:
            self.data_ipv4 = _verified_data_ipv4(data_ipv4)
            self.transport_domain = _identifier(transport_domain)
        self.argv = tuple(argv)
        self.connector = connector
        self.provider = None
        self._owned = {}
        self._control_readers = {}
        self._control_timeouts = {}
        self._controller = {"run": self.run, "host_id": observed.host_id, "host_boot": observed.boot_id}

    @contextmanager
    def opened(self, deadline):
        with _session_lock(self.unit.root, deadline):
            published, location, self._unstarted_hosts = self.roots.resolve(self.run["run_id"])
            self.directory, self.artifact_root, self.store_id = location
            self._storage = identity(["native-run-storage-v1", str(self.directory), self.store_id])
            marker = _read_record(self.unit.root / "controller.json")
            self._open_controller(marker, published, deadline)
            try:
                yield self
            finally:
                self._cleanup_owned()

    def _controller_state(self, previous_closure=None):
        return {"version": 2, "controller": self._controller, "deployment": self.observed.deployment_id,
                "storage": self._storage, "phase": "ACTIVE", "units": [], "issued": 0,
                "retired": 0, "retirement_digest": identity(["native-retirements-v1", self._controller]),
                "closure": None, "previous_closure": previous_closure}

    def _save_controller(self, state):
        self.unit.persist_provider_binding(state)
        self._state = state

    @staticmethod
    def _closure(state):
        return identity(["native-attempt-closed-v1", {key: state[key] for key in
                        ("controller", "deployment", "storage", "issued", "retired",
                         "retirement_digest", "previous_closure")}])

    def _close_controller(self):
        state = {**self._state, "phase": "CLOSED"}
        self._save_controller({**state, "closure": self._closure(state)})

    def _open_controller(self, marker, published, deadline):
        if marker is None:
            if self.run != published:
                raise DataflowError("FENCED", "Native host deployment run fence differs")
            may_initialize = (self.run["attempt"] == 1 if self._unstarted_hosts is None
                              else self.observed.host_id in self._unstarted_hosts)
            if not may_initialize:
                raise DataflowError("UNKNOWN_EFFECT", "Prior native host controller evidence is missing")
            # Only a virgin root establishes an empty first controller.
            with os.scandir(self.unit.root) as entries:
                if any(entry.name != "controller.lock" for entry in entries):
                    raise DataflowError("UNKNOWN_EFFECT", "Native host controller evidence is missing")
            self._require_no_live_capacity(deadline)
            self._save_controller(self._controller_state())
            self.recovery_only = False
            return
        if type(marker) is dict and set(marker) == {"run", "host_id", "host_boot"}:
            if marker != self._controller or self.run != published:
                raise DataflowError("FENCED", "Original native host binding is required to audit legacy resources")
            self._migrate_controller(deadline)
            self.recovery_only = True
            return

        original = self._verify_controller(marker)
        self._state = marker
        if self.run == original:
            if published != self.run and published["attempt"] <= self.run["attempt"]:
                raise DataflowError("FENCED", "Native host deployment run fence differs")
            self.recovery_only = published != self.run or marker["issued"] > 0 or marker["phase"] == "CLOSED"
            return
        if self.run != published or self.run["attempt"] <= original["attempt"]:
            raise DataflowError("FENCED", "Native host attempt is not newer than its original binding")
        if marker["units"]:
            raise DataflowError("UNKNOWN_EFFECT", "Original native host attempt has no confirmed closure")
        self._require_no_live_capacity(deadline)
        _remaining(deadline)
        if marker["phase"] != "CLOSED":
            # A complete and explicitly empty durable index proves that all
            # original units have already retired, including after Driver loss.
            self._close_controller()
        _remaining(deadline)
        self._save_controller(self._controller_state(previous_closure=self._state["closure"]))
        self.recovery_only = False

    def _verify_controller(self, marker):
        _fields(marker, self._controller_state().keys())
        controller = marker["controller"]
        _fields(controller, self._controller.keys())
        _fields(controller["run"], HostRunIdentity.__dataclass_fields__)
        original = asdict(HostRunIdentity(**controller["run"]))
        if (original["run_id"] != self.run["run_id"] or controller["host_id"] != self.observed.host_id
                or controller["host_boot"] != self.observed.boot_id
                or marker["deployment"] != self.observed.deployment_id or marker["storage"] != self._storage):
            raise DataflowError("FENCED", "Native host controller differs from its original deployment, boot or store")
        units = marker["units"]
        if (type(marker["version"]) is not int or marker["version"] != 2
                or marker["phase"] not in ("ACTIVE", "CLOSED")
                or any(type(marker[key]) is not int or marker[key] < 0 for key in ("issued", "retired"))
                or type(units) is not list or len(units) > _MAX_SESSION_UNITS
                or not _valid(_DIGEST, marker["retirement_digest"])
                or (marker["previous_closure"] is not None and not _valid(_DIGEST, marker["previous_closure"]))):
            raise DataflowError("UNKNOWN_EFFECT", "Native host controller evidence is invalid")
        entries = set()
        for unit in units:
            if type(unit) is not list or len(unit) != 2:
                raise DataflowError("UNKNOWN_EFFECT", "Native host unit index is invalid")
            entries.add(tuple(_identifier(item) for item in unit))
        if (len(entries) != len(units) or marker["issued"] != marker["retired"] + len(units)
                or marker["phase"] == "CLOSED" and (entries or marker["closure"] != self._closure(marker))
                or marker["phase"] == "ACTIVE" and marker["closure"] is not None):
            raise DataflowError("UNKNOWN_EFFECT", "Native host controller closure is invalid")
        return original

    def check_binding(self):
        published, location, self._unstarted_hosts = self.roots.resolve(self.run["run_id"])
        if location != (self.directory, self.artifact_root, self.store_id):
            raise DataflowError("FENCED", "Native host run storage binding changed")
        if published != self.run:
            if published["attempt"] <= self.run["attempt"]:
                raise DataflowError("FENCED", "Native host deployment run fence differs")
            self.recovery_only = True

    def _migration_units(self):
        count = 0
        with os.scandir(self.unit.root) as scopes:
            for scope in scopes:
                count += 1
                if count > _MAX_LEGACY_ENTRIES:
                    raise DataflowError("BUDGET_EXCEEDED", "Legacy native host unit audit exceeds its bound")
                if scope.name in ("controller.lock", "controller.json", "controller.json.tmp"):
                    continue
                if not scope.is_dir(follow_symlinks=False):
                    raise DataflowError("UNKNOWN_EFFECT", "Legacy native host scope evidence is invalid")
                with os.scandir(scope.path) as allocations:
                    for allocation in allocations:
                        count += 1
                        if count > _MAX_LEGACY_ENTRIES:
                            raise DataflowError("BUDGET_EXCEEDED", "Legacy native host unit audit exceeds its bound")
                        if not allocation.is_dir(follow_symlinks=False):
                            raise DataflowError("UNKNOWN_EFFECT", "Legacy native host unit evidence is invalid")
                        yield _identifier(scope.name), _identifier(allocation.name)

    def _migrate_controller(self, deadline):
        state = self._controller_state()
        provider = self._provider(deadline)
        for scope, allocation in self._migration_units():
            _remaining(deadline)
            _, record = self._record(scope, allocation)
            if record is None:
                raise DataflowError("UNKNOWN_EFFECT", "Original native host unit binding is missing")
            state["issued"] += 1
            if self._closed_proof(provider, scope, allocation, record):
                state["retired"] += 1
                state["retirement_digest"] = self._retirement_digest(state, record)
            else:
                state["units"].append([scope, allocation])
                if len(state["units"]) > _MAX_SESSION_UNITS:
                    raise DataflowError("BUDGET_EXCEEDED", "Legacy unresolved native unit count exceeds its bound")
        indexed = {str(self.unit.directory(scope, allocation)) for scope, allocation in state["units"]}
        if not self._live_capacity_directories(deadline) <= indexed:
            raise DataflowError("UNKNOWN_EFFECT", "Legacy native host has an unindexed physical reservation")
        self._save_controller(state)

    def _live_capacity_directories(self, deadline):
        if not self.pool_root.is_dir():
            return set()
        run_units = set()
        for record in self._provider(deadline).pool.live_records():
            _remaining(deadline)
            directory = (record.get("origin") or {}).get("directory")
            if type(directory) is str and Path(directory).is_relative_to(self.unit.root):
                run_units.add(directory)
        return run_units

    def _require_no_live_capacity(self, deadline):
        if self._live_capacity_directories(deadline):
            raise DataflowError("UNKNOWN_EFFECT", "Native host has an original physical reservation")

    @staticmethod
    def _retirement_digest(state, record):
        return identity(["native-unit-retired-v1", state["retirement_digest"], record["scope"],
                         record["allocation"], record["worker_boot"], record["spec_hash"],
                         record["cleanup_evidence"]])

    def _index_unit(self, scope, allocation):
        key = [scope, allocation]
        if key not in self._state["units"]:
            if len(self._state["units"]) >= _MAX_SESSION_UNITS:
                raise DataflowError("BUDGET_EXCEEDED", "Unresolved native host allocation count exceeds its bound")
            self._save_controller({**self._state, "units": [*self._state["units"], key],
                                   "issued": self._state["issued"] + 1})

    def _unindex_unit(self, scope, allocation, record):
        key = [scope, allocation]
        if key in self._state["units"]:
            self._save_controller({**self._state, "units": [unit for unit in self._state["units"] if unit != key],
                "retired": self._state["retired"] + 1,
                "retirement_digest": self._retirement_digest(self._state, record)})

    def _closed_proof(self, provider, scope, allocation, record):
        reference = record.get("cleanup_evidence")
        if record.get("state") != "closed" or type(reference) is not str:
            return False
        directory = self.unit.directory(scope, allocation)
        capacity = provider.pool.record(allocation)
        if capacity is not None and (
                capacity["state"] != "RELEASED" or capacity["spec_hash"] != record["spec_hash"]
                or capacity.get("origin", {}).get("directory") != str(directory)):
            return False
        process = _read_record(directory / "process.json")
        if process is None:
            # Only the explicit original Local no-spawn outcome can prove
            # this case. A missing birth record alone carries no evidence.
            if (reference != "never-spawned:" + allocation or record.get("phase") not in ("PENDING", "FAILED")
                    or (capacity is not None and capacity["identity"] is not None)):
                return False
            try:
                return unit_lock_status(directory / "unit.lock") == "released"
            except FileNotFoundError:
                return True
        if (capacity is None or process.get("spec_hash") != record["spec_hash"]
                or capacity["identity"] != process.get("identity") or capacity.get("release_evidence") != reference):
            return False
        evidence = provider.resolve_evidence(scope, allocation, reference)
        if evidence is None:
            return False
        if reference == self.unit.evidence_ref(scope, allocation, "cleanup.json"):
            return all(evidence.get(key) is True for key in
                       ("unit_stopped", "birth_identity_gone", "descendants_empty"))
        # The same Local provider can retire its own observed release record.
        return evidence.get("identity") == capacity["identity"] and evidence.get("state") == "RELEASED"

    def _finish_attempt(self, deadline):
        if self._state["units"]:
            provider = self._provider(deadline)
            for scope, allocation in tuple(self._state["units"]):
                _remaining(deadline)
                _, record = self._record(scope, allocation)
                if record is not None and self._closed_proof(provider, scope, allocation, record):
                    self._unindex_unit(scope, allocation, record)
        if self._state["units"]:
            raise DataflowError("UNKNOWN_EFFECT", "Original native host allocations still lack confirmed retirement")
        self._require_no_live_capacity(deadline)
        _remaining(deadline)
        if self._state["phase"] != "CLOSED":
            self._close_controller()
        self.recovery_only = True
        return {"closure": self._state["closure"], "retired": self._state["retired"]}

    def _provider(self, deadline):
        pool = LocalCapacityPool(self.pool_root, capacity=self.capacity, deadline=deadline)
        if self.provider is None:
            self.provider = LocalResourceProvider(pool, self.unit, control=self.connector)
        else:
            self.provider.pool = pool
        return self.provider

    def _request(self, scope, request):
        parsed = parse_plan({"scope_id": scope, "desired_workers": [request]}, max_workers=1).desired_workers[0]
        if (tuple(parsed.launch.argv) != self.argv or parsed.launch.entrypoint != "demiflow-worker"
                or parsed.launch.bootstrap_ref != "bootstrap-ref" or parsed.launch.access_refs
                or any(ref["location"] != f"store://{self.store_id}/{ref['digest']}"
                       for ref in parsed.launch.artifact_refs.values())):
            raise DataflowError("FENCED", "Native worker launch differs from its fixed deployment entry")
        return parsed

    def _grant(self, grant_ref, scope, allocation, worker_boot, bounds, deadline):
        _fields(grant_ref, ArtifactRef.__dataclass_fields__)
        ref = ArtifactRef(**grant_ref)
        if (ref.store_id != self.store_id or ref.key != ref.digest or ref.media_type != "application/json"
                or not 0 < ref.size_bytes <= _RECORD_BYTES):
            raise DataflowError("FENCED", "Native worker grant is outside the admitted run store")
        with closing(RunArtifactStore(root=self.artifact_root, store_id=self.store_id,
                                      journal=None, bounds=bounds, readonly=True)) as store:
            observed = json.loads(b"".join(store.read(ref, max_bytes=_RECORD_BYTES)))
        _remaining(deadline)
        try:
            grant = {key: observed[key] for key in _GRANT_FIELDS}
            check_grant(grant, controller_epoch=self.run["attempt"], allocation_id=allocation,
                        boot_id=worker_boot, now_ms=int(time.time() * 1000))
        except (KeyError, TypeError, ProtocolError) as exc:
            raise DataflowError("FENCED", "Native worker grant does not authorize this allocation") from exc
        if (grant["run_id"], grant["attempt"], grant["fence"], grant["scope_id"]) != (
                self.run["run_id"], self.run["attempt"], self.run["fence"], scope):
            raise DataflowError("FENCED", "Native worker grant does not authorize this run and scope")
        return grant

    def _binding_path(self, scope, allocation):
        return self.unit.directory(scope, allocation) / "remote-binding.json"

    def _record(self, scope, allocation):
        path = self._binding_path(scope, allocation)
        record = _read_record(path)
        if record is not None and (record.get("controller") != self._controller
                                   or record.get("scope") != scope or record.get("allocation") != allocation):
            raise DataflowError("FENCED", "Native worker binding identity differs")
        return path, record

    def _observe(self, provider, scope, allocation, record):
        if record is None:
            return {**provider._observation(scope, allocation, "REQUESTED", "STALE_UNKNOWN"),
                    "physical_identity": None, "worker_boot_id": None}
        if record.get("state") == "never_admitted":
            observation = provider._observation(
                scope, allocation, "TERMINATED", "FRESH", cleanup="CONFIRMED",
                evidence_ref=record["cleanup_evidence"])
            return {**observation, "boot_id": record["worker_boot"], "physical_identity": None,
                    "worker_boot_id": record["worker_boot"]}
        prior = _read_record(self.unit.directory(scope, allocation) / "process.json")
        if prior is not None and prior.get("spec_hash") != record["spec_hash"]:
            raise DataflowError("FENCED", "Native worker process belongs to a different spec")
        found = self.unit.inspect(scope, allocation, process=provider._spawned.get(allocation))
        phase, freshness = found["phase"], found["observation"]
        if prior is None:
            if record.get("state") == "armed" or record.get("phase") == "RUNNING":
                phase, freshness = "STARTING", "STALE_UNKNOWN"
            elif record.get("state") == "closed":
                phase = "TERMINATED"
                found["evidence_ref"] = record["cleanup_evidence"]
            else:
                phase = record.get("phase", phase)
        transport = None
        if phase == 'RUNNING' and freshness == 'FRESH' and found['identity'] is not None:
            from demiflow.execution.hosts.transport_identity import observed_transport_facts
            try:
                transport = observed_transport_facts(found['identity'])
            except (OSError, DataflowError) as error:
                if isinstance(error, DataflowError) and error.code != 'FENCED':
                    raise
                # /proc capabilities can disappear after the first live-birth
                # observation. Only the original unit may prove termination;
                # a failed namespace read itself never refunds an allocation.
                found = self.unit.inspect(scope, allocation, process=provider._spawned.get(allocation))
                phase, freshness = found['phase'], found['observation']
                if phase == 'RUNNING':
                    freshness = 'STALE_UNKNOWN'
        observation = provider._observation(scope, allocation, phase, freshness, identity=found["identity"],
            evidence_ref=found["evidence_ref"], effective=record["effective"])
        observation["boot_id"] = record["worker_boot"]
        result = {**observation, "physical_identity": found["identity"], "worker_boot_id": record["worker_boot"]}
        if transport is not None:
            result['transport_facts'] = transport
        return result

    def _launch_context(self, context, grant):
        if self.connector is None:
            if context is not None:
                raise DataflowError("INVALID_CONTRACT", "This fixed resource entry has no Worker control connector")
            return None
        allowed = {"entrypoint", "bounds", "limits", "code_pin", "assignment", "recovery_image_ref",
                   "source_domains", "store_domains", "reclamation_binding"}
        required = allowed - {"recovery_image_ref"}
        if (type(context) is not dict or not required <= context.keys() or context.keys() - allowed
                or context["entrypoint"] != "dataflow_worker_v3"):
            raise DataflowError("INVALID_CONTRACT", "Native Worker launch context requires the fixed v3 carrier")
        if type(context["limits"]) is not dict or not context["limits"]:
            raise DataflowError("INVALID_CONTRACT", "Native worker launch requires original run limits")
        try:
            Bounds(**context["bounds"])
        except TypeError as exc:
            raise DataflowError("INVALID_CONTRACT", "Native worker launch bounds differ") from exc
        _fields(context["assignment"], ("ref",))
        carriers = [context["assignment"]["ref"]]
        if "recovery_image_ref" in context:
            carriers.append(context["recovery_image_ref"])
        for value in carriers:
            _fields(value, ArtifactRef.__dataclass_fields__)
            ref = ArtifactRef(**value)
            if ref.store_id != self.store_id or ref.key != ref.digest:
                raise DataflowError("FENCED", "Native worker launch carrier is outside the admitted run store")
        result = {"directory": str(self.directory), **{key: grant[key] for key in
                ("run_id", "scope_id", "allocation_id", "boot_id", "controller_epoch")},
                "capabilities": ["cpu-map", "stream"], "grant": grant,
                "artifact_digest_observed": context["code_pin"],
                "dataflow_v3": {**context, "host_id": self.observed.host_id,
                    "cache": str(self.directory / "worker-cache"), "store_root": str(self.artifact_root),
                    "store_id": self.store_id}}
        if self.data_ipv4 is not None:
            result["dataflow_v3"]["peer_bind_host"] = _verified_data_ipv4(self.data_ipv4)
        from demiflow.execution.hosts.worker_bootstrap import _validate_v3_launch
        _validate_v3_launch(result)
        return result

    def invoke(self, operation, body, *, bounds, deadline):
        self.check_binding()
        if operation == "finish_attempt":
            _fields(body, ())
            return self._finish_attempt(deadline)
        if operation == "describe_host":
            _fields(body, ())
            address = _verified_data_ipv4(self.data_ipv4) if self.data_ipv4 is not None else None
            _remaining(deadline)
            return {"cpu_millis": self.capacity["cpu_millis"], "memory_bytes": self.capacity["memory_bytes"],
                    "data_ipv4": address, "transport_domain": self.transport_domain}
        provider = self._provider(deadline)
        scope = _identifier(body.get("scope_id") if type(body) is dict else None)
        if operation=='probe_unit_exit':
            from demiflow.resources.process_observation import unit_lock_status
            from demiflow.resources.process_unit import _live
            from demiflow.resources.local import _provider_uid
            _fields(body,('scope_id','allocation_id','worker_boot_id','provider_uid','complete_zero'))
            if type(body['complete_zero']) is not bool:
                raise DataflowError('INVALID_CONTRACT','Original unit coverage must be explicit')
            allocation=_identifier(body['allocation_id'])
            _,record=self._record(scope,allocation)
            if record is None or record['worker_boot']!=body['worker_boot_id']:
                raise DataflowError('FENCED','Original unit probe lost its native Worker binding')
            if record['state']=='never_admitted' and body['provider_uid'] is None:
                return {'confirmed':True}
            directory=self.unit.directory(scope,allocation)
            physical=_read_record(directory/'process.json')
            if physical is None:
                return {'confirmed':False}
            original=physical['identity']
            if physical['spec_hash']!=record['spec_hash'] or body['provider_uid']!=_provider_uid(original):
                raise DataflowError('FENCED','Original unit probe differs from its provider birth')
            gone=not _live(original['pid'],original['start'])
            released=gone and (body['complete_zero'] or unit_lock_status(directory/'unit.lock',original['unit'])=='released')
            return {'confirmed':released}
        if operation == 'verify_child_process':
            from ..contracts.dataflow import Bounds
            from ..contracts.worker_process import decode_child_process_fact, child_process_birth_digest
            from .child_facts import verify_local_child
            _fields(body,('scope_id','allocation_id','worker_boot_id','provider_uid','intent_id','birth','exit_proof','bounds'))
            allocation=_identifier(body['allocation_id'])
            _,record=self._record(scope,allocation)
            if record is None or record['worker_boot']!=body['worker_boot_id']:
                raise DataflowError('FENCED','Child probe lost the original native Worker birth')
            observed=self._observe(provider,scope,allocation,record)
            if observed['provider_uid']!=body['provider_uid']:
                raise DataflowError('FENCED','Child probe differs from its original native provider birth')
            fact_bounds=Bounds(**body['bounds'])
            birth=decode_child_process_fact(body['birth'],bounds=fact_bounds) if body['birth'] is not None else None
            proof=decode_child_process_fact(body['exit_proof'],bounds=fact_bounds) if body['exit_proof'] is not None else None
            verify_local_child(self.unit,dict(scope_id=scope,allocation_id=allocation,document=observed),
                intent_id=body['intent_id'],birth=birth,exit_proof=proof,bounds=fact_bounds,deadline=deadline)
            return dict(verified=True,intent_id=body['intent_id'],birth_digest=child_process_birth_digest(birth) if birth is not None else None)
        if operation == "describe_and_normalize":
            _fields(body, ("scope_id", "request"))
            parsed = self._request(scope, body["request"])
            return provider.describe_and_normalize(None, parsed.profile.requirements, parsed.to_dict())
        if operation == "ensure_present":
            return self._present(provider, scope, body, bounds, deadline)
        if operation == "inspect":
            _fields(body, ("scope_id", "allocation_id"))
            allocation = _identifier(body["allocation_id"])
            _, record = self._record(scope, allocation)
            return self._observe(provider, scope, allocation, record)
        if operation == 'transport_reader':
            return self._transport_reader(provider, scope, body, deadline=deadline)
        _fields(body, ("scope_id", "allocation_id", "worker_boot_id", "provider_uid", "operation_id"))
        return self._absent(provider, scope, _identifier(body["allocation_id"]),
                            _identifier(body["worker_boot_id"]), body["provider_uid"],
                            _identifier(body["operation_id"]), deadline)

    def _transport_reader(self, provider, scope, body, *, deadline):
        from demiflow.execution.contracts.transport import endpoint_from_document
        _fields(body, ('scope_id', 'allocation_id', 'worker_boot_id', 'reader',
                       'reader_scope_id', 'cleanup_evidence'))
        allocation, boot = _identifier(body['allocation_id']), _identifier(body['worker_boot_id'])
        _, original = self._record(scope, allocation)
        if original is None or original['worker_boot'] != boot:
            raise DataflowError('FENCED', 'Transport retention names another original Worker')
        reader = endpoint_from_document(body['reader'])
        if reader.host_id != self.observed.host_id:
            raise DataflowError('FENCED', 'Shared reader is outside the original host')
        if reader.allocation_id is not None:
            reader_scope = _identifier(body['reader_scope_id'])
            _, bound = self._record(reader_scope, reader.allocation_id)
            if bound is None or bound['worker_boot'] != reader.boot_id:
                raise DataflowError('FENCED', 'Transport reader names another original Worker')
        elif body['reader_scope_id'] is not None:
            raise DataflowError('FENCED', 'Controller reader cannot claim a Worker scope')
        if body['cleanup_evidence'] is None:
            if self.recovery_only:
                raise DataflowError('FENCED', 'Recovery session cannot install a new reader')
            provider.pool.bind_transport_reader(allocation, reader, deadline=deadline)
        else:
            provider.pool.release_transport_reader(allocation, reader,
                cleanup_evidence=body['cleanup_evidence'], deadline=deadline)
        return {'physical_identity': provider.pool.record(allocation, deadline=deadline)['identity']}

    def _worker_socket(self, scope, allocation, worker_boot, deadline):
        self.check_binding()
        _remaining(deadline)
        for value in (scope, allocation, worker_boot):
            _identifier(value)
        _, record = self._record(scope, allocation)
        if record is None or record["worker_boot"] != worker_boot:
            raise DataflowError("FENCED", "Worker control differs from its original allocation and boot")
        if self.recovery_only or self._owned.get((scope, allocation)) != worker_boot:
            raise DataflowError("FENCED", "This remote session does not own the original Worker control")
        if self.connector is None:
            raise DataflowError("UNSUPPORTED_CAPABILITY", "Native resource entry has no Worker control")
        sock = self.connector.driver_socks.get(allocation)
        if sock is None:
            raise DataflowError("UNKNOWN_EFFECT", "Original Worker control socket is unavailable")
        return sock

    def worker_send(self, scope, allocation, worker_boot, raw, *, deadline):
        from demiflow.execution.hosts.worker_bootstrap import _send_encoded_messages

        sock = self._worker_socket(scope, allocation, worker_boot, deadline)
        timeout = sock.gettimeout()
        try:
            sock.settimeout(_remaining(deadline))
            _send_encoded_messages(sock, (raw,))
        except OSError as exc:
            raise DataflowError("UNKNOWN_EFFECT", "Original Worker control send could not be confirmed") from exc
        finally:
            sock.settimeout(timeout)

    def worker_pull(self, scope, allocation, worker_boot, *, deadline):
        from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader

        sock = self._worker_socket(scope, allocation, worker_boot, deadline)
        reader = self._control_readers.get(allocation)
        if reader is None:
            reader = ControlFrameReader(sock, timeout_s=self._control_timeouts[allocation])
            self._control_readers[allocation] = reader
        try:
            messages = reader.read_ready(max_messages=1)
        except (OSError, ValueError, RecoveryContractError) as exc:
            raise DataflowError("UNKNOWN_EFFECT", "Original Worker control frame could not be confirmed") from exc
        if messages is None:
            return "eof", None
        if not messages:
            return "empty", None
        return "frame", messages[0]

    def _present(self, provider, scope, body, bounds, deadline):
        _fields(body, ("scope_id", "request", "spec_hash", "worker_boot_id", "grant_ref",
                       "operation_id", "launch_context"))
        parsed = self._request(scope, body["request"])
        allocation = parsed.allocation_id
        _identifier(body["worker_boot_id"])
        _identifier(body["operation_id"])
        request = parsed.to_dict()
        normalized = provider.describe_and_normalize(None, parsed.profile.requirements, request)
        if normalized["spec_hash"] != body["spec_hash"]:
            raise DataflowError("FENCED", "Native worker spec digest differs")
        path, existing = self._record(scope, allocation)
        key = {"controller": self._controller, "scope": scope, "allocation": allocation,
               "worker_boot": body["worker_boot_id"], "spec_hash": body["spec_hash"],
               "operation_id": body["operation_id"], "grant_ref": body["grant_ref"],
               "launch_context_digest": identity(body["launch_context"]), "effective": normalized["effective"]}
        retry = False
        if existing is not None:
            if any(existing.get(name) != value for name, value in key.items()):
                raise DataflowError("FENCED", "Native worker request differs from its original operation")
            found = self._observe(provider, scope, allocation, existing)
            # Capacity PENDING was completed without a reservation or a spawn.
            # Only the original live controller may try that same intent again.
            retry = (not self.recovery_only and existing.get("retirement") is None
                     and found["phase"] == "PENDING" and found["observation"] == "FRESH"
                     and provider.pool.record(allocation) is None)
            if not retry:
                return found
        if self.recovery_only:
            raise DataflowError("FENCED", "Recovered native host session can only reconcile original allocations")
        if not retry and len(self._owned) >= _MAX_SESSION_UNITS:
            raise DataflowError("RESOURCE_INFEASIBLE", "Native host session allocation count exceeds its bound")
        grant = self._grant(body["grant_ref"], scope, allocation, body["worker_boot_id"], bounds, deadline)
        provision_ms = min(parsed.provision_deadline_ms, grant["expires_at_ms"] - int(time.time() * 1000),
                           MAX_OPERATION_MS)
        # The request stores a relative provisioning allowance. Preserve its
        # original spec bytes and inherit the caller's remaining durable limit.
        deadline = min(deadline, time.monotonic() + provision_ms / 1000)
        _remaining(deadline)
        provider = self._provider(deadline)
        context = self._launch_context(body["launch_context"], grant)
        if provider.pool.record(allocation) is not None or (not retry and path.parent.exists()):
            raise DataflowError("FENCED", "Native worker allocation already belongs to another binding")
        _remaining(deadline)
        self.check_binding()
        if self.recovery_only:
            raise DataflowError("FENCED", "Recovered native host session can only reconcile original allocations")
        if self._unstarted_hosts is not None and self.observed.host_id in self._unstarted_hosts:
            raise DataflowError("FENCED", "Native Worker launch has no persisted Driver origin")
        self.unit.prepare(scope, allocation, body["spec_hash"])
        self.unit.persist_provider_binding({**key, "state": "armed"}, scope_id=scope, allocation_id=allocation)
        # Index is durable before the Local provider can reserve or spawn.
        self._index_unit(scope, allocation)
        self._owned[(scope, allocation)] = key["worker_boot"]
        if context is not None:
            self.connector.stage(allocation, context)
            self._control_timeouts[allocation] = min(context["dataflow_v3"]["bounds"]["timeout_ms"],
                                                     MAX_OPERATION_MS) / 1000
        observation = provider.ensure_present(allocation, {
            "scope_id": scope, "spec_hash": body["spec_hash"], "request": request,
            "requirements": parsed.profile.requirements,
        }, deadline=deadline)
        if observation["phase"] != "STARTING" or observation["observation"] != "STALE_UNKNOWN":
            self.unit.persist_provider_binding({**key, "state": "observed", "phase": observation["phase"]},
                                               scope_id=scope, allocation_id=allocation)
        return {**observation, "boot_id": key["worker_boot"]}

    def _never_admitted(self, provider, path, scope, allocation, worker_boot, provider_uid, operation_id, deadline):
        unconfirmed = {"allocation_id": allocation, "cleanup": "UNCONFIRMED", "evidence_ref": None,
                       "observed_at_ms": int(time.time() * 1000)}
        if (provider_uid is not None or operation_id is None
                or any(unit[1] == allocation for unit in self._state["units"])):
            return unconfirmed
        try:
            path.parent.lstat()
        except FileNotFoundError:
            pass
        else:
            return unconfirmed
        if provider.pool.record(allocation) is not None:
            return unconfirmed
        _remaining(deadline)
        # The unit binding and controller index both precede reserve/Popen.
        # Persist this cancellation in the same slot before exposing absence.
        # A subsequent launch with the same allocation must see the fence.
        record = {"controller": self._controller, "scope": scope, "allocation": allocation,
                  "worker_boot": worker_boot, "retirement": operation_id, "state": "never_admitted",
                  "cleanup_evidence": "never-spawned:" + allocation,
                  "observed_at_ms": int(time.time() * 1000)}
        path.parent.mkdir(parents=True, exist_ok=False)
        self.unit.persist_provider_binding(record, scope_id=scope, allocation_id=allocation)
        return self._no_spawn_receipt(record)

    @staticmethod
    def _no_spawn_receipt(record):
        return {"allocation_id": record["allocation"], "cleanup": "CONFIRMED",
                "evidence_ref": record["cleanup_evidence"], "observed_at_ms": record["observed_at_ms"]}

    def _absent(self, provider, scope, allocation, worker_boot, provider_uid, operation_id, deadline):
        path, record = self._record(scope, allocation)
        if record is None:
            return self._never_admitted(provider, path, scope, allocation, worker_boot,
                                        provider_uid, operation_id, deadline)
        if record["worker_boot"] != worker_boot:
            raise DataflowError("FENCED", "Native worker cleanup differs from its original worker boot")
        if record.get("state") == "never_admitted":
            if provider_uid is not None or record["retirement"] != operation_id:
                raise DataflowError("FENCED", "Native worker cleanup differs from its original retirement")
            return self._no_spawn_receipt(record)
        observed = self._observe(provider, scope, allocation, record)
        if provider_uid is not None and provider_uid != observed.get("provider_uid"):
            raise DataflowError("FENCED", "Native worker cleanup differs from its recorded process")
        if observed["observation"] == "STALE_UNKNOWN":
            return {"allocation_id": allocation, "cleanup": "UNCONFIRMED", "evidence_ref": observed.get("evidence_ref")}
        if operation_id is not None and record.get("retirement") not in (None, operation_id):
            raise DataflowError("FENCED", "Native worker cleanup differs from its original retirement")
        if operation_id is not None and record.get("retirement") is None:
            record = {**record, "retirement": operation_id}
            self.unit.persist_provider_binding(record, scope_id=scope, allocation_id=allocation)
        physical = observed.get("physical_identity")
        if physical is not None:
            capacity = provider.pool.record(allocation)
            if (capacity is None or capacity["spec_hash"] != record["spec_hash"]
                    or capacity.get("origin", {}).get("directory") != str(path.parent)
                    or capacity["identity"] not in (None, physical)):
                raise DataflowError("FENCED", "Native worker capacity differs from the recorded unit")
            if capacity["state"] != "RELEASED" and capacity["identity"] is None:
                provider.pool.bind_identity(allocation, physical)
        result = provider.ensure_absent({"scope_id": scope, "allocation_id": allocation,
                    "boot_id": worker_boot, "provider_uid": provider_uid},
                    max(1, int(_remaining(deadline) * 1000)), strict_deadline=True)
        if result["cleanup"] == "CONFIRMED":
            closed = {**record, "state": "closed", "cleanup_evidence": result["evidence_ref"]}
            self.unit.persist_provider_binding(closed, scope_id=scope, allocation_id=allocation)
            if not self._closed_proof(provider, scope, allocation, closed):
                return {**result, "cleanup": "UNCONFIRMED"}
            self._unindex_unit(scope, allocation, closed)
            self._owned.pop((scope, allocation), None)
            self._control_readers.pop(allocation, None)
            self._control_timeouts.pop(allocation, None)
        return result

    def _cleanup_owned(self):
        deadline = time.monotonic() + 2
        for (scope, allocation), worker_boot in tuple(self._owned.items()):
            try:
                _remaining(deadline)
                self._absent(self._provider(deadline), scope, allocation, worker_boot, None, None, deadline)
            except (OSError, ResourceError, DataflowError):
                # The durable original unit and capacity reservation remain for explicit reconciliation.
                continue
