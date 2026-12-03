"""RayResourceProvider: Ray Core named-actor hosting (U2/S5, A design §08).

This is the only module inside ``resources/`` that imports Ray (Core only). The
neutral contracts/manager/capacity/process_unit/local modules never load Ray.
Ray Core places and reserves the actor's CPU/memory; the manager only checks the
scope authorization ceiling, so there is no LocalCapacityPool double-charge
(A design §06 single_charge).

The actor host class and the commit transport (actor methods driver->worker plus
a bounded outbox pull worker->driver) live on the execution side and are injected
as ``control`` so this package stays neutral. The provider owns the actor
lifecycle: a named actor with ``max_restarts=0``/``max_task_retries=0`` (host
replacement is a new allocation, never an automatic business replay), explicit
spec_hash/boot verification when ``get_if_exists`` returns an existing instance,
and confirmed death evidence before cleanup is reported (``ray.kill`` called is
not itself confirmation).
"""
import time
from concurrent.futures import Future, TimeoutError as FutureTimeout
from threading import Thread

import ray
from ray.exceptions import GetTimeoutError, RayActorError, ActorDiedError

from .capacity import _check_deadline

from .contracts import (
    ResourceError, identifier, spec_hash, validate_observation, document,
)


def _now_ms():
    return int(time.time() * 1000)


def _remaining(deadline):
    _check_deadline(deadline)
    return deadline - time.monotonic()


def _actor_state(actor_id, *, deadline):
    """Query the exact original actor through Core's GCS with one RPC deadline.

    The private State API's synchronous accessor has no per-call timeout.
    This uses the same Core channel, without a dashboard or a cluster scan.
    """
    from ray._private.gcs_utils import create_gcs_channel
    from ray.core.generated.gcs_service_pb2 import GetActorInfoRequest
    from ray.core.generated.gcs_service_pb2_grpc import ActorInfoGcsServiceStub
    from ray.core.generated.gcs_pb2 import ActorTableData
    node = ray._private.worker.global_worker.node
    with create_gcs_channel(node.gcs_address) as channel:
        response = ActorInfoGcsServiceStub(channel).GetActorInfo(
            GetActorInfoRequest(actor_id=bytes.fromhex(actor_id)), timeout=_remaining(deadline))
    if response.status.code:
        raise ResourceError('PROVIDER_UNAVAILABLE', 'Original Ray actor state is unavailable')
    item = response.actor_table_data
    if not item.actor_id:
        return None
    return {'ActorID': item.actor_id.hex(), 'Name': item.name,
            'State': ActorTableData.ActorState.Name(item.state)}


from .placement_facts import WorkerAuthorityFacts, running_observation


class RayResourceProvider(WorkerAuthorityFacts):
    def __init__(self, control, *, provision_timeout_s=30, device_pool=None, allocation_reader=None, child_inventory=None):
        # Duck-typed execution-side connector: host_class()/launch_spec()/adopt()
        # /close(). Keeping it injected means resources/ never imports execution.
        self._control = control
        self._provision_timeout_s = provision_timeout_s
        # Without a device ledger the provider keeps the exact CPU/memory-only
        # rejection defaults; a configured ledger additively admits logical GPUs
        # (Ray Core num_gpus placement + ledger memory-coexistence accounting).
        self._device_pool = device_pool
        self._actors = {}
        self._validated = set()
        self._owned = set()
        self._never_created = {}
        self._allocation_reader = allocation_reader
        self._deaths = {}
        self._actor_clusters = {}
        self._pending_lookup = None
        self._placement_host_ids = frozenset()
        self._work_authorities = {}
        self._placement_effective = {}
        self._process_units = {}
        self._child_inventory=child_inventory

    def verifies_running_observation(self, scope_id, allocation_id, boot_id, observation, *, work_authority):
        """Use the original validated actor and provider mapping without new RPC."""
        identifier(scope_id)
        if not running_observation(allocation_id, boot_id, observation, work_authority=work_authority):
            return False
        entry = self._actors.get(allocation_id)
        if entry is None or allocation_id not in self._validated or allocation_id in self._deaths:
            return False
        actor, original, owner = entry
        if (owner != scope_id or original['boot_id'] != boot_id
                or observation['provider_uid'] != 'ray-' + original['spec_hash'][:32]):
            raise ResourceError('FENCED', 'Ray observation differs from its original actor birth')
        if observation['effective_resources'] != self._placement_effective.get(allocation_id):
            return False
        if self._control._actors.get(allocation_id) is not actor:
            return False
        return not work_authority or self._work_authorized(scope_id, allocation_id, boot_id, observation)

    def worker_argv(self, host_id):
        """Return this observed Ray deployment's original bootstrap argv."""
        import sys
        if host_id not in self._placement_host_ids:
            raise ResourceError('FENCED', 'Worker host is outside the original observed Ray deployment')
        return (sys.executable, '-B', '-m', 'demiflow.execution.hosts.dataflow_worker_host')

    def _lookup_actor(self, name, *, namespace, deadline):
        """Bound waiting on Core's synchronous lookup, retaining its real owner.

        Core offers no per-call deadline on get_actor. One original lookup may
        outlive this call; retries consume that same result. A different lookup
        cannot accumulate another thread while the original is outstanding.
        """
        _check_deadline(deadline, required=True)
        binding = (self.deployment_binding()['ray_cluster_id'], namespace, name)
        if self._pending_lookup is not None:
            original, future, thread = self._pending_lookup
            if original != binding and future.done() and not thread.is_alive():
                # A completed read-only name query created no resource. Its
                # retirement says nothing about that actor's physical death.
                self._pending_lookup = None
        if self._pending_lookup is None:
            future = Future()

            def lookup():
                try:
                    if self.deployment_binding()['ray_cluster_id'] != binding[0]:
                        raise ResourceError('ARTIFACT_MISMATCH', 'Original Ray connection changed')
                    result = ray.get_actor(name, namespace=namespace)
                    if self.deployment_binding()['ray_cluster_id'] != binding[0]:
                        raise ResourceError('ARTIFACT_MISMATCH', 'Original Ray connection changed')
                    future.set_result(result)
                except BaseException as error:
                    future.set_exception(error)

            thread = Thread(target=lookup, name='demiflow-ray-lookup', daemon=True)
            self._pending_lookup = (binding, future, thread)
            thread.start()
        original, future, thread = self._pending_lookup
        if original != binding:
            raise ResourceError('PROVIDER_UNAVAILABLE', 'Original Ray lookup has not been consumed')
        try:
            future.result(timeout=_remaining(deadline))
        except FutureTimeout as error:
            if not future.done():
                raise ResourceError('OUTCOME_UNKNOWN', 'Original Ray lookup is still outstanding') from error
            # A completed lookup can itself fail with TimeoutError. Preserve its
            # actual failure below; it is not proof that an actor is absent.
        except BaseException:
            if not future.done():
                raise
        thread.join(timeout=max(0, deadline - time.monotonic()))
        _check_deadline(deadline)
        if thread.is_alive():
            raise ResourceError('OUTCOME_UNKNOWN', 'Original Ray lookup owner is still exiting')
        self._pending_lookup = None
        return future.result()

    def deployment_binding(self):
        if not ray.is_initialized():
            raise ResourceError('PROVIDER_UNAVAILABLE', 'Original Ray Core connection is unavailable')
        return {'ray_cluster_id': ray._private.worker.global_worker.node.cluster_id.hex(),
                'ray_namespace': ray.get_runtime_context().namespace}

    def describe_and_normalize(self, binding, requirements, spec):
        if not ray.is_initialized():
            raise ResourceError("PROVIDER_UNAVAILABLE", "Ray Core driver is not initialized")
        profile = spec["profile"]
        requests = profile["requests"]
        placement = spec.get("placement") or {}
        device_plan = {"warnings": [], "device_ids": None, "pin_required": False}
        device_memory_bytes = None
        if self._device_pool is None:
            if requests.get("accelerators") or requests.get("custom"):
                raise ResourceError("UNSUPPORTED_CAPABILITY", "RayCore first batch admits CPU/memory only")
            if profile.get("limits"):
                raise ResourceError("UNSUPPORTED_CAPABILITY", "RayCore provider does not enforce hard physical limits")
            if profile.get("requirements") or (requirements or {}):
                raise ResourceError("UNSUPPORTED_CAPABILITY", "RayCore first batch cannot verify hardware requirements")
            if placement.get("required"):
                raise ResourceError("UNSATISFIABLE_CONSTRAINT", "RayCore first batch has no placement constraints")
        else:
            if requests.get("custom"):
                raise ResourceError("UNSUPPORTED_CAPABILITY", "RayCore provider cannot verify custom resources")
            if profile.get("limits"):
                raise ResourceError("UNSUPPORTED_CAPABILITY", "RayCore provider does not enforce hard physical limits")
            declared = dict(profile.get("requirements") or {})
            for key, value in (requirements or {}).items():
                if key in declared and declared[key] != value:
                    raise ResourceError("INVALID_SPEC", "conflicting hardware requirements: " + key)
                declared[key] = value
            if set(declared) - {"accelerator_memory_bytes"}:
                raise ResourceError("UNSUPPORTED_CAPABILITY", "RayCore provider cannot verify hardware requirements")
            if "accelerator_memory_bytes" in declared:
                device_memory_bytes = declared["accelerator_memory_bytes"]
                if type(device_memory_bytes) is not int or device_memory_bytes <= 0:
                    raise ResourceError("INVALID_SPEC", "accelerator_memory_bytes must be a positive int")
                if not requests.get("accelerators"):
                    raise ResourceError("INVALID_SPEC", "accelerator_memory_bytes needs accelerator demand")
            for item in requests.get("accelerators", []):
                if item["type"] != "gpu":
                    raise ResourceError("UNSUPPORTED_CAPABILITY",
                                        "RayCore provider maps accelerator type gpu only")
            if requests.get("accelerators") or placement:
                device_plan = self._device_pool.evaluate(
                    requests.get("accelerators", []), device_memory_bytes=device_memory_bytes,
                    placement=placement)
        effective = {"cpu_millis": requests["cpu_millis"], "memory_bytes": requests["memory_bytes"]}
        if "scratch_bytes" in requests:
            raise ResourceError('UNSUPPORTED_CAPABILITY', 'Ray Core has no original local scratch authority')
        if self._device_pool is not None and requests.get("accelerators"):
            effective["accelerators"] = [dict(item) for item in requests["accelerators"]]
        normalized = {"effective": effective, "spec": spec, "spec_hash": spec_hash(spec)}
        if self._device_pool is not None:
            normalized["warnings"] = device_plan["warnings"]
            normalized["device_plan"] = device_plan
            normalized["device_memory_bytes"] = device_memory_bytes
        return normalized

    def _observation(self, scope_id, allocation_id, phase, freshness, *, boot_id=None,
                     cleanup="NONE", effective=None, conditions=None, evidence_ref=None,
                     provider_uid=None, placement=None):
        value = {
            "allocation_id": allocation_id, "provider_uid": provider_uid,
            "boot_id": boot_id, "phase": phase, "observation": freshness,
            "observed_at_ms": _now_ms(), "observation_revision": _now_ms(),
            "cleanup": cleanup, "effective_resources": effective,
            "conditions": conditions or [], "evidence_ref": evidence_ref,
            "placement": placement,
            "ownership": {"scope_owned": [allocation_id], "shared": []},
        }
        return validate_observation(value)

    def _release_devices(self, allocation_id, evidence_ref, *, deadline):
        if self._device_pool is not None and self._device_pool.reservation_view(allocation_id, deadline=deadline) is not None:
            self._device_pool.release(allocation_id, {
                "confirmed": True, "identity": None, "evidence_ref": evidence_ref,
            }, deadline=deadline)

    def _device_placement(self, allocation_id, *, deadline):
        if self._device_pool is None:
            return None
        view = self._device_pool.reservation_view(allocation_id, deadline=deadline)
        if view is None:
            return None
        return {"device_ids": [d["device_id"] for d in view["devices"]]}

    def _actor_name(self, allocation_id):
        return "demiflow-worker-" + allocation_id

    def device_host_capacity(self, host_id):
        reader = getattr(self._control, 'device_host_capacity', None)
        return 0 if reader is None else reader(host_id)

    def device_host_feasible(self, host_id, profile):
        if host_id not in self._placement_host_ids:
            raise ResourceError('FENCED', 'Device host is outside the original observed Ray deployment')
        reader = getattr(self._control, 'device_host_feasible', None)
        return not profile.requests.get('accelerators') if reader is None else reader(host_id, profile)

    def _actor_placement(self, allocation_id, actor, expected, *, deadline):
        value = self._device_placement(allocation_id, deadline=deadline) or {}
        value.update(actor_id=actor._actor_id.hex(),
                     ray_namespace=ray.get_runtime_context().namespace,
                     ray_cluster_id=ray._private.worker.global_worker.node.cluster_id.hex(),
                     expected_spec_hash=expected['spec_hash'], expected_boot_id=expected['boot_id'])
        unit=self._process_units.get(allocation_id)
        if unit is not None:
            value.update(process_unit=unit['fact'],node_id=unit['node_id'])
        binding = expected.get('accelerator_binding') or {}
        actual_uuids = [d['uuid'] for d in binding.get('devices', ())]
        if actual_uuids and actual_uuids != value.get('device_ids'):
            value['physical_gpu_uuids'] = actual_uuids
        return value

    def _remember_process_unit(self, allocation_id, live):
        fact=live.get('process_unit')
        if fact is None:
            return  # Historical actors remain unproved at physical cleanup.
        fields={'schema','host_id','machine_id','host_boot_id','pid_namespace','process','unit','evidence_ref'}
        if (type(fact) is not dict or fact.keys()!=fields or fact['schema']!='demiflow.allocation_process_unit.v1'
                or type(live.get('node_id')) is not str or fact['host_id']!='ray-'+live['node_id']
                or type(fact['process']) is not dict or fact['process'].keys()!={'pid','start'}
                or type(fact['unit']) is not dict or fact['unit'].keys()!={'device','inode'}
                or type(fact['process']['pid']) is not int or fact['process']['pid']<=0
                or type(fact['process']['start']) is not str or not fact['process']['start'].isascii()
                or not fact['process']['start'].isdecimal()
                or any(type(fact['unit'][key]) is not int or fact['unit'][key]<int(key=='inode') for key in ('device','inode'))
                or any(type(fact[key]) is not str or not fact[key] for key in ('machine_id','host_boot_id','pid_namespace','evidence_ref'))):
            raise ResourceError('ARTIFACT_MISMATCH','Ray process unit is not the original closed physical fact')
        document(fact,4096)
        original=dict(fact=fact,node_id=live['node_id'],spec_hash=live['spec_hash'],boot_id=live['boot_id'])
        if self._process_units.setdefault(allocation_id,original)!=original:
            raise ResourceError('ARTIFACT_MISMATCH','Ray process unit changed after its original birth')

    def _finish_present(self, allocation_id, immutable_spec, normalized, actor, expected, *, deadline):
        scope_id = immutable_spec['scope_id']
        effective = normalized['effective']
        placement = self._actor_placement(allocation_id, actor, expected, deadline=deadline)
        try:
            live = ray.get(actor.identity.remote(), timeout=min(self._provision_timeout_s, _remaining(deadline)))
        except GetTimeoutError:
            # The original handle and its physical allocation remain owned.
            # A later retry verifies this same shell; cleanup must prove death.
            return self._observation(scope_id, allocation_id, 'PENDING', 'FRESH',
                effective=effective, conditions=['identity_pending', 'capacity_pending'], placement=placement,
                evidence_ref='ray-actor-pending:' + self._actor_name(allocation_id))
        except RayActorError as exc:
            proof = self._death_from_error(allocation_id, actor, expected, exc)
            return self._observation(scope_id, allocation_id, 'FAILED' if proof else 'PENDING',
                'FRESH' if proof else 'STALE_UNKNOWN', boot_id=expected['boot_id'],
                effective=effective, conditions=['LAUNCH_FAILED', str(exc)[:256]],
                placement=placement, evidence_ref=proof)
        if live.get('spec_hash') != expected['spec_hash'] or live.get('boot_id') != expected['boot_id']:
            # Do not kill a different actor merely because its name collided.
            raise ResourceError('ARTIFACT_MISMATCH', 'named actor spec_hash/boot differs',
                                allocation_id=allocation_id)
        self._remember_process_unit(allocation_id,live)
        self._owned.add(allocation_id)
        verifier = getattr(self._control, 'validate_device_binding', None)
        if allocation_id not in self._validated and verifier is not None:
            try:
                actual_ids = verifier(allocation_id, live,
                    accelerators=effective.get('accelerators', []),
                    device_memory_bytes=normalized.get('device_memory_bytes'))
            except Exception as exc:
                raise ResourceError('ARTIFACT_MISMATCH', 'Worker device binding rejected: ' + str(exc),
                                    allocation_id=allocation_id) from exc
            if effective.get('accelerators'):
                plan = normalized['device_plan']
                if plan['pin_required'] and not set(actual_ids) <= set(plan['device_ids']):
                    raise ResourceError('UNSATISFIABLE_CONSTRAINT',
                        'Ray did not assign the explicitly required devices', allocation_id=allocation_id)
                try:
                    self._device_pool.reserve(allocation_id, expected['spec_hash'], effective['accelerators'],
                        deadline_ms=immutable_spec['request']['provision_deadline_ms'],
                        device_memory_bytes=normalized.get('device_memory_bytes'),
                        device_ids=list(actual_ids), pin_required=True, deadline=deadline)
                except ResourceError as exc:
                    if exc.code != 'CAPACITY_PENDING':
                        raise
                    return self._observation(scope_id, allocation_id, 'PENDING', 'FRESH',
                        effective=effective, conditions=['device_admission_pending'], placement=placement,
                        evidence_ref='ray-actor-pending:' + self._actor_name(allocation_id))
        elif allocation_id in self._validated and live.get('accelerator_binding') != expected.get('accelerator_binding'):
            raise ResourceError('ARTIFACT_MISMATCH', 'Adopted worker device identity changed',
                                allocation_id=allocation_id)
        placement = self._actor_placement(allocation_id, actor, live, deadline=deadline)
        _check_deadline(deadline)
        self._actors[allocation_id] = (actor, live, scope_id)
        self._placement_effective[allocation_id] = dict(effective)
        if allocation_id not in self._validated:
            self._control.adopt(allocation_id, actor)
            self._validated.add(allocation_id)
        return self._observation(scope_id, allocation_id, 'RUNNING', 'FRESH',
            boot_id=live['boot_id'], effective=effective,
            provider_uid='ray-' + expected['spec_hash'][:32],
            evidence_ref='ray-actor:' + self._actor_name(allocation_id),
            placement=placement)

    def ensure_present(self, allocation_id, immutable_spec, *, deadline):
        _check_deadline(deadline, required=True)
        identifier(allocation_id)
        scope_id = immutable_spec['scope_id']
        normalized = self.describe_and_normalize(
            immutable_spec.get('binding', {}), immutable_spec.get('requirements'), immutable_spec['request'])
        if normalized['spec_hash'] != immutable_spec['spec_hash']:
            raise ResourceError('ARTIFACT_MISMATCH', 'immutable spec hash differs', allocation_id=allocation_id)
        existing = self._actors.get(allocation_id)
        if existing is not None:
            actor, expected, owner = existing
            if owner != scope_id or expected['spec_hash'] != normalized['spec_hash']:
                raise ResourceError('ARTIFACT_MISMATCH', 'Owned actor allocation changed', allocation_id=allocation_id)
            return self._finish_present(allocation_id, immutable_spec, normalized, actor, expected, deadline=deadline)
        effective = normalized['effective']
        strict_binding = hasattr(self._control, 'validate_device_binding')
        if not strict_binding and self._device_pool is not None and effective.get('accelerators'):
            # Legacy resource-only logical hosts retain their original protocol.
            # Every unified Dataset connector uses verified physical binding.
            try:
                self._device_pool.reserve(allocation_id, normalized['spec_hash'], effective['accelerators'],
                    deadline_ms=immutable_spec['request']['provision_deadline_ms'],
                    device_memory_bytes=normalized.get('device_memory_bytes'),
                    device_ids=normalized['device_plan']['device_ids'],
                    pin_required=normalized['device_plan']['pin_required'], deadline=deadline)
            except ResourceError as exc:
                if exc.code != 'CAPACITY_PENDING':
                    raise
                self._never_created[allocation_id] = (scope_id, normalized['spec_hash'])
                return self._observation(scope_id, allocation_id, 'PENDING', 'FRESH',
                                         effective=effective, conditions=['capacity_pending'])
        launch = self._control.launch_spec(allocation_id)
        expected = {'spec_hash': normalized['spec_hash'], 'boot_id': launch['boot_id']}
        options = self._control.placement_options(allocation_id) if hasattr(self._control, 'placement_options') else {}
        self._never_created.pop(allocation_id, None)
        _check_deadline(deadline)
        # Remote creation can have an unknown outcome. Only an actual handle or
        # original Ray death evidence permits subsequent confirmed cleanup.
        try:
            actor = self._lookup_actor(self._actor_name(allocation_id),
                namespace=ray.get_runtime_context().namespace, deadline=deadline)
        except ValueError:
            _check_deadline(deadline)
            actor = self._control.host_class().options(
                name=self._actor_name(allocation_id), get_if_exists=False,
                num_cpus=max(.001, effective['cpu_millis']/1000), memory=effective['memory_bytes'],
                num_gpus=sum(x['count'] for x in effective.get('accelerators', [])), **options,
            ).remote(launch, expected['spec_hash'], expected['boot_id'])
            # This newly created handle cannot refer to a pre-existing name.
            # It authorizes cleanup of a pending shell, never business activation.
            self._owned.add(allocation_id)
        self._actors[allocation_id] = (actor, expected, scope_id)
        self._actor_clusters[allocation_id] = ray._private.worker.global_worker.node.cluster_id.hex()
        return self._finish_present(allocation_id, immutable_spec, normalized, actor, expected, deadline=deadline)

    def inspect(self, scope_id, page_token, *, deadline):
        _check_deadline(deadline, required=True)
        identifier(scope_id)
        if page_token is not None:
            raise ResourceError("RESYNC_REQUIRED", "RayCore inventory is single-page")
        allocations = []
        for allocation_id, (actor, identity, owner_scope) in sorted(self._actors.items()):
            if owner_scope != scope_id:
                continue
            try:
                live = ray.get(actor.identity.remote(), timeout=min(self._provision_timeout_s, _remaining(deadline)))
                if live.get('spec_hash') != identity['spec_hash'] or live.get('boot_id') != identity['boot_id']:
                    raise ResourceError('ARTIFACT_MISMATCH', 'Original Ray actor identity changed')
                phase, freshness = ("RUNNING" if allocation_id in self._validated else "PENDING"), "FRESH"
            except RayActorError as exc:
                proved = self._death_from_error(allocation_id, actor, identity, exc)
                phase, freshness = ('LOST', 'FRESH') if proved else ('RUNNING', 'STALE_UNKNOWN')
            except GetTimeoutError:
                phase, freshness = "RUNNING", "STALE_UNKNOWN"
            allocations.append(self._observation(
                scope_id, allocation_id, phase, freshness, boot_id=identity["boot_id"],
                provider_uid="ray-" + identity["spec_hash"][:32],
                evidence_ref="ray-actor:" + self._actor_name(allocation_id),
                placement=self._actor_placement(allocation_id, actor, identity, deadline=deadline)))
        return {"allocations": allocations, "next_page_token": None, "sampled_at_ms": _now_ms()}

    def _unconfirmed(self, allocation_id):
        return {'allocation_id': allocation_id, 'cleanup': 'UNCONFIRMED',
                'evidence_ref': 'ray-actor-unconfirmed:' + self._actor_name(allocation_id),
                'observed_at_ms': _now_ms()}

    def _remember_dead(self, allocation_id, actor_id, expected, cluster, *, scope_id):
        proof = 'ray-actor-dead:' + spec_hash({'allocation_id': allocation_id, 'actor_id': actor_id,
            'cluster_id': cluster, 'boot_id': expected['boot_id'], 'spec_hash': expected['spec_hash']})
        original = {'proof': proof, 'scope_id': scope_id, 'boot_id': expected['boot_id'],
                    'provider_uid': 'ray-' + expected['spec_hash'][:32]}
        previous = self._deaths.setdefault(allocation_id, original)
        if any(previous[key]!=value for key,value in original.items()):
            raise ResourceError('ARTIFACT_MISMATCH', 'Original Ray death proof changed')
        return proof

    def _death_from_error(self, allocation_id, actor, expected, error):
        cluster = ray._private.worker.global_worker.node.cluster_id.hex()
        if (not isinstance(error, ActorDiedError)
                or error.actor_id not in (None, actor._actor_id.hex())
                or self._actor_clusters.get(allocation_id) != cluster):
            return None
        return self._remember_dead(allocation_id, actor._actor_id.hex(), expected, cluster,
                                   scope_id=self._actors[allocation_id][2])

    def _confirmed_dead(self, allocation_id, *, deadline):
        proof = self._deaths[allocation_id]['proof']
        original=self._process_units.get(allocation_id)
        probe=getattr(self._control,'observe_process_unit',None)
        # ActorDiedError proves only the actor. Missing/legacy/unknown subtree
        # coverage retains every original capacity/device/control obligation.
        if not self._deaths[allocation_id].get('unit_released',False):
            coverage=(self._child_inventory(self._deaths[allocation_id]['scope_id'],allocation_id)
                      if self._child_inventory is not None else None)
            empty=coverage=={'coverage':'complete_v3','total_count':0}
            if not empty and (original is None or probe is None or not probe(allocation_id,original,deadline=deadline)):
                return self._unconfirmed(allocation_id)
            self._deaths[allocation_id]['unit_released']=True
        # Keep the proof and every original handle through partial cleanup.
        self._release_devices(allocation_id, proof, deadline=deadline)
        self._control.close(allocation_id)
        self._actors.pop(allocation_id, None)
        self._validated.discard(allocation_id)
        self._work_authorities.pop(allocation_id, None)
        self._placement_effective.pop(allocation_id, None)
        self._owned.discard(allocation_id)
        self._actor_clusters.pop(allocation_id, None)
        self._process_units.pop(allocation_id,None)
        return {'allocation_id': allocation_id, 'cleanup': 'CONFIRMED',
                'evidence_ref': proof, 'observed_at_ms': _now_ms()}

    def _recover_actor(self, exact_identity, deadline):
        allocation_id = exact_identity['allocation_id']
        scope_id = exact_identity['scope_id']
        record = None if self._allocation_reader is None else self._allocation_reader(scope_id, allocation_id)
        observation = {} if record is None else record['observation']
        placement = observation.get('placement') or {}
        cluster = ray._private.worker.global_worker.node.cluster_id.hex()
        if placement.get('ray_cluster_id') != cluster:
            return None, False
        expected_hash = None if record is None else record['spec_hash']
        device = None if self._device_pool is None else self._device_pool.reservation_view(allocation_id, deadline=deadline)
        if expected_hash is None and device is not None:
            expected_hash = device['spec_hash']
        expected_boot = exact_identity.get('boot_id') or observation.get('boot_id') or placement.get('expected_boot_id')
        if expected_hash is None or expected_boot is None:
            return None, False
        if (placement.get('expected_spec_hash') not in (None, expected_hash)
                or placement.get('expected_boot_id') not in (None, expected_boot)):
            return None, False
        actor_id = placement.get('actor_id')
        if type(actor_id) is not str or not actor_id:
            return None, False
        info = _actor_state(actor_id, deadline=deadline)
        if not info or info.get('ActorID') != actor_id or info.get('Name') != self._actor_name(allocation_id):
            return None, False
        if info.get('State') == 'DEAD':
            self._remember_process_unit(allocation_id,dict(spec_hash=expected_hash,boot_id=expected_boot,
                process_unit=placement.get('process_unit'),node_id=placement.get('node_id')))
            self._remember_dead(allocation_id, actor_id, {'spec_hash': expected_hash, 'boot_id': expected_boot},
                                cluster, scope_id=scope_id)
            return None, True
        _check_deadline(deadline)
        try:
            actor = self._lookup_actor(self._actor_name(allocation_id),
                namespace=placement.get('ray_namespace', ray.get_runtime_context().namespace), deadline=deadline)
        except ValueError:
            return None, False  # Absence of a name is not original exit evidence.
        if actor_id is not None and actor._actor_id.hex() != actor_id:
            return None, False
        live = ray.get(actor.identity.remote(), timeout=_remaining(deadline))
        if live.get('spec_hash') != expected_hash or live.get('boot_id') != expected_boot:
            return None, False
        self._remember_process_unit(allocation_id,live)
        entry = (actor, live, scope_id)
        self._actors[allocation_id] = entry
        self._actor_clusters[allocation_id] = cluster
        self._owned.add(allocation_id)  # Ownership only; never business-binding admission.
        return entry, False

    def verify_child_process_fact(self, allocation, **kwargs):
        """Delegate one original node-bound child probe through the host connector."""
        original=self._process_units.get(allocation['allocation_id'])
        verify=getattr(self._control,'verify_child_process_fact',None)
        if original is None or verify is None:
            raise ResourceError('OUTCOME_UNKNOWN','Original Ray child observation domain is unavailable')
        return verify(allocation,original=original,**kwargs)

    def ensure_absent(self, exact_identity, terminate_deadline_ms):
        if type(terminate_deadline_ms) is not int or terminate_deadline_ms <= 0:
            raise ResourceError('INVALID_SPEC', 'Termination needs a positive remaining duration')
        scope_id = exact_identity['scope_id']
        allocation_id = exact_identity['allocation_id']
        identifier(scope_id); identifier(allocation_id)
        deadline = time.monotonic() + terminate_deadline_ms / 1000
        dead = self._deaths.get(allocation_id)
        if dead is not None:
            if (dead['scope_id'] != scope_id or exact_identity.get('boot_id') not in (None, dead['boot_id'])
                    or exact_identity.get('provider_uid') not in (None, dead['provider_uid'])):
                return self._unconfirmed(allocation_id)
            return self._confirmed_dead(allocation_id, deadline=deadline)
        entry = self._actors.get(allocation_id)
        if entry is None:
            if allocation_id in self._never_created:
                owner, original_hash = self._never_created[allocation_id]
                if (owner != scope_id or exact_identity.get('boot_id') is not None
                        or exact_identity.get('provider_uid') not in (None, 'ray-' + original_hash[:32])):
                    return self._unconfirmed(allocation_id)
                self._release_devices(allocation_id, 'never-created:' + allocation_id, deadline=deadline)
                return {'allocation_id': allocation_id, 'cleanup': 'CONFIRMED',
                        'evidence_ref': 'never-created:' + allocation_id, 'observed_at_ms': _now_ms()}
            try:
                entry, dead = self._recover_actor(exact_identity, deadline)
            except ResourceError:
                raise
            except Exception:
                return self._unconfirmed(allocation_id)
            if dead:
                return self._confirmed_dead(allocation_id, deadline=deadline)
            if entry is None:
                return self._unconfirmed(allocation_id)
        actor, expected, owner = entry
        if (owner != scope_id or exact_identity.get('boot_id') not in (None, expected['boot_id'])
                or exact_identity.get('provider_uid') not in (None, 'ray-' + expected['spec_hash'][:32])
                or self._actor_clusters.get(allocation_id) != ray._private.worker.global_worker.node.cluster_id.hex()):
            return self._unconfirmed(allocation_id)
        if allocation_id not in self._owned:
            try:
                live = ray.get(actor.identity.remote(), timeout=_remaining(deadline))
            except RayActorError as exc:
                if self._death_from_error(allocation_id, actor, expected, exc):
                    return self._confirmed_dead(allocation_id, deadline=deadline)
                return self._unconfirmed(allocation_id)
            except GetTimeoutError:
                return self._unconfirmed(allocation_id)
            if live.get('spec_hash') != expected['spec_hash'] or live.get('boot_id') != expected['boot_id']:
                return self._unconfirmed(allocation_id)
        _check_deadline(deadline)
        ray.kill(actor, no_restart=True)
        while time.monotonic() < deadline:
            try:
                ray.get(actor.identity.remote(), timeout=_remaining(deadline))
            except RayActorError as exc:
                if self._death_from_error(allocation_id, actor, expected, exc):
                    return self._confirmed_dead(allocation_id, deadline=deadline)
                return self._unconfirmed(allocation_id)
            except GetTimeoutError:
                break
            time.sleep(min(.01, max(0, deadline - time.monotonic())))
        return self._unconfirmed(allocation_id)
