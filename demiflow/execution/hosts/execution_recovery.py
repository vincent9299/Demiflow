"""Retire a stopped driver's original resource scopes before business replay.

The caller holds the original runtime lease and has claimed its native fence.
This only coordinates existing Journal intents and provider exit proofs. It
never admits workers, scans a deployment pool, or changes a business receipt.
"""
from contextlib import ExitStack
import json
import time
import uuid

from demiflow.resources.contracts import RESOURCE_PROTOCOL_VERSION, MutationContext, ResourceError
from demiflow.resources.manager import ResourceManager
from demiflow.execution.hosts.run_state import RunResourceState


def _remaining(deadline):
    value = int((deadline - time.monotonic()) * 1000)
    if value <= 0:
        raise ResourceError('CLEANUP_UNCONFIRMED', 'original resource cleanup deadline expired')
    return value


def _original_path(path):
    if path.resolve() != path:
        raise ResourceError('ARTIFACT_MISMATCH', 'original resource path changed or contains a symlink')
    return path


def _record(path):
    # Reuse the original provider evidence's bounded, no-symlink reader.
    from demiflow.resources.evidence import read_evidence_file
    raw = read_evidence_file(path)
    if raw is None:
        return None
    value = json.loads(raw)
    if type(value) is not dict:
        raise ResourceError('INVALID_SPEC', 'original resource evidence must be an object')
    return value


class _OriginalLocalExit:
    """Validate original coordinates, then delegate to the original provider."""
    def __init__(self, journal, state, binding, deadline):
        self.state, self.binding, self.deadline = state, binding, deadline
        self.root = _original_path(journal.directory.with_name(journal.directory.name + '-driver-resources'))
        self._pool = None

    def _original_pool(self):
        if self._pool is not None:
            return self._pool
        from demiflow.execution.hosts.capacity import local_capacity
        from demiflow.resources.capacity import LocalCapacityPool
        domain, capacity = local_capacity()
        root = _original_path(domain / 'capacity')
        recorded = self.binding.get('capacity_root')
        if recorded is not None and recorded != str(root):
            raise ResourceError('ARTIFACT_MISMATCH', 'original capacity domain differs from the selected domain')
        if not root.is_dir():
            raise ResourceError('CLEANUP_UNCONFIRMED', 'original capacity ledger is unavailable')
        self._pool = LocalCapacityPool(root, capacity=capacity, deadline=self.deadline)
        return self._pool

    def ensure_absent(self, exact_identity, terminate_deadline_ms):
        remaining = min(terminate_deadline_ms, _remaining(self.deadline))
        scope, allocation = exact_identity['scope_id'], exact_identity['allocation_id']
        row = self.state.read_cleanup_allocation(scope, allocation)
        if (row['effective'].get('accelerators')
                and not {'job_authority', 'device_authority'}.intersection(self.binding)):
            raise ResourceError('UNSUPPORTED_CAPABILITY', 'original device cleanup binding is unavailable')
        if self.binding.get('provider') != 'local':
            raise ResourceError('UNSUPPORTED_CAPABILITY', 'original provider is unavailable for stopped cleanup')
        if set(self.binding) - {'provider', 'worker_mode', 'capacity_root', 'job_authority', 'device_authority'}:
            raise ResourceError('INVALID_SPEC', 'unknown original resource binding')
        modern = 'worker_mode' in self.binding and 'capacity_root' in self.binding
        if ('worker_mode' in self.binding) != ('capacity_root' in self.binding):
            raise ResourceError('INVALID_SPEC', 'incomplete original resource binding')
        pool = self._original_pool()
        reservation = pool.reservation_view(allocation)
        process_dir = _original_path(self.root / 'units' / scope / allocation)
        thread_dir = _original_path(self.root / 'thread-units' / scope / allocation)
        if process_dir.exists() and thread_dir.exists():
            raise ResourceError('ARTIFACT_MISMATCH', 'allocation has conflicting physical provider paths')
        prepared = _record(process_dir / 'identity.json')
        process = _record(process_dir / 'process.json')
        thread = _record(thread_dir / 'thread.json')
        mode = self.binding.get('worker_mode') if modern else ('thread' if thread is not None else 'process')
        if mode not in {'process', 'thread'}:
            raise ResourceError('INVALID_SPEC', 'unknown original worker mode')
        if (mode == 'thread' and process_dir.exists()) or (mode == 'process' and thread_dir.exists()):
            raise ResourceError('ARTIFACT_MISMATCH', 'worker mode differs from original unit evidence')
        evidence = thread if mode == 'thread' else prepared
        physical = thread if mode == 'thread' else process
        if not modern and (reservation is None or evidence is None):
            raise ResourceError('CLEANUP_UNCONFIRMED', 'legacy resource lacks its original allocation evidence')
        if evidence is not None and (evidence.get('scope_id') != scope
                or evidence.get('allocation_id') != allocation or evidence.get('spec_hash') != row['spec_hash']):
            raise ResourceError('ARTIFACT_MISMATCH', 'original allocation evidence differs from Journal')
        if physical is not None and physical.get('spec_hash') != row['spec_hash']:
            raise ResourceError('ARTIFACT_MISMATCH', 'physical allocation spec differs from Journal')
        if physical is not None and evidence is None:
            raise ResourceError('CLEANUP_UNCONFIRMED', 'physical allocation lost its original identity record')
        if reservation is not None:
            expected = {key: row['effective'][key] for key in ('cpu_millis', 'memory_bytes', 'scratch_bytes')
                        if key in row['effective']}
            if reservation['spec_hash'] != row['spec_hash'] or reservation['effective'] != expected:
                raise ResourceError('ARTIFACT_MISMATCH', 'original capacity reservation differs from Journal')
            if reservation['identity'] is not None and (physical is None
                    or physical.get('identity') != reservation['identity']):
                raise ResourceError('ARTIFACT_MISMATCH', 'capacity reservation physical identity differs')
        elif physical is not None or evidence is not None or row['phase'] not in {'REQUESTED', 'PENDING'}:
            raise ResourceError('CLEANUP_UNCONFIRMED', 'original capacity reservation is missing')
        if physical is None and (not modern or row['phase'] not in {'REQUESTED', 'PENDING'}
                or process_dir.exists() or thread_dir.exists()
                or (reservation is not None and (reservation['state'] not in {'RESERVED', 'RELEASED'}
                    or reservation['identity'] is not None))):
            # A prepared unit may already have forked before process.json was
            # persisted. No original inode was recorded yet: even a free lock
            # at this path could be a replacement while the old child is live.
            # Only matching, never-spawned request facts allow absent cleanup.
            raise ResourceError('CLEANUP_UNCONFIRMED', 'resource lacks original physical exit or never-spawned proof')
        if mode == 'thread':
            if thread is not None and thread.get('effective') != row['effective']:
                raise ResourceError('ARTIFACT_MISMATCH', 'thread effective resource evidence differs')
            from demiflow.resources.thread import ThreadResourceProvider
            from demiflow.execution.hosts.thread import DataflowThreadConnector
            provider = ThreadResourceProvider(pool, self.root / 'thread-units', control=DataflowThreadConnector())
            return provider.ensure_absent(exact_identity, min(remaining, _remaining(self.deadline)))
        from demiflow.resources.local import LocalResourceProvider
        from demiflow.resources.process_unit import ManagedProcessUnit
        devices = None
        if row['effective'].get('accelerators'):
            from demiflow.execution.hosts.devices import device_configuration
            devices, _ = device_configuration('local')
            from demiflow.execution.contracts.recovery_contract import identity
            if devices is not None and self.binding.get('device_authority') != identity(devices.authority()):
                raise ResourceError('ARTIFACT_MISMATCH', 'original training device authority changed')
            if devices is None or devices.reservation_view(allocation) is None:
                raise ResourceError('CLEANUP_UNCONFIRMED', 'original job device reservation cannot be verified')
        provider = LocalResourceProvider(pool, ManagedProcessUnit(self.root / 'units'), device_pool=devices)
        return provider.ensure_absent(exact_identity, min(remaining, _remaining(self.deadline)))


    def verify_confirmed_allocation(self, row, coverage, *, deadline):
        """Recheck old CONFIRMED rows against complete physical subtree coverage."""
        from demiflow.resources.process_unit import _live
        from demiflow.resources.process_observation import unit_lock_status
        from demiflow.resources.local import _provider_uid
        _remaining(deadline)
        scope,allocation=row['scope_id'],row['allocation_id']
        process_dir=_original_path(self.root/'units'/scope/allocation)
        thread_dir=_original_path(self.root/'thread-units'/scope/allocation)
        if process_dir.exists() and thread_dir.exists():
            raise ResourceError('ARTIFACT_MISMATCH','Original allocation has conflicting process units')
        thread=_record(thread_dir/'thread.json')
        process=_record(process_dir/'process.json')
        original=thread if thread is not None else process
        if original is None:
            observed=row['document']
            if (observed.get('provider_uid') is None and observed.get('evidence_ref')=='never-spawned:'+allocation
                    and not process_dir.exists() and not thread_dir.exists()):
                reservation=self._original_pool().reservation_view(allocation,deadline=deadline)
                if (reservation is not None and reservation['spec_hash']==row['spec_hash']
                        and reservation['identity'] is None and reservation['state']=='RELEASED'):
                    return
            raise ResourceError('CLEANUP_UNCONFIRMED','Original child coverage lacks parent birth evidence')
        if original['spec_hash']!=row['spec_hash']:
            raise ResourceError('ARTIFACT_MISMATCH','Original child coverage differs from provider spec')
        physical=original['identity']
        observed_uid=row['document'].get('provider_uid')
        if observed_uid is None:
            reservation=self._original_pool().reservation_view(allocation,deadline=deadline)
            if (reservation is None or reservation['spec_hash']!=row['spec_hash']
                    or reservation['identity']!=physical):
                raise ResourceError('CLEANUP_UNCONFIRMED','Original provider birth has no persisted journal or capacity binding')
        elif observed_uid!=_provider_uid(physical):
            raise ResourceError('ARTIFACT_MISMATCH','Original child coverage differs from provider birth')
        alive=_live(physical['pid'],physical['start'])
        if (coverage.get('coverage')=='complete_v3' and coverage.get('total_count')==0) and not alive:
            return
        unit=physical.get('unit')
        if type(unit) is not dict:
            raise ResourceError('CLEANUP_UNCONFIRMED','Legacy parent-only evidence does not cover its original children')
        path=(thread_dir if thread is not None else process_dir)/'unit.lock'
        if (unit_lock_status(path,unit)!='released' or thread is None and alive
                or thread is not None and alive and thread.get('cleanup')!='CONFIRMED'):
            raise ResourceError('CLEANUP_UNCONFIRMED','Original allocation subtree is still unconfirmed')


def _recovery_probe_connector(state, accounts, remaining):
    """The original run retains its unfinished probe across recovery retries."""
    from .ray_endpoints import DataflowRayConnector
    connector = getattr(state.journal, '_resource_recovery_connector', None)
    if connector is None:
        connector = DataflowRayConnector(command_timeout_s=remaining / 1000)
        if accounts is None:
            raise ResourceError('CLEANUP_UNCONFIRMED', 'Original recovery probe accounts are unavailable')
        connector.bind_probe_accounts(file_slots=accounts.file_slots,
            control_memory=accounts.control_memory, max_bytes=accounts.max_bytes)
        state.journal._resource_recovery_connector = connector
    else:
        if accounts is None:
            raise ResourceError('CLEANUP_UNCONFIRMED', 'Original recovery probe accounts are unavailable')
        connector.bind_probe_accounts(file_slots=accounts.file_slots,
            control_memory=accounts.control_memory, max_bytes=accounts.max_bytes)
    return connector


class _OriginalRayExit:
    """Only the original Ray actor's physical exit can retire its allocation."""

    def __init__(self, state, binding, deadline, bounds=None, probe_accounts=None):
        if (binding.get('provider') != 'ray_core'
                or set(binding) - {'provider', 'device_authority', 'ray_cluster_id', 'ray_namespace'}):
            raise ResourceError('INVALID_SPEC', 'unknown original Ray resource binding')
        self.state, self.binding, self.deadline = state, binding, deadline
        self.bounds=bounds
        self.probe_accounts=probe_accounts
        self._provider=None

    def ensure_absent(self, exact_identity, terminate_deadline_ms):
        remaining = min(terminate_deadline_ms, _remaining(self.deadline))
        if self._provider is not None:
            return self._provider.ensure_absent(exact_identity, remaining)
        scope, allocation = exact_identity['scope_id'], exact_identity['allocation_id']
        row = self.state.read_cleanup_allocation(scope, allocation)
        original = self.state.read_allocation_identity(scope, allocation)
        placement = {} if original is None else original['observation'].get('placement') or {}
        required = ('ray_cluster_id', 'actor_id', 'expected_boot_id', 'expected_spec_hash')
        if (any(type(placement.get(key)) is not str or not placement[key] for key in required)
                or type(placement.get('ray_namespace')) is not str):
            raise ResourceError('CLEANUP_UNCONFIRMED', 'original Ray actor identity is incomplete')
        if (original['spec_hash'] != row['spec_hash']
                or placement['expected_spec_hash'] != row['spec_hash']
                or exact_identity.get('boot_id') not in (None, placement['expected_boot_id'])):
            raise ResourceError('ARTIFACT_MISMATCH', 'original Ray actor binding differs from its allocation')
        try:
            import ray
        except ImportError as exc:
            raise ResourceError('PROVIDER_UNAVAILABLE', 'original Ray Core provider is unavailable') from exc
        if not ray.is_initialized():
            raise ResourceError('PROVIDER_UNAVAILABLE', 'connect to the original Ray Core cluster before recovery')
        cluster = ray._private.worker.global_worker.node.cluster_id.hex()
        if (self.binding.get('ray_cluster_id', cluster) != cluster
                or self.binding.get('ray_namespace', placement.get('ray_namespace')) != placement.get('ray_namespace')):
            raise ResourceError('ARTIFACT_MISMATCH', 'Original Ray scope deployment changed')
        if placement['ray_cluster_id'] != cluster:
            raise ResourceError('ARTIFACT_MISMATCH', 'original Ray cluster differs from the current connection')
        devices = None
        if row['effective'].get('accelerators'):
            from demiflow.execution.hosts.devices import device_configuration
            from demiflow.execution.contracts.recovery_contract import identity
            devices, _ = device_configuration('ray_core')
            if (devices is None or self.binding.get('device_authority') != identity(devices.authority())
                    or devices.reservation_view(allocation) is None):
                raise ResourceError('CLEANUP_UNCONFIRMED', 'original Ray device authority cannot be verified')
        from demiflow.resources.ray import RayResourceProvider
        # This original connector has no staged or adopted endpoints. Recovery
        # creates no host, LocalCapacityPool, or business execution.
        # The existing provider verifies original actor ID / boot / spec and
        # reports positive death evidence; a missing name stays unconfirmed.
        connector = _recovery_probe_connector(self.state, self.probe_accounts, remaining)
        provider = RayResourceProvider(
            connector, device_pool=devices,
            allocation_reader=self.state.read_allocation_identity)
        if self.bounds is not None:
            provider._child_inventory=lambda scope,allocation: self.state.child_process_inventory(scope,allocation,bounds=self.bounds,deadline=self.deadline)
        self._provider=provider
        return provider.ensure_absent(exact_identity, min(remaining, _remaining(self.deadline)))

    def verify_confirmed_allocation(self,row,coverage,*,deadline):
        observed=row['document']
        result=self.ensure_absent(dict(scope_id=row['scope_id'],allocation_id=row['allocation_id'],
            boot_id=observed.get('boot_id'),provider_uid=observed.get('provider_uid')),_remaining(deadline))
        if result['cleanup']!='CONFIRMED':
            raise ResourceError('CLEANUP_UNCONFIRMED','Original Ray allocation has unconfirmed child coverage')


class _OriginalNativeExit:
    def __init__(self, journal, scope, sessions, cleanup):
        self.journal, self.scope = journal, scope
        self.sessions, self.cleanup = sessions, cleanup

    def _original_session(self, scope, allocation, *, deadline):
        from demiflow.execution.hosts.native_deployment import resolve_native_deployment
        from demiflow.execution.hosts.native_provider import allocation_binding_name
        binding = self.journal.source_binding(allocation_binding_name(allocation))
        scope_provider = self.scope['provider_binding']
        if (type(binding) is not dict or set(binding) != {'schema', 'scope', 'allocation', 'deployment',
                'host_id', 'host_boot', 'run_id', 'attempt', 'fence', 'worker_boot'}
                or binding.get('schema') != 'demiflow.native-allocation-binding.v1'
                or binding.get('scope') != scope or binding.get('allocation') != allocation
                or binding.get('run_id') != self.scope['run_id']
                or binding.get('fence') != self.scope['authority_ref']
                or binding.get('attempt') != scope_provider.get('native_attempt')
                or binding.get('deployment') != scope_provider.get('worker_host_ref')):
            raise ResourceError('ARTIFACT_MISMATCH', 'original native Worker allocation binding is missing or changed')
        key = (binding['host_id'], binding['host_boot'], binding['attempt'], binding['fence'])
        session = self.sessions.get(key)
        if session is None:
            deployment = resolve_native_deployment(binding['deployment'])
            session = self.cleanup.enter_context(deployment.open_original_host(binding, deadline=deadline))
            self.sessions[key] = session
        elif session.closed:
            session = self.cleanup.enter_context(session.reconnect(deadline=deadline))
            self.sessions[key] = session
        return binding,session

    def reconcile_claim(self, operation, *, deadline):
        from demiflow.execution.hosts.native_provider import claim_operation_id
        scope, allocation = operation['scope_id'], operation['allocation_id']
        binding,session=self._original_session(scope,allocation,deadline=deadline)
        document = operation['document']
        if document.get('boot_id') not in (None, binding['worker_boot']):
            raise ResourceError('ARTIFACT_MISMATCH', 'original native Worker boot differs from its recorded allocation')
        return session.ensure_absent(
            scope, allocation, worker_boot_id=binding['worker_boot'], provider_uid=document.get('provider_uid'),
            operation_id=claim_operation_id(operation),
            deadline=min(deadline, time.monotonic() + document['terminate_deadline_ms'] / 1000),
        )


    def verify_confirmed_allocation(self,row,coverage,*,deadline):
        binding,session=self._original_session(row['scope_id'],row['allocation_id'],deadline=deadline)
        uid = row['document'].get('provider_uid')
        if uid is None and row['document'].get('evidence_ref') != 'never-spawned:' + row['allocation_id']:
            # Driver loss between launch and receipt leaves the original
            # resource row REQUESTED. Recover the UID only from the same
            # authenticated, now retired host unit. The final probe still
            # independently compares process.json, boot and spec.
            retired = session.inspect(row['scope_id'], row['allocation_id'], deadline=deadline)
            if (retired.get('phase') != 'TERMINATED' or retired.get('observation') != 'FRESH'
                    or retired.get('worker_boot_id') != binding['worker_boot']
                    or not retired.get('provider_uid')):
                raise ResourceError('CLEANUP_UNCONFIRMED', 'Original native birth not verified')
            uid = retired['provider_uid']
        result=session.probe_unit_exit(dict(scope_id=row['scope_id'],allocation_id=row['allocation_id'],
            worker_boot_id=binding['worker_boot'],provider_uid=uid,
            complete_zero=(coverage.get('coverage')=='complete_v3' and coverage.get('total_count')==0)),deadline=deadline)
        if result!={'confirmed':True}:
            raise ResourceError('CLEANUP_UNCONFIRMED','Original native subtree coverage remains unknown')


def retained_process_units(journal, *, expected_attempt):
    """Identify separately journaled, live allocations after their driver exits.

    The supervisor still owns all other descendants, including ordinary row
    workers. A recorded group whose physical identity is ambiguous leaves
    attempt cleanup unconfirmed until that identity can be established.
    """
    configuration = journal.recovery_identity()
    if configuration is None:
        return ()
    if journal.execution_status()['attempt'] != expected_attempt:
        raise ResourceError('FENCED', 'driver attempt changed before process handoff')
    state = RunResourceState(journal)
    scopes = state.unfinished_scopes(configuration['run_id'])
    retained = []
    while scopes:
        for scope in scopes:
            document = scope['document']
            job = document['provider_binding'].get('job_authority')
            if job is None:
                continue
            unit = job.get('inspection_key', job['request_key'])
            name = scope['scope_id']
            if (name != 'fit-' + unit or document['authority_ref'] != name
                    or journal.source_binding('fit-resource-' + unit) != job):
                raise ResourceError('ARTIFACT_MISMATCH', 'original job scope membership differs')
            allocation = state.read_allocation_identity(name, unit)
            if allocation is None:
                continue
            root = journal.directory.with_name(journal.directory.name + '-driver-resources')
            directory = _original_path(root / 'units' / name / unit)
            recorded = _record(directory / 'process.json')
            if recorded is None:
                if directory.exists():
                    raise ResourceError('CLEANUP_UNCONFIRMED', 'original job process birth is unconfirmed')
                continue
            if recorded['spec_hash'] != allocation['spec_hash']:
                raise ResourceError('ARTIFACT_MISMATCH', 'original job process spec differs')
            physical = recorded['identity']
            original = allocation['observation'].get('identity')
            if original is not None and physical != original:
                raise ResourceError('ARTIFACT_MISMATCH', 'original job birth identity differs')
            from demiflow.resources.process_observation import unit_lock_status
            lock = unit_lock_status(directory / 'unit.lock', physical['unit'])
            if lock == 'unknown':
                raise ResourceError('CLEANUP_UNCONFIRMED', 'original job unit lock identity changed')
            if lock == 'held':
                retained.append(physical)
            if len(retained) > 128:
                raise ResourceError('QUOTA_EXCEEDED', 'too many retained process units')
        scopes = state.unfinished_scopes(configuration['run_id'], after=scopes[-1]['scope_id'])
    return tuple(retained)


def recover_execution_resources(journal, configuration, fence, *, preserve_jobs=False, deadline,
                                file_slots, control_memory, max_bytes):
    """Retire original scopes under the run lease using the caller's one account.

    file_slots/control_memory/max_bytes are the same borrowed ports as active
    Ray probes. The caller binds them before recovery; this creates no budget.
    """
    from demiflow.resources.capacity import _check_deadline
    _check_deadline(deadline, required=True)
    from .physical_probe import ProbeAccounts
    if not callable(file_slots) or not callable(control_memory) or type(max_bytes) is not int or not 0 < max_bytes < 2**63:
        raise ResourceError('INVALID_SPEC', 'Recovery requires original finite file/control accounts')
    probe_accounts=ProbeAccounts(file_slots,control_memory,max_bytes)
    from dataclasses import replace
    from demiflow.resources.recovery_workspace import phase
    # Only a small metadata cursor exists before the actual inventory is
    # known. No hypothetical evidence/JSON trees are reserved for an empty run.
    with ExitStack() as cleanup, phase(control_memory, raw_bytes=4096, maximum=max_bytes):
        cleanup.enter_context(file_slots(8))
        reader = RunResourceState(journal, page_size=1)
        document_bytes = reader.recovery_document_bytes(configuration['run_id'])
        if document_bytes is None:
            return
        reader.max_document_bytes = document_bytes
        if journal._maintenance_deadline is not None:
            deadline = min(deadline, journal._maintenance_deadline)
        from demiflow.planning.dataflow_policy import resolve_runtime_policy
        _,bounds=resolve_runtime_policy({},configuration['limits'],provider='local')
        bounds=replace(bounds,max_control_bytes=min(bounds.max_control_bytes,max(8192,document_bytes)),
                       max_resident_bytes=min(bounds.max_resident_bytes,max_bytes))
        native_sessions = {}
        _recover_scopes(journal, configuration, fence, reader, deadline,
                        preserve_jobs=preserve_jobs, native_sessions=native_sessions, cleanup=cleanup,
                        bounds=bounds,probe_accounts=probe_accounts)
        for session in native_sessions.values():
            session.finish_attempt(deadline=deadline)


def _recovery_scope_pages(reader, run_id, *, accounts, deadline):
    from demiflow.resources.recovery_workspace import phase
    after = ''
    while True:
        _remaining(deadline)
        with phase(accounts.control_memory, raw_bytes=8*reader.max_document_bytes):
            scopes = reader.unfinished_scopes(run_id, after=after, include_closed=True)
            if not scopes:
                return
            scope, = scopes
            yield scope
            after = scope['scope_id']
            scope = scopes = None


def _recover_scopes(journal, configuration, fence, reader, deadline, *, preserve_jobs, native_sessions, cleanup,bounds,probe_accounts):
    from demiflow.resources.recovery_workspace import phase, reader_phase
    attempt = journal.execution_status()['attempt']
    from contextlib import closing
    with closing(_recovery_scope_pages(reader, configuration['run_id'],
                 accounts=probe_accounts, deadline=deadline)) as pages:
        for scope in pages:
            remaining = _remaining(deadline)
            original = scope['document']
            if original.get('run_id') != configuration['run_id'] or original.get('scope_id') != scope['scope_id']:
                raise ResourceError('ARTIFACT_MISMATCH', 'resource scope identity differs from original run')
            job = original['provider_binding'].get('job_authority')
            if job is not None:
                key = job['request_key']
                unit = job.get('inspection_key', key)
                if unit != key:
                    from demiflow.execution.contracts.recovery_contract import identity
                    if unit != identity(['fit.snapshot_inspection.v1', key]):
                        raise ResourceError('ARTIFACT_MISMATCH', 'inspection does not name its original fit')
                if (scope['scope_id'] != 'fit-' + unit or original['authority_ref'] != scope['scope_id']
                        or journal.source_binding('fit-resource-' + unit) != job):
                    raise ResourceError('ARTIFACT_MISMATCH', 'job scope has no matching original launch')
                fact = journal.fit_submission(fence, job['action'], job['occurrence'], instance=job['instance'],
                            request_key=key, digest=job['digest'], scope=job['provider_scope'])
                if fact['state'] not in {'sent', 'unknown', 'confirmed'}:
                    raise ResourceError('ARTIFACT_MISMATCH', 'job has no recorded submission')
                if preserve_jobs:
                    # Rows retire with their old attempt. A job has its own
                    # original scope and will be observed by its fenced owner.
                    job = original = scope = None
                    continue
            state = RunResourceState(journal, cleanup_scope=scope['scope_id'], page_size=1, max_document_bytes=reader.max_document_bytes)
            binding = original['provider_binding']
            if binding.get('provider') == 'native_remote':
                if binding.get('worker_host_ref') != configuration.get('worker_host_ref'):
                    raise ResourceError('ARTIFACT_MISMATCH', 'original native Worker scope deployment differs')
                provider = _OriginalNativeExit(journal, original, native_sessions, cleanup)
            elif binding.get('provider') == 'ray_core':
                provider = _OriginalRayExit(state, binding, deadline,bounds=bounds,probe_accounts=probe_accounts)
            else:
                provider = _OriginalLocalExit(journal, state, binding, deadline)
            manager = ResourceManager(provider, state)
            if scope['state'] == 'OPEN':
                context = MutationContext(RESOURCE_PROTOCOL_VERSION, scope['scope_id'], attempt, fence,
                                          'recover-' + uuid.uuid4().hex, scope['desired_revision'])
                manager.close(context, dict(mode='ABANDON', engine_receipt_ref='stopped-resource-recovery',
                    terminate_deadline_ms=remaining, reason='original_driver_stopped'))
            while not state.cleanup_complete(scope['scope_id']):
                _remaining(deadline)
                with phase(probe_accounts.control_memory, raw_bytes=8*reader.max_document_bytes):
                    manager.reconcile_once(fence, deadline, 1)
                if not state.cleanup_complete(scope['scope_id']):
                    time.sleep(min(.01, _remaining(deadline) / 1000))
            after=''
            while True:
                allocations=state.allocation_ids_page(scope['scope_id'],after=after,limit=1)
                if not allocations:
                    break
                for allocation in allocations:
                    with phase(probe_accounts.control_memory, raw_bytes=8*reader.max_document_bytes):
                        _remaining(deadline)
                        coverage=state.child_process_inventory(scope['scope_id'],allocation,bounds=bounds,deadline=deadline)
                        row=state.read_cleanup_allocation(scope['scope_id'],allocation)
                        provider.verify_confirmed_allocation(row,coverage,deadline=deadline)
                        # Only the original, revision-bound owner may identify an
                        # earlier attempt. Current-attempt-minus-one is not proof.
                        owner = coverage.get('owner')
                        if owner is None:
                            read_owner = getattr(journal, 'request_child_process_owner', None)
                            if read_owner is None:
                                raise ResourceError('CLEANUP_UNCONFIRMED',
                                    'Original empty child census requires its authenticated prior owner')
                            with reader_phase(bounds) as owner_bounds:
                                owner = read_owner(fence, allocation_id=allocation, bounds=owner_bounds)
                        if owner is None:
                            row = coverage = None
                            # No authenticated request sender exists to certify.
                            # Keep history unknown; 15 cannot release prior quota.
                            continue
                        if any(owner[k] != expected for k, expected in (
                                ('run_id', configuration['run_id']), ('scope_id', scope['scope_id']),
                                ('allocation_id', allocation))):
                            raise ResourceError('ARTIFACT_MISMATCH', 'Original child census owner changed')
                        if owner['attempt'] == attempt:
                            # Current-attempt cleanup has already verified the
                            # exact physical exit above. A recovery certificate
                            # is only for an authenticated earlier attempt.
                            row = coverage = owner = None
                            continue
                        evidence = row['document'].get('evidence_ref')
                        verification = dict(schema='demiflow.unit_exit_verification.v1',
                            run_id=owner['run_id'], prior_attempt=owner['attempt'], scope_id=scope['scope_id'],
                            allocation_id=allocation, boot_id=owner['boot_id'], spec_hash=row['spec_hash'],
                            inventory_revision=coverage['inventory_revision'], member_count=coverage['total_count'],
                            member_digest=coverage['member_digest'], fence=fence,
                            evidence_kind=('complete_zero_intents' if coverage['coverage']=='complete_v3'
                                           and coverage['total_count']==0 else 'physical_unit_exit'),
                            exit_evidence_ref=evidence)
                        state.record_unit_exit_verification(scope['scope_id'], allocation, verification, bounds=bounds)
                        row = coverage = owner = verification = None
                after=allocations[-1]
            manager = provider = binding = original = scope = job = None
