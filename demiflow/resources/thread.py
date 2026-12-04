"""Admitted same-process thread units using the original local capacity pool.

The execution-side connector owns the actual worker shell. This provider owns
only physical lifetime and evidence; it never executes Dataset code itself.
Unknown or failed cleanup retains CPU/memory until positively confirmed.
"""
import os
import time
from pathlib import Path

from .contracts import ResourceError, identifier
from .local import LocalResourceProvider, _now_ms, _provider_uid
from .capacity import _check_deadline, write_envelope
from .process_observation import unit_lock_status
from .process_unit import ManagedProcessUnit, process_identity, birth_start, _save


class ThreadResourceProvider(LocalResourceProvider):
    def __init__(self, pool, root, *, control):
        super().__init__(pool, ManagedProcessUnit(root), control=control)
        self.root = self.unit.root

    def verifies_running_observation(self, scope_id, allocation_id, boot_id, observation, *, work_authority):
        """Check the original live thread unit and its exact capacity reservation."""
        from .placement_facts import running_observation
        identifier(scope_id)
        if not running_observation(allocation_id, boot_id, observation, work_authority=work_authority):
            return False
        record = self._read(scope_id, allocation_id)
        unit = self._control.units.get(allocation_id)
        if record is None or unit is None or not unit.thread.is_alive() or unit._stop_sent:
            return False
        if record['boot_id'] != boot_id or observation['provider_uid'] != _provider_uid(record['identity']):
            raise ResourceError('FENCED', 'Thread observation differs from its original birth')
        reservation = self.pool._read(allocation_id)
        if (record.get('cleanup') == 'CONFIRMED' or record['effective'] != observation['effective_resources']
                or reservation is None or reservation['state'] != 'BOUND'
                or reservation['effective'] != record['effective'] or unit.unit_fd is None):
            return False
        return not work_authority or self._work_authorized(scope_id, allocation_id, boot_id, observation)

    def _path(self, scope, allocation):
        identifier(scope); identifier(allocation)
        return self.root / scope / allocation / 'thread.json'

    def _evidence(self, scope, allocation):
        from .evidence import evidence_reference
        return evidence_reference(self.root, scope, allocation, 'thread.json')

    def resolve_evidence(self, scope, allocation, reference):
        from .evidence import resolve_evidence
        return resolve_evidence(self.root, scope, allocation, reference)

    def _read(self, scope, allocation):
        import json
        path = self._path(scope, allocation)
        if not path.exists():
            return None
        with path.open('rb') as stream:
            raw = stream.read(8193)
        if len(raw) > 8192:
            raise ResourceError('INVALID_SPEC', 'thread unit evidence exceeds bound')
        value = json.loads(raw)
        if value['scope_id'] != scope or value['allocation_id'] != allocation:
            raise ResourceError('INVALID_SPEC', 'thread unit evidence identity differs')
        return value

    def _view(self, record):
        allocation, scope = record['allocation_id'], record['scope_id']
        identity = record['identity']
        unit = self._control.units.get(allocation)
        if record.get('cleanup') == 'CONFIRMED':
            phase, freshness = 'TERMINATED', 'FRESH'
        elif unit is not None and unit.thread.is_alive():
            phase, freshness = 'RUNNING', 'FRESH'
        elif birth_start(identity['pid']) != identity['start'] and self._unit_released(record):
            phase, freshness = 'TERMINATED', 'FRESH'
        else:
            phase, freshness = 'RUNNING', 'STALE_UNKNOWN'
        result = self._observation(scope, allocation, phase, freshness, identity=identity,
            effective=record['effective'], evidence_ref=self._evidence(scope, allocation),
            cleanup=record.get('cleanup', 'NONE'))
        result['boot_id'] = record['boot_id']
        return result

    def _unit_released(self, record):
        expected = record['identity']['unit']
        if type(expected) is not dict:
            # A historical thread label says nothing about descendants which
            # may have inherited the hosting process's allocation. Only an
            # already frozen CONFIRMED record can bypass physical observation.
            return False
        path = self._path(record['scope_id'], record['allocation_id']).parent / 'unit.lock'
        try:
            return unit_lock_status(path, expected) == 'released'
        except OSError:
            return False

    def ensure_present(self, allocation_id, immutable_spec, *, deadline):
        _check_deadline(deadline, required=True)
        scope = immutable_spec['scope_id']
        normalized = self.describe_and_normalize(immutable_spec.get('binding', {}),
            immutable_spec.get('requirements'), immutable_spec['request'])
        if normalized['spec_hash'] != immutable_spec['spec_hash']:
            raise ResourceError('ARTIFACT_MISMATCH', 'thread unit immutable spec differs')
        old = self._read(scope, allocation_id)
        if old is not None:
            if old['spec_hash'] != immutable_spec['spec_hash']:
                raise ResourceError('ARTIFACT_MISMATCH', 'thread allocation reused with different spec')
            return self._view(old)
        effective = normalized['effective']
        try:
            reservation = self._reserve(allocation_id, immutable_spec['spec_hash'], effective,
                          immutable_spec['request']['provision_deadline_ms'],
                          self._path(scope, allocation_id).parent, deadline=deadline)
            if reservation['state'] == 'BOUND':
                raise ResourceError('OUTCOME_UNKNOWN', 'Bound allocation lacks its original thread record')
        except ResourceError as exc:
            if exc.code == 'CAPACITY_PENDING':
                return self._capacity_pending(scope, allocation_id, effective)
            raise
        _check_deadline(deadline)
        launch = self._control.launch_spec(allocation_id)
        path = self._path(scope, allocation_id)
        parent_identity = process_identity(os.getpid())
        unit_fd, physical_unit = self.unit.acquire_unit(scope, allocation_id,
            immutable_spec['spec_hash'], deadline=deadline)
        identity = {**parent_identity, 'unit': physical_unit}
        record = {'scope_id': scope, 'allocation_id': allocation_id,
                  'spec_hash': immutable_spec['spec_hash'], 'boot_id': launch['boot_id'],
                  'identity': identity, 'effective': effective, 'cleanup': 'NONE'}
        try:
            _save(path, record)
            envelope = self._envelope(allocation_id, immutable_spec['spec_hash'], effective,
                                      normalized.get('control_reserved'))
            envelope_path = path.parent / 'envelope.json'
            write_envelope(envelope_path, envelope)
            self.pool.bind_identity(allocation_id, identity, deadline=deadline)
            _check_deadline(deadline)
            self._control.start(allocation_id, spec_hash=immutable_spec['spec_hash'],
                envelope=envelope, unit_fd=unit_fd, envelope_path=str(envelope_path))
        except BaseException:
            if self._control.units.get(allocation_id) is None:
                os.close(unit_fd)
                # No thread was installed, so no child could inherit this FD.
                # Still require its original inode before freezing exit proof.
                if self._unit_released(record):
                    _save(path, {**record, 'cleanup': 'CONFIRMED'})
            raise
        return self._view(record)

    def observe_unit_exit(self, scope_id, allocation_id):
        """Read the original all-thread shutdown proof before capacity refund.

        The proof is frozen by ensure_absent only after the shell and every
        tracked thread have exited. A pending transport reader can still keep
        the allocation charged; it does not undo that physical exit fact.
        """
        record = self._read(scope_id, allocation_id)
        if record is None:
            return None
        return {**self._view(record), 'physical_identity': record['identity'],
                'worker_boot_id': record['boot_id']}

    def inspect(self, scope_id, page_token, *, deadline):
        _check_deadline(deadline, required=True)
        identifier(scope_id)
        root = self.root / scope_id
        names = []
        if root.is_dir():
            with os.scandir(root) as entries:
                for count, entry in enumerate(entries):
                    _check_deadline(deadline)
                    if count >= 4096:
                        raise ResourceError('INVALID_SPEC', 'thread unit inventory exceeds bound')
                    if entry.is_dir(follow_symlinks=False):
                        names.append(entry.name)
        if page_token is not None and (type(page_token) is not str or page_token not in names):
            raise ResourceError('RESYNC_REQUIRED', 'thread inventory page token expired')
        names = sorted(name for name in names if page_token is None or name > page_token)
        page = names[:64]
        observations = []
        for name in page:
            _check_deadline(deadline)
            record = self._read(scope_id, name)
            observations.append(self._view(record) if record is not None else
                self._observation(scope_id, name, 'REQUESTED', 'FRESH',
                                  evidence_ref=self._evidence(scope_id, name)))
        return {'allocations': observations,
                'next_page_token': page[-1] if len(names) > 64 else None,
                'sampled_at_ms': _now_ms()}

    def ensure_absent(self, exact_identity, terminate_deadline_ms):
        if type(terminate_deadline_ms) is not int or terminate_deadline_ms <= 0:
            raise ResourceError('INVALID_SPEC', 'Termination needs a positive remaining duration')
        deadline = time.monotonic() + terminate_deadline_ms / 1000
        scope, allocation = exact_identity['scope_id'], exact_identity['allocation_id']
        record = self._read(scope, allocation)
        unit = self._control.units.get(allocation)
        confirmed = False
        reservation = self.pool.reservation_view(allocation, deadline=deadline)
        if record is None:
            confirmed = (unit is None and exact_identity.get('boot_id') is None
                         and exact_identity.get('provider_uid') is None
                         and (reservation is None or reservation['state'] == 'RESERVED'
                               and reservation['identity'] is None))
            if confirmed:
                physical = self.unit.inspect(scope, allocation)
                confirmed = physical['phase'] == 'REQUESTED' and physical['observation'] == 'FRESH'
            identity = None
        else:
            identity = record['identity']
            if (exact_identity.get('boot_id') not in (None, record['boot_id'])
                    or exact_identity.get('provider_uid') not in (None, _provider_uid(identity))):
                raise ResourceError('ARTIFACT_MISMATCH', 'Cleanup names another original thread birth')
            if record.get('cleanup') == 'CONFIRMED':
                confirmed = True
            elif unit is not None:
                if unit.spec_hash != record['spec_hash'] or unit.launch['boot_id'] != record['boot_id']:
                    raise ResourceError('ARTIFACT_MISMATCH', 'Original thread unit identity changed')
                confirmed = (unit.shutdown(timeout_ms=max(0, int((deadline - time.monotonic()) * 1000)))
                             and self._unit_released(record))
            elif birth_start(identity['pid']) != identity['start']:
                confirmed = self._unit_released(record)
        if confirmed:
            if record is not None and record.get('cleanup') != 'CONFIRMED':
                _save(self._path(scope, allocation), {**record, 'cleanup': 'CONFIRMED'})
            # Freeze the real terminal proof before referencing it. Later
            # cleanup calls reuse it without timestamps or phase rewrites.
            evidence = self._evidence(scope, allocation)
            reservation = self.pool.reservation_view(allocation, deadline=deadline)
            if reservation is not None and reservation['state'] != 'RELEASED':
                self.pool.release(allocation, {'confirmed': True, 'identity': identity, 'evidence_ref': evidence}, deadline=deadline)
            self._control.retire(allocation)
            self._work_authorities.pop(allocation, None)
        return {'allocation_id': allocation, 'cleanup': 'CONFIRMED' if confirmed else 'UNCONFIRMED',
                'evidence_ref': evidence if confirmed else self._evidence(scope, allocation),
                'observed_at_ms': _now_ms()}
