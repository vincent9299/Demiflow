"""Bind real peers through existing host control and original capacity records.

No new resource allocator or transport service lives here. The producer's
existing allocation retains a possible reader before an FD or borrowed body
can escape. Only two actual drain receipts can close that dependency.
"""
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.transport import endpoint_document, validate_probe_descriptor


def _remaining(deadline):
    remaining = int((deadline - time.monotonic()) * 1000)
    if remaining <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original transport binding deadline expired')
    return remaining


def _command(endpoint, kind, *, deadline, exited_only=False, **fields):
    original = endpoint._transport_endpoint
    operation = identity(['host-transport-v1', original.identity, kind, fields])
    if kind == 'retire_transport_peer' and getattr(endpoint, '_transport_close_receipt', None) is not None:
        return True, identity([operation, endpoint._transport_close_receipt])
    if kind == 'retire_transport_peer':
        found = endpoint._transport_exit_observation(deadline=deadline)
        if found is not None and found.get('phase') == 'TERMINATED' and found.get('observation') == 'FRESH':
            from demiflow.resources.process_observation import transport_process_identity
            birth, _ = transport_process_identity(original.process_key)
            physical = found.get('physical_identity')
            if (type(physical) is not dict or found.get('worker_boot_id') != original.boot_id
                    or any(physical.get(key) != value for key, value in birth.items())
                    or not found.get('evidence_ref')):
                raise DataflowError('FENCED', 'Transport exit differs from its original physical birth')
            return True, identity([operation, 'original-unit-exited', physical, found['evidence_ref']])
        if exited_only:
            return False, operation
    command = {'kind': kind, 'operation_id': operation, **fields}
    if kind != 'retire_transport_peer':
        command['deadline_ms'] = _remaining(deadline)
    return endpoint._transport_command(command, deadline_ms=_remaining(deadline)), operation


def bind_reader(endpoint, reader, *, reader_endpoint=None, reader_peer=None, deadline_ms):
    """Return shared permission only after retention and actual endpoint proof."""
    if type(deadline_ms) is not int or deadline_ms <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Transport binding has no remaining deadline')
    deadline = time.monotonic() + deadline_ms / 1000
    producer = endpoint.transport_endpoint(deadline_ms=_remaining(deadline))
    if (reader_endpoint is None) == (reader_peer is None):
        raise DataflowError('INVALID_CONTRACT', 'Exactly one actual reader control must be supplied')
    if reader_endpoint is not None and reader_endpoint.transport_endpoint(
            deadline_ms=_remaining(deadline)) != reader:
        raise DataflowError('FENCED', 'Reader differs from its original host observation')
    if reader_peer is not None and reader.allocation_id is not None:
        raise DataflowError('FENCED', 'A terminal reader cannot impersonate a Worker')
    prior = endpoint._transport_readers.get(reader.identity)
    if prior is not None:
        if prior['reader'] != reader or prior['closed']:
            raise DataflowError('FENCED', 'Original transport pair changed or was retired')
        if prior['shared_allowed'] is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original transport probe has no confirmed outcome')
        return prior['shared_allowed']
    if len(endpoint._transport_readers) >= endpoint._services.bounds.max_pending_events:
        raise DataflowError('CAPACITY_PENDING', 'Transport reader metadata is full', retryable=True)
    same_process = producer.process_key == reader.process_key and producer.host_id == reader.host_id
    candidate = same_process or (producer.host_id == reader.host_id
        and producer.sharing_domain is not None and producer.sharing_domain == reader.sharing_domain
        and 'shm' in producer.carriers and 'shm' in reader.carriers)
    state = {'reader': reader, 'reader_endpoint': reader_endpoint, 'reader_peer': reader_peer,
             'physical': None, 'shared_allowed': False, 'closed': False}
    if candidate:
        # Absence of an original allocation retention capability means a socket
        # path; a provider name alone never grants or forbids shared memory.
        physical = endpoint._retain_transport_reader(reader,
            reader_scope_id=reader_endpoint._scope_id if reader_endpoint is not None else None,
            deadline=deadline)
        if physical is not None:
            state['physical'] = physical
            state['shared_allowed'] = None
    endpoint._transport_readers[reader.identity] = state
    if state['physical'] is None:
        return False
    if same_process:
        state['shared_allowed'] = True
        return True
    descriptor, probe = _command(endpoint, 'prepare_transport_probe', deadline=deadline,
                                reader=endpoint_document(reader))
    actual_producer, actual_reader = validate_probe_descriptor(descriptor)
    if (actual_producer, actual_reader) != (producer, reader) or descriptor['operation_id'] != probe:
        raise DataflowError('FENCED', 'FD probe belongs to a different original pair')
    if reader_endpoint is not None:
        accepted, _ = _command(reader_endpoint, 'check_transport_probe', deadline=deadline,
                               producer=endpoint_document(producer), descriptor=descriptor)
    else:
        accepted = reader_peer.check_shared_probe(producer, descriptor, deadline_ms=_remaining(deadline))
    if type(accepted) is not bool:
        raise DataflowError('UNKNOWN_EFFECT', 'Reader did not confirm closing its probe mapping')
    closed, _ = _command(endpoint, 'finish_transport_probe', deadline=deadline,
                          probe_operation_id=probe)
    if closed is not None:
        raise DataflowError('INVALID_CONTRACT', 'Producer probe close has an unexpected result')
    state['shared_allowed'] = accepted
    return accepted


def retire_readers(endpoint, *, deadline_ms, readers=None, exited_only=False):
    """Forbid new borrows at both ends before closing original dependencies."""
    deadline = time.monotonic() + deadline_ms / 1000
    producer = endpoint._transport_endpoint
    if producer is None:
        return True
    settled = True
    for state in endpoint._transport_readers.values():
        if state['closed'] or readers is not None and state['reader'].identity not in readers:
            continue
        reader = state['reader']
        producer_closed, first = _command(endpoint, 'retire_transport_peer', deadline=deadline,
                                          peer=endpoint_document(reader), exited_only=exited_only)
        if exited_only and producer_closed is not True:
            settled = False
            continue
        remote = state['reader_endpoint']
        if remote is None:
            reader_closed = state['reader_peer'].retire_peer(producer.identity)
            second = identity(['controller-transport-retired-v1', producer.identity, reader.identity])
        else:
            reader_closed, second = _command(remote, 'retire_transport_peer', deadline=deadline,
                                              peer=endpoint_document(producer), exited_only=exited_only)
        if producer_closed is not True or reader_closed is not True:
            settled = False
            continue
        if state['physical'] is not None:
            evidence = {'confirmed': True, 'evidence_ref': identity(['transport-pair-drained-v1', first, second]),
                'identity': {'producer': state['physical'], 'reader': list(reader.identity), 'pair_closed': True}}
            endpoint._release_transport_reader(reader, cleanup_evidence=evidence, deadline=deadline)
        state['closed'] = True
    return settled
