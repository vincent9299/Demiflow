"""Actual object-lock challenges under an explicit original backend binding."""
from contextlib import closing
from dataclasses import asdict

from ..contracts.dataflow_errors import DataflowError
from ..storage.lease import ObjectFileLease, validate_reclamation_binding
from .domain_probe import invoke_probe, request, remaining


def _probe_reclamation_domain(host, *, store, challenge, bounds, deadline, provider=None):
    """Observe SH→EX, EX→SH exclusion and actual release on the same object.

    This does not attest backend persistence semantics. Only the original
    validated deployment declaration can provide those commitments.
    """
    binding = validate_reclamation_binding(store.reclamation_binding, store_id=store.store_id)
    if binding is None:
        return False
    root = binding['root_identity']
    if host.provider != root['provider_id'] or host.host_id not in root['host_ids']:
        return False
    path = store.root / store.store_id / 'objects' / challenge.digest
    version = None
    for driver_exclusive in (False, True):
        remaining(deadline)
        with store.file_slots(2), closing(ObjectFileLease(path=path, expected_size=challenge.size_bytes,
                exclusive=driver_exclusive, content_digest=challenge.digest)) as held:
            if held.root_identity != root['root_v2']:
                raise DataflowError('FENCED', 'Reclamation challenge changed its bound root')
            version = held.object_version
            payload = dict(artifact=asdict(challenge), exclusive=not driver_exclusive,
                           root_v2=list(root['root_v2']), object_version=version)
            result = invoke_probe(host, request('lock', payload, bounds), store=store, bounds=bounds,
                                  deadline=deadline, provider=provider)
            if (result.get('complete') is not True or result.get('root_v2') != list(root['root_v2'])
                    or result['result'] != dict(acquired=False, object_version=version)):
                return False
    for exclusive in (False, True):
        payload = dict(artifact=asdict(challenge), exclusive=exclusive,
                       root_v2=list(root['root_v2']), object_version=version)
        result = invoke_probe(host, request('lock', payload, bounds), store=store, bounds=bounds,
                              deadline=deadline, provider=provider)
        if (result.get('complete') is not True or result.get('root_v2') != list(root['root_v2'])
                or result['result'] != dict(acquired=True, object_version=version)):
            return False
    return True
