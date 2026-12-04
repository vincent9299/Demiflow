"""Passive worker placement checks shared by the original physical providers."""
from .contracts import ResourceError, identifier, validate_observation


def running_observation(allocation_id, boot_id, observation, *, work_authority):
    identifier(allocation_id)
    identifier(boot_id)
    if type(work_authority) is not bool:
        raise ResourceError('INVALID_SPEC', 'Work authority selector must be boolean')
    validate_observation(observation)
    if observation['allocation_id'] != allocation_id or observation.get('boot_id') not in (None, boot_id):
        raise ResourceError('FENCED', 'Observation differs from the original allocation birth')
    return (observation['phase'] == 'RUNNING' and observation['observation'] == 'FRESH'
            and observation['cleanup'] != 'CONFIRMED'
            and type(observation.get('provider_uid')) is str and bool(observation['provider_uid'])
            and type(observation.get('effective_resources')) is dict)


class WorkerAuthorityFacts:
    """Remember completed K3 authentication on the same provider-owned birth."""

    def confirm_running_observation(self, scope_id, allocation_id, boot_id, observation):
        """Record successful K3 only after rechecking the original physical birth."""
        if not self.verifies_running_observation(scope_id, allocation_id, boot_id, observation,
                                                 work_authority=False):
            raise ResourceError('FENCED', 'K3 has no original running physical allocation')
        key = (scope_id, boot_id, observation['provider_uid'])
        if self._work_authorities.setdefault(allocation_id, key) != key:
            raise ResourceError('FENCED', 'K3 confirmation changed the original physical birth')

    def _work_authorized(self, scope_id, allocation_id, boot_id, observation):
        return self._work_authorities.get(allocation_id) == (scope_id, boot_id, observation['provider_uid'])
