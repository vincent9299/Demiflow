"""Sealed compositions and 08's actual resource binding, never a second grant.

04 proves shared-instance membership and CPU/device/storage requirements. 08
authenticates the admitted request, FRESH observation and actual resource unit.
This module only freezes/checks those original facts and their common identity.
"""
import hashlib
from types import MappingProxyType

from .dataflow_errors import DataflowError
from .bounded_values import copied, measured, encoded, decoded, limits
from .local_boundary import _fields, _digest, _uint, _freeze

COMPOSITION_SCHEMA = 'demiflow.physical_composition.v1'
BINDING_SCHEMA = 'demiflow.physical_binding.v1'
_COMPOSITION = {'schema', 'composition_id', 'required_profile', 'stage_ids',
                'resident_groups', 'fixed_bytes', 'work_window_bytes'}
_BINDING = {'schema', 'run_id', 'action_id', 'attempt', 'fence', 'controller_epoch',
            'plan_id', 'plan_revision', 'scope_id', 'allocation_id', 'boot_id',
            'grant_ref', 'spec_hash', 'observation_revision', 'composition_id', 'effective_resources'}


def _ident(value):
    from .dataflow import _ident as check
    return check(value, 'Original physical identity')


def _resources(value):
    from demiflow.resources.contracts import ResourceProfile, ResourceError
    try:
        ResourceProfile(value)
    except ResourceError as error:
        raise DataflowError('INVALID_CONTRACT', str(error)) from error
    for name, amount in value.items():
        if name not in ('accelerators', 'custom'):
            _uint(amount, positive=True)
    accelerators = value.get('accelerators', ())
    kinds = [item['type'] for item in accelerators]
    if len(kinds) != len(set(kinds)):
        raise DataflowError('INVALID_CONTRACT', 'Resource device kinds must be unique')
    for item in accelerators: _uint(item['count'], positive=True)
    for item in value.get('custom', {}).values(): _uint(item['amount'], positive=True)


def _profile(value):
    if type(value) is not dict or not {'requests'} <= set(value) <= {'requests', 'limits', 'requirements'}:
        raise DataflowError('INVALID_CONTRACT', 'Composition needs the original closed ResourceProfile')
    from demiflow.resources.contracts import ResourceProfile, ResourceError
    try:
        ResourceProfile(value['requests'], value.get('limits'), value.get('requirements'))
    except ResourceError as error:
        raise DataflowError('INVALID_CONTRACT', str(error)) from error
    _resources(value['requests'])
    if value.get('limits') is not None: _resources(value['limits'])


def _covers(actual, required):
    for key, amount in required.items():
        if key not in ('accelerators', 'custom') and actual.get(key, 0) < amount:
            return False
    devices = {item['type']: item['count'] for item in actual.get('accelerators', ())}
    if any(devices.get(item['type'], 0) < item['count'] for item in required.get('accelerators', ())):
        return False
    custom = actual.get('custom', {})
    return all(key in custom and custom[key]['unit'] == item['unit'] and custom[key]['amount'] >= item['amount']
               for key, item in required.get('custom', {}).items())


def physical_composition_id(value, *, bounds):
    """Hash the closed original composition content; 04 still proves its costs."""
    value = copied(value, bounds=bounds)
    _fields(value, _COMPOSITION - {'composition_id'})
    return hashlib.sha256(encoded(value, bounds=bounds)).hexdigest()


def freeze_physical_composition(value, *, bounds):
    """Freeze a finite selected composition, preserving ordered stage identities.

    Resident groups cover selected stages; an instance is counted once. fixed_bytes is the shared
    fixed envelope, including original control/loading costs; sequential work
    windows are checked separately, never summed or inferred from templates.
    """
    value = copied(value, bounds=bounds)
    _fields(value, _COMPOSITION)
    if value['schema'] != COMPOSITION_SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Unknown physical composition version')
    _digest(value['composition_id']); _profile(value['required_profile'])
    stages, groups, windows = value['stage_ids'], value['resident_groups'], value['work_window_bytes']
    if (type(stages) is not list or not 0 < len(stages) <= bounds.max_nodes
            or any(type(key) is not str for key in stages) or len(set(stages)) != len(stages) or type(groups) is not list
            or not 0 < len(groups) <= bounds.max_nodes or type(windows) is not dict or set(windows) != set(stages)):
        raise DataflowError('INVALID_CONTRACT', 'Composition requires complete bounded original stage/window membership')
    for key in stages: _ident(key)
    _uint(value['fixed_bytes'])
    for amount in windows.values(): _uint(amount)
    selected, instances, resident = [], set(), 0
    for group in groups:
        _fields(group, {'instance_id', 'stage_ids', 'resident_bytes'})
        _ident(group['instance_id']); _uint(group['resident_bytes'])
        if (group['instance_id'] in instances or type(group['stage_ids']) is not list
                or not group['stage_ids'] or len(group['stage_ids']) > bounds.max_nodes):
            raise DataflowError('INVALID_CONTRACT', 'Resident instance groups must be bounded and unique')
        for key in group['stage_ids']: _ident(key)
        if group['stage_ids'] != [key for key in stages if key in group['stage_ids']]:
            raise DataflowError('FENCED', 'Resident group changed the original stage order or membership')
        instances.add(group['instance_id']); selected.extend(group['stage_ids']); resident += group['resident_bytes']
    if set(selected) != set(stages):
        raise DataflowError('FENCED', 'Resident groups do not exactly cover the original selected stages')
    needed = resident + value['fixed_bytes'] + max(windows.values())
    if needed >= 2**63 or needed > value['required_profile']['requests']['memory_bytes']:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Composition profile cannot contain its resident/fixed/current work costs')
    if value['composition_id'] != physical_composition_id({k: v for k, v in value.items() if k != 'composition_id'}, bounds=bounds):
        raise DataflowError('FENCED', 'Composition content differs from its original digest')
    return _freeze(value)


def freeze_physical_compositions(value, *, stages, bounds):
    """Check the original plan map, without deriving or changing 04's groups."""
    value = copied(value, bounds=bounds)
    if type(value) is not dict or not value or len(value) > bounds.max_nodes:
        raise DataflowError('INVALID_CONTRACT', 'New physical compositions need a nonempty bounded map')
    stage_map = {s['stage_id'] if type(s) is dict else s.stage_id: s for s in stages}
    result, covered = {}, set()
    for key, item in value.items():
        item = freeze_physical_composition(item, bounds=bounds)
        if key != item['composition_id'] or not set(item['stage_ids']) <= stage_map.keys():
            raise DataflowError('FENCED', 'Composition changed its original plan stage identities')
        for stage_id in item['stage_ids']:
            stage = stage_map[stage_id]
            window = stage.get('work_buffer_bytes') if type(stage) is dict else stage.work_buffer_bytes
            if window is None or window != item['work_window_bytes'][stage_id]:
                raise DataflowError('FENCED', 'Composition window differs from the original sealed stage window')
        result[key] = item; covered.update(item['stage_ids'])
    if covered != stage_map.keys():
        raise DataflowError('FENCED', 'Composition map omits an original executable stage')
    return MappingProxyType(result)


def freeze_physical_binding(value, *, bounds=None):
    """Freeze 08's original actual binding; missing is unknown, never a grant."""
    if value is None: return None
    value = copied(value, bounds=bounds)
    _fields(value, _BINDING)
    if value['schema'] != BINDING_SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Unknown actual physical binding version')
    for name in ('run_id', 'action_id', 'fence', 'scope_id', 'allocation_id', 'boot_id'): _ident(value[name])
    for name in ('plan_id', 'spec_hash', 'composition_id'): _digest(value[name])
    for name in ('attempt', 'controller_epoch', 'plan_revision', 'observation_revision'): _uint(value[name])
    if value['attempt'] != value['controller_epoch']:
        raise DataflowError('FENCED', 'Physical binding changed the original controller epoch')
    from .dataflow_codec import _validate_payload
    _validate_payload(value['grant_ref'], 'ArtifactRef'); _resources(value['effective_resources'])
    return _freeze(value)


def validate_assignment_physical_binding(value, *, assignment, bounds):
    """Common DTO/wire identity check; actual plan/grant proof is still required."""
    value = freeze_physical_binding(value, bounds=bounds)
    if value is None: return None
    from .dataflow_codec import artifact_reference_fields, runtime_scope_id
    get = lambda obj, key: obj[key] if type(obj) is dict else getattr(obj, key)
    lease = get(assignment, 'lease')
    expected = {key: get(assignment, key) for key in ('run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'plan_revision')}
    expected.update(allocation_id=get(lease, 'allocation_id'), boot_id=get(lease, 'boot_id'),
                    controller_epoch=get(assignment, 'attempt'), scope_id=runtime_scope_id(get(assignment, 'plan_id'),get(assignment, 'attempt')))
    ref = get(lease, 'grant_ref'); expected['grant_ref'] = ref if type(ref) is dict else artifact_reference_fields(ref)
    if any(value[key] != expected[key] for key in expected):
        raise DataflowError('FENCED', 'Actual physical binding changed the original assignment or grant reference')
    return value


def validate_physical_assignment(assignment, *, physical, grant, control_bytes, loading_bytes, bounds):
    """09 validates authenticated original plan/grant plus actual resource facts.

    This verifies all resource units, complete identity, selected stages and
    fixed/common costs. It performs no provider IO and does not authenticate
    caller-supplied observations; 08 must have delivered the actual binding.
    """
    from .dataflow_codec import artifact_reference_fields
    value = validate_assignment_physical_binding(assignment.physical_binding, assignment=assignment, bounds=bounds)
    if value is None or physical.physical_compositions is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Original run lacks actual physical composition proof')
    _uint(control_bytes); _uint(loading_bytes)
    grant = copied(grant, bounds=bounds)
    raw = encoded(grant, bounds=bounds)
    ref = assignment.lease.grant_ref
    if (len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest
            or grant.get('physical_ref') != artifact_reference_fields(assignment.sealed.physical_ref)
            or any(grant.get(k) != value[k] for k in ('run_id','action_id','attempt','fence','controller_epoch',
                'scope_id','allocation_id','boot_id','plan_id','plan_revision','composition_id'))
            or (physical.plan_id,physical.plan_revision) != (assignment.plan_id,assignment.plan_revision)):
        raise DataflowError('FENCED', 'Actual binding differs from the original immutable grant/sealed plan')
    original_stages = {stage.stage_id: stage for stage in physical.stages}
    if any(original_stages.get(stage.stage_id) != stage for stage in assignment.stages):
        raise DataflowError('FENCED', 'Assignment changed a sealed stage')
    composition = physical.physical_compositions.get(value['composition_id'])
    if (composition is None or tuple(composition['stage_ids']) != tuple(stage.stage_id for stage in assignment.stages)
            or _freeze(grant.get('resource_profile')) != composition['required_profile']):
        raise DataflowError('FENCED', 'Assignment/grant selected a different sealed composition')
    if (not _covers(value['effective_resources'], composition['required_profile']['requests'])
            or control_bytes + loading_bytes > composition['fixed_bytes']):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Actual resources/fixed envelope cannot contain the original composition')
    return composition


def physical_binding_format_bound(value, *, bounds):
    """Pure shape fee before copying; actual binding validation grants nothing.

    Callers acquire this peak before validate_assignment_physical_binding
    constructs its frozen copies. Measuring must not itself allocate those
    copies or require the not-yet-admitted binding to have been installed.
    """
    fee = measured(value, bounds=bounds)
    from demiflow.resources.contracts import _plain_mapping
    _fields(_plain_mapping(value), _BINDING)
    return MappingProxyType(fee)


def encode_physical_binding(value, *, bounds):
    """Encode the closed actual binding with prior workspace admission."""
    return encoded(freeze_physical_binding(value, bounds=bounds), bounds=bounds)


def decode_physical_binding(raw, *, bounds):
    """Decode one bounded binding; shape validity alone gives no execution right."""
    return freeze_physical_binding(decoded(raw, bounds=bounds), bounds=bounds)
