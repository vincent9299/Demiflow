"""Original kernel storage attribution, never a grant or a second quota ledger."""
from dataclasses import dataclass, fields, InitVar
import hashlib
from .bounded_values import copied, encoded, decoded, limits
from .local_boundary import _fields, _id, _digest, _uint, _freeze
from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.kernel_spill_scope.v1'
_FIELDS = {'schema','scope_id','run_id','action_id','plan_id','plan_revision',
           'allocation_id','boot_id','work_id','assignment_epoch','stage_id',
           'occurrence_id','kernel_spill_bytes'}


@dataclass(frozen=True)
class KernelSpillScope:
    """Sealed allowance and original current-work identity; 15 authenticates both."""
    schema: str
    scope_id: str
    run_id: str
    action_id: str
    plan_id: str
    plan_revision: int
    allocation_id: str
    boot_id: str
    work_id: str
    assignment_epoch: int
    stage_id: str
    occurrence_id: str
    kernel_spill_bytes: int
    bounds: InitVar[object] = None

    def __post_init__(self, bounds):
        freeze_kernel_spill_scope({f.name:getattr(self,f.name) for f in fields(self)}, bounds=limits(bounds))


def kernel_spill_scope_id(value, *, bounds):
    """Canonical original identity including the compiler-sealed shared ceiling."""
    if type(value) is KernelSpillScope:
        value = {f.name:getattr(value,f.name) for f in fields(value)}
    value = copied(value,bounds=bounds)
    value.pop('scope_id',None)
    _fields(value,_FIELDS-{'scope_id'})
    return hashlib.sha256(encoded(value,bounds=bounds)).hexdigest()


def freeze_kernel_spill_scope(value, *, bounds):
    """Validate only shape/identity; consumers cannot enlarge the authenticated cap."""
    if type(value) is KernelSpillScope:
        value = {f.name:getattr(value,f.name) for f in fields(value)}
    value = copied(value,bounds=bounds)
    _fields(value,_FIELDS)
    if value['schema'] != SCHEMA:
        raise DataflowError('INVALID_CONTRACT','Unknown kernel spill scope version')
    for key in ('run_id','action_id','allocation_id','boot_id','stage_id'): _id(value[key])
    for key in ('scope_id','plan_id','work_id','occurrence_id'): _digest(value[key])
    for key in ('plan_revision','kernel_spill_bytes'): _uint(value[key])
    _uint(value['assignment_epoch'],positive=True)
    if kernel_spill_scope_id(value,bounds=bounds) != value['scope_id']:
        raise DataflowError('FENCED','Kernel spill scope changed its sealed identity or ceiling')
    return _freeze(value)


def make_kernel_spill_scope(value, *, bounds):
    """Seal original fields after the owner has authenticated the work and plan."""
    value = copied(value,bounds=bounds)
    value['scope_id'] = kernel_spill_scope_id(value,bounds=bounds)
    return freeze_kernel_spill_scope(value,bounds=bounds)


def validate_kernel_spill_scope(value, *, assignment, work, assignment_epoch, occurrence_id, kernel_spill_bytes, bounds):
    """Bind the declaration to the actual work and independently sealed allowance."""
    value = freeze_kernel_spill_scope(value,bounds=bounds)
    expected = {k:getattr(assignment,k) for k in ('run_id','action_id','plan_id','plan_revision')}
    expected.update(allocation_id=assignment.lease.allocation_id,boot_id=assignment.lease.boot_id,
        work_id=work.work_id,stage_id=work.stage_id,assignment_epoch=assignment_epoch,
        occurrence_id=occurrence_id,kernel_spill_bytes=kernel_spill_bytes)
    if any(value[k]!=v for k,v in expected.items()):
        raise DataflowError('FENCED','Kernel spill scope differs from current authority or sealed allowance')
    return value


def encode_kernel_spill_scope(value, *, bounds):
    return encoded(freeze_kernel_spill_scope(value,bounds=bounds),bounds=bounds)


def decode_kernel_spill_scope(raw, *, bounds):
    return freeze_kernel_spill_scope(decoded(raw,bounds=bounds),bounds=bounds)


def freeze_spill_usage(value, *, bounds):
    """Categories may overlap; charged_bytes is the original deduplicated charge."""
    value=copied(value,bounds=bounds)
    _fields(value,{'revision','staging_bytes','stable_bytes','capture_bytes','unknown_bytes','charged_bytes'})
    for item in value.values(): _uint(item)
    if max(value[k] for k in value if k!='revision') > value['charged_bytes']:
        raise DataflowError('INVALID_CONTRACT','Spill holding exceeds its actual original charge')
    return _freeze(value)
