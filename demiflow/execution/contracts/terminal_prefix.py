"""Frozen actual terminal consumption and its ACK-qualified cut prefix.

Shape validation grants no stop, publication or recovery authority. 03 supplies
actual consumption; 13 adds authenticated prior ACK roots; 12 verifies bytes.
"""
from types import SimpleNamespace, MappingProxyType

from .dataflow_errors import DataflowError
from .local_boundary import _fields, _digest, _uint, _freeze


def _id(value):
    from .dataflow import _ident
    return _ident(value, 'Original terminal identity')

SATISFACTION_SCHEMA = 'demiflow.terminal_satisfaction.v1'
CONSUMPTION_SCHEMA = 'demiflow.terminal_consumption.v1'
PREFIX_SCHEMA = 'demiflow.terminal_prefix.v1'
_BASE = {'schema', 'action_id', 'plan_id', 'plan_revision', 'domain_id', 'sink_id',
         'terminal_id', 'action_kind', 'limit', 'accepted_rows', 'satisfied', 'ranges'}
_RANGE = {'work_id', 'split_ordinal', 'chunk_ordinal', 'last_in_split', 'start', 'end', 'total_rows', 'data_ref'}


def _copy(value, bounds=None):
    from .dataflow_codec import _Projection
    limits = bounds or SimpleNamespace(max_control_bytes=1 << 20, max_depth=32)
    _Projection(limits, emit=False).json(value, 1)
    return _Projection(limits, emit=True).json(value, 1)


def validate_terminal_prefix_shape(value):
    """Validate exact JSON fields/ranges, shared by DTO and pure wire checks."""
    from .dataflow_codec import _validate_payload
    schema = value.get('schema') if type(value) is dict else None
    extra = (set() if schema == SATISFACTION_SCHEMA else {'cut_id'} if schema == CONSUMPTION_SCHEMA
             else {'cut_id', 'prior_ack', 'confirmed_work'} if schema == PREFIX_SCHEMA else None)
    if extra is None:
        raise DataflowError('INVALID_CONTRACT', 'Unknown terminal consumption proof version')
    _fields(value, _BASE | extra)
    for name in ('action_id', 'sink_id', 'terminal_id'):
        _id(value[name])
    for name in ('plan_id', 'domain_id'):
        _digest(value[name])
    if 'cut_id' in extra:
        _digest(value['cut_id'])
    for name in ('plan_revision', 'limit', 'accepted_rows'):
        _uint(value[name])
    if value['action_kind'] != 'take' or value['satisfied'] is not True or value['accepted_rows'] != value['limit']:
        raise DataflowError('FENCED', 'Terminal satisfaction requires the sealed take limit and actual accepted count')
    if type(value['ranges']) is not list or len(value['ranges']) > 16384:
        raise DataflowError('INVALID_CONTRACT', 'Terminal proof requires bounded ordered original work ranges')
    seen, previous, rows, seen_new = set(), None, 0, False
    for item in value['ranges']:
        _fields(item, _RANGE)
        _digest(item['work_id'])
        for name in ('split_ordinal', 'chunk_ordinal', 'start', 'end', 'total_rows'):
            _uint(item[name])
        if (type(item['last_in_split']) is not bool or not item['start'] <= item['end'] <= item['total_rows']
                or item['work_id'] in seen):
            raise DataflowError('INVALID_CONTRACT', 'Terminal proof changed or duplicated an original work range')
        _validate_payload(item['data_ref'], 'ArtifactRef')
        if item['data_ref']['media_type'] != 'application/x-demiflow-sink-manifest-v3':
            raise DataflowError('INVALID_CONTRACT', 'Terminal range requires its original work output material')
        if previous is not None:
            position = (item['split_ordinal'], item['chunk_ordinal'])
            expected = ((previous['split_ordinal'] + 1, 0) if previous['last_in_split'] else
                        (previous['split_ordinal'], previous['chunk_ordinal'] + 1))
            if position != expected or previous['end'] != previous['total_rows']:
                raise DataflowError('FENCED', 'Terminal ranges have a hole or continue after a partial work')
        if seen_new and item['start']:
            raise DataflowError('FENCED', 'Confirmed terminal prefix creates a hole after newly consumed output')
        seen_new |= item['start'] < item['end']
        seen.add(item['work_id']); previous = item
        rows += item['end'] - item['start']
    if rows > value['accepted_rows']:
        raise DataflowError('FENCED', 'Terminal cut prefix exceeds actual accepted output')
    if schema == PREFIX_SCHEMA:
        prior, confirmed = value['prior_ack'], value['confirmed_work']
        if type(confirmed) is not dict or not set(confirmed) <= seen:
            raise DataflowError('FENCED', 'Confirmed prefix names work outside the original accepted window')
        if prior is None:
            if confirmed:
                raise DataflowError('FENCED', 'Prefix roots cannot invent a prior ACK')
        else:
            _fields(prior, {'commit_id', 'cut_id', 'sequence'})
            _digest(prior['commit_id']); _digest(prior['cut_id']); _uint(prior['sequence'])
            if prior['cut_id'] == value['cut_id']:
                raise DataflowError('FENCED', 'Prior ACK cannot be the current unconfirmed cut')
        for ref in confirmed.values():
            _validate_payload(ref, 'ArtifactRef')
            if ref['media_type'] != 'application/x-demiflow-sink-manifest-v3':
                raise DataflowError('INVALID_CONTRACT', 'Prior prefix requires its original work material')
        if any(item['start'] and item['work_id'] not in confirmed for item in value['ranges']):
            raise DataflowError('FENCED', 'A nonzero work prefix requires its authenticated prior root')
    return value


def freeze_terminal_prefix(value, *, bounds=None):
    """Bound before copying and freeze the original fact; perform no IO."""
    value = _copy(value, bounds)
    validate_terminal_prefix_shape(value)
    if bounds is not None and len(value['ranges']) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Terminal prefix exceeds its original work window')
    return _freeze(value)


def qualify_terminal_prefix(consumption, *, prior_ack, confirmed_work, bounds):
    """13 calls after authenticating the same previous ACK, including no ACK."""
    value = _copy(freeze_terminal_prefix(consumption, bounds=bounds), bounds)
    if value['schema'] != CONSUMPTION_SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Cut prefix requires the original cut consumption facts')
    value.update(schema=PREFIX_SCHEMA, prior_ack=prior_ack, confirmed_work=confirmed_work)
    return freeze_terminal_prefix(value, bounds=bounds)


def terminal_satisfaction_digest(value, *, bounds=None):
    from .recovery_contract import identity
    value = _copy(freeze_terminal_prefix(value, bounds=bounds), bounds)
    value = {key: item for key, item in value.items() if key in _BASE}
    value['schema'] = SATISFACTION_SCHEMA
    return identity(value)


def validate_drained_terminal_prefix(prefix, *, schema, completion, cut_id, domain_id, sink_id, row_count):
    if schema == 'demiflow.drained_domain_output.v1':
        if prefix is not None:
            raise DataflowError('INVALID_CONTRACT', 'Historical drained output cannot acquire new proof')
        return
    if schema != 'demiflow.drained_domain_output.v2':
        raise DataflowError('INVALID_CONTRACT', 'Unknown drained output version')
    if completion != 'terminal_satisfied':
        if prefix is not None:
            raise DataflowError('INVALID_CONTRACT', 'Ordinary drained prefix cannot carry terminal stop authority')
        return
    validate_terminal_prefix_shape(prefix)
    if (prefix['schema'] != PREFIX_SCHEMA or (prefix['cut_id'], prefix['domain_id'], prefix['sink_id']) !=
            (cut_id, domain_id, sink_id) or sum(r['end'] - r['start'] for r in prefix['ranges']) != row_count):
        raise DataflowError('FENCED', 'Terminal prefix differs from its original drained output')


def terminal_prefix_root_values(prefix):
    """Original passive refs, also usable by pure wire validation without DTOs."""
    if prefix is None:
        return ()
    return (*(item['data_ref'] for item in prefix['ranges']), *prefix['confirmed_work'].values())


def terminal_prefix_roots(prefix):
    """Only current work and prior prefix roots; never retain an entire ACK chain."""
    from .dataflow import ArtifactRef
    return tuple(ArtifactRef(**dict(ref)) for ref in terminal_prefix_root_values(prefix))


def terminal_prefix_consumed_work_ids(prefix):
    if prefix is None:
        return frozenset()
    return frozenset(item['work_id'] for item in prefix['ranges'] if item['end'] == item['total_rows'])


def terminal_domain_consumed(outputs):
    """A work is wholly consumed only when every early-stop sink covers it."""
    result = {}
    for domain, completion, prefix in outputs:
        if completion == 'terminal_satisfied':
            full = terminal_prefix_consumed_work_ids(prefix)
            result[domain] = result[domain] & full if domain in result else full
    return result


def validate_terminal_prefix_owner(prefix, *, action_id, plan_id, plan_revision, terminal_id, limit, bounds):
    """Match caller-authenticated sealed action facts; never infer fulfillment."""
    prefix = freeze_terminal_prefix(prefix, bounds=bounds)
    _uint(plan_revision); _uint(limit)
    if any(prefix[name] != expected for name, expected in dict(action_id=action_id, plan_id=plan_id,
            plan_revision=plan_revision, terminal_id=terminal_id, limit=limit).items()):
        raise DataflowError('FENCED', 'Terminal proof differs from the original sealed action')
    return prefix


def require_terminal_prefix_recovery(output, *, bounds):
    """Keep legacy confirmed output readable without promoting it to a new resume."""
    if output.completion != 'terminal_satisfied':
        return None
    if output.schema != 'demiflow.drained_domain_output.v2' or output.terminal_prefix is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Terminal recovery requires its original ACK-qualified prefix')
    return freeze_terminal_prefix(output.terminal_prefix, bounds=bounds)


def terminal_satisfied_command(satisfaction, *, run_id, allocation_id, boot_id, work, assignment_epoch, bounds):
    """03 encodes actual terminal fulfillment for one original upstream work."""
    from .dataflow_codec import wire_digest
    value = _copy(freeze_terminal_prefix(satisfaction, bounds=bounds), bounds)
    if value['schema'] != SATISFACTION_SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Terminal stop requires the original unqualified satisfaction facts')
    result = dict(schema='demiflow.terminal_satisfied_control.v1', kind='terminal_satisfied',
        run_id=run_id, allocation_id=allocation_id, boot_id=boot_id, work_id=work.work_id,
        assignment_epoch=assignment_epoch, work_digest=wire_digest(work, 'PartitionWork', bounds),
        satisfaction=value, satisfaction_digest=terminal_satisfaction_digest(value, bounds=bounds))
    return _copy(decode_terminal_satisfied_command(result, bounds=bounds), bounds)


def decode_terminal_satisfied_command(value, *, bounds):
    if type(value) in (dict, MappingProxyType) and value.get('schema') == 'demiflow.terminal_satisfied_control.v2':
        from .work_satisfaction import decode_work_satisfied_command
        return decode_work_satisfied_command(value, bounds=bounds)
    value = _copy(value, bounds)
    _fields(value, {'schema', 'kind', 'run_id', 'allocation_id', 'boot_id', 'work_id',
                    'assignment_epoch', 'work_digest', 'satisfaction', 'satisfaction_digest'})
    if value['schema'] != 'demiflow.terminal_satisfied_control.v1' or value['kind'] != 'terminal_satisfied':
        raise DataflowError('INVALID_CONTRACT', 'Unknown terminal stop command')
    for name in ('run_id', 'allocation_id', 'boot_id'):
        _id(value[name])
    for name in ('work_id', 'work_digest', 'satisfaction_digest'):
        _digest(value[name])
    _uint(value['assignment_epoch'], positive=True)
    facts = freeze_terminal_prefix(value['satisfaction'], bounds=bounds)
    if facts['schema'] != SATISFACTION_SCHEMA or terminal_satisfaction_digest(facts, bounds=bounds) != value['satisfaction_digest']:
        raise DataflowError('FENCED', 'Terminal stop proof changed its original actual prefix')
    return _freeze(value)


def validate_terminal_stop_owner(command, *, assignment, work, assignment_epoch, bounds):
    from .dataflow_codec import wire_digest
    command = decode_terminal_satisfied_command(command, bounds=bounds)
    facts, lease = command['satisfaction'], assignment.lease
    if ((command['run_id'], command['allocation_id'], command['boot_id'], command['work_id'], command['assignment_epoch']) !=
            (assignment.run_id, lease.allocation_id, lease.boot_id, work.work_id, assignment_epoch)
            or command['work_digest'] != wire_digest(work, 'PartitionWork', bounds)
            or (facts['action_id'], facts['plan_id'], facts['plan_revision']) !=
                (assignment.action_id, assignment.plan_id, assignment.plan_revision)):
        raise DataflowError('FENCED', 'Terminal stop belongs to another physical or logical work')
    if command['schema'] == 'demiflow.terminal_satisfied_control.v2':
        from .work_satisfaction import validate_work_satisfaction_owner
        validate_work_satisfaction_owner(facts,assignment=assignment,work=work,
            assignment_epoch=assignment_epoch,bounds=bounds)
    return command


def validate_terminal_completion_stop(completion, satisfaction, *, bounds):
    """09/13 link the exact completion to the original stop, including cold proof."""
    if type(satisfaction) in (dict, MappingProxyType) and satisfaction.get('schema') == 'demiflow.work_satisfaction.v1':
        from .work_satisfaction import validate_work_completion_satisfaction
        value = validate_work_completion_satisfaction(completion,satisfaction,bounds=bounds)
        if completion.work_satisfaction != value:
            raise DataflowError('FENCED','Completion omitted or changed its original satisfaction')
        return
    facts = freeze_terminal_prefix(satisfaction, bounds=bounds)
    if ((completion.action_id, completion.plan_id, completion.plan_revision) !=
            (facts['action_id'], facts['plan_id'], facts['plan_revision'])
            or completion.completion_reason != 'terminal_satisfied'
            or completion.terminal_stop_digest is None
            or completion.terminal_stop_digest != terminal_satisfaction_digest(satisfaction, bounds=bounds)):
        raise DataflowError('FENCED', 'Terminal completion lacks its original satisfaction authorization')
