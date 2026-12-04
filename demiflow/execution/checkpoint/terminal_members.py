"""Original current/retired terminal facts in one ACK-qualified consumed range."""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from dataclasses import replace
from .control_workspace import remaining, decode_document


def _fail(message):
    raise DataflowError('FENCED', 'Terminal members: ' + message)


def original_members(coordinator, cut, completions, prefix, *, confirmed=False, retained=()):
    """Bind candidate members to original events; cold members to their ACK.

    Retired facts are never inserted into the current execution window. Their
    complete original work/completion metadata travels with the prefix instead.
    """
    from .chunk_inheritance import identity_work
    from .memory_retirement import _range, _work
    pending = getattr(coordinator, '_pending', {}).get(cut.cut_id)
    def available(*values):
        return remaining(coordinator, retained, cut, completions, prefix, values)
    available()
    retired = {}
    if not confirmed and pending is not None:
        candidates = [f for f in pending.memory_retirements
                      if (f.domain_id, f.output_custody['sink_id']) == (prefix['domain_id'], prefix['sink_id'])]
        if candidates:
            facts, _, _ = _range(coordinator, pending, prefix['domain_id'], prefix['sink_id'])
            retired = {f.terminal_work_id: f for f in facts}
    proofs = prefix.get('member_proofs', {})
    result = {}
    frontier = cut.chunk_frontiers[prefix['domain_id']]
    for item in prefix['ranges']:
        key = item['work_id']
        fact = retired.get(key)
        if fact is not None:
            work, _ = _work(coordinator, fact, retained=(retained, cut, completions, prefix, result))
            value, kind, binding = fact.terminal_completion, 'retired', fact.terminal_binding
            if (item['end'] != fact.output_custody['total_rows']
                    or item['start'] != fact.output_custody['consumed_range'][0]):
                _fail('range differs from original retired output custody')
        elif key in completions:
            value = completions[key]
            work = cut.work_specs.get(key) or identity_work(value)
            kind = 'current'
            binding = {name: getattr(value, name) for name in ('allocation_id', 'boot_id', 'assignment_epoch')}
            if key in cut.work_specs and cut.work_assignments.get(key) != tuple(binding.values()):
                _fail('current completion changed the original frozen physical owner')
        elif confirmed and key in proofs:
            proof = proofs[key]
            from demiflow.execution.contracts.bounded_values import copied_metadata
            raw_work = copied_metadata(proof['work'], bounds=available(result))
            work = decode_document(coordinator, raw_work, type_name='PartitionWork', retained=(retained, cut, completions, prefix, result))
            del raw_work
            raw_completion = copied_metadata(proof['completion'], bounds=available(result, work))
            value = decode_document(coordinator, raw_completion, type_name='WorkCompletion',
                retained=(retained, cut, completions, prefix, result, work))
            del raw_completion
            kind, binding = proof['kind'], proof['terminal_binding']
            if kind != 'retired':
                _fail('current member is absent from its original ACK completion set')
            context = coordinator._action.context
            if ((value.run_id, value.action_id, value.plan_id, value.plan_revision) !=
                    (context.ref.run_id, coordinator._action.action_id,
                     coordinator._physical.plan_id, cut.plan_revision)
                    or value.attempt > context.attempt):
                _fail('retired completion changed its original run, attempt or sealed plan')
            from demiflow.execution.contracts.chunk_work import validate_chunk_work
            validate_chunk_work(work, action_id=value.action_id, plan_revision=value.plan_revision,
                stages=coordinator._physical.stages, splits=coordinator._physical.splits,
                policies=coordinator._physical.chunk_policies, bounds=available(result, work, value))
        else:
            _fail('range has no original received completion')
        if kind == 'retired' and (work.chunk is None
                or (work.chunk.split_ordinal, work.chunk.chunk_ordinal) >= frontier.released_position
                or item['end'] != item['total_rows'] or key in cut.work_specs):
            _fail('retired member changed its original released position')
        result[key] = work, value, kind, binding
        available(result)
    if not set(retired) <= result.keys():
        _fail('same-cut prefix omits unconfirmed retired output')
    if proofs and member_proofs(result, bounds=available(result)) != proofs:
        _fail('persisted proof differs from its original current/retired member')
    return result


def member_proofs(members, *, bounds):
    """Use 16's typed projection, preserving original birth and completion."""
    from demiflow.execution.contracts.terminal_prefix import terminal_member_proof
    from demiflow.execution.contracts.control_memory import owned_control_memory
    result = {}
    # The caller has already charged original members. Charge each produced
    # proof while the next public codec uses the same remaining window.
    for key, (work, value, kind, binding) in members.items():
        held = owned_control_memory(result, maximum=bounds.max_resident_bytes, unique=True)
        if held >= bounds.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Terminal member proofs exhaust original workspace')
        result[key] = terminal_member_proof(work, value, terminal_binding=binding, kind=kind,
            bounds=replace(bounds, max_resident_bytes=bounds.max_resident_bytes - held))
    return result
