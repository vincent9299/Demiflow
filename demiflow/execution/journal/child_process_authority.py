"""M15 lifecycle authentication; M08 alone observes physical child facts."""
from dataclasses import asdict
import time
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from . import child_process_facts as facts


def _validate(service, event, kind, intent_id, extra):
    from demiflow.execution.contracts.worker_process import validate_child_process_control
    payload = thaw_json(event.payload)
    validate_child_process_control(kind,payload,identity={key:getattr(event,key) for key in
        ('run_id','attempt','fence','scope_id','allocation_id','boot_id')})
    if (event.kind!=kind or payload['intent_id']!=intent_id
            or any(payload.get(key)!=value for key,value in extra.items())):
        raise DataflowError('FENCED','Child lifecycle differs from its authenticated original event')
    service._authorize_worker_rpc(event,payload)
    return payload


def _authorize_in_transaction(service,event,db,*,cleanup=False,occurrence=None):
    binding=service._worker_binding(event.allocation_id,db=db)
    if (binding is None or (binding['action_id'],binding['boot_id'],binding['fence']) !=
            (service._action.action_id,event.boot_id,event.fence)):
        raise DataflowError('FENCED','Child command lost its original parent authorization')
    if not cleanup:
        service._check_model_admission()
        from .resource_fact_ports import resource_fact
        from .request_sender_history import _coordinates
        fact=resource_fact('read_worker_resource_fact',db,allocation_id=event.allocation_id,bounds=service._bounds)
        original=dict(run_id=event.run_id,attempt=event.attempt,fence=event.fence,action_id=service._action.action_id,
            allocation_id=event.allocation_id,boot_id=event.boot_id,scope_id=event.scope_id,
            provider_uid=None if fact is None else fact['provider_uid'])
        if fact is None or not _coordinates(db,original,exited=False,bounds=service._bounds):
            raise DataflowError('FENCED','Child admission lost its original sealed allocation scope')
    if not cleanup and (not binding['business_enabled'] or (binding['work_id'],binding['assignment_epoch']) !=
                         (event.work_id,event.assignment_epoch)):
        raise DataflowError('FENCED','Child admission requires the current original work')
    if occurrence is not None and occurrence not in service._worker_occurrences.get((event.allocation_id,event.boot_id),()):
        raise DataflowError('FENCED','Child occurrence is outside its original assigned stage')


def _verify(service,event,intent_id,*,birth=None,exit_proof=None):
    # This entire provider operation occurs outside the original SQL write lock.
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.execution.hosts import configuration
    verify=getattr(configuration,'verify_child_process_fact',None)
    if verify is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY','Original host child-fact verifier is unavailable')
    observation=RunResourceState(service._journal).read_allocation(event.scope_id,event.allocation_id)
    if observation is None:
        raise DataflowError('FENCED','Child fact has no original physical allocation')
    allocation=dict(scope_id=event.scope_id,allocation_id=event.allocation_id,document=observation)
    run=service._action.context
    deadline=min(time.monotonic()+service._bounds.timeout_ms/1000,
                 run.started+run.limits['timeout_s'],time.monotonic()+run.deadline-time.time())
    if time.monotonic()>=deadline:
        raise DataflowError('DEADLINE_EXCEEDED','Original child verification deadline exhausted')
    verify(worker_host=service._worker_host,allocation=allocation,intent_id=intent_id,birth=birth,
           exit_proof=exit_proof,bounds=service._bounds,deadline=deadline)
    if time.monotonic()>=deadline:
        raise DataflowError('DEADLINE_EXCEEDED','Original child verification deadline exhausted')


def _binding(service,event,member,occurrence):
    from demiflow.execution.contracts.request_shares import RequestSenderBinding
    scope=service._worker_request_scopes.get((event.allocation_id,event.boot_id))
    if service._request_shares is None:
        return None
    if scope is None or scope.binding.work_id!=event.work_id or scope.binding.assignment_epoch!=event.assignment_epoch:
        raise DataflowError('FENCED','Child quota binding has no current sealed occurrence policy')
    refs=scope.policy_refs.get(occurrence)
    if not refs:
        raise DataflowError('FENCED','Child occurrence does not declare a request policy')
    return RequestSenderBinding(event.run_id,event.attempt,event.fence,service._action.action_id,
        member['sender_id'],(event.allocation_id,event.boot_id),tuple(sorted(refs)),
        work_id=event.work_id,assignment_epoch=event.assignment_epoch,scope_id=event.scope_id)


def _reply(member):
    return {key:member[key] for key in ('intent_id','birth_digest','sender_id','request_binding')}


def intent(service,event,*,intent_id,occurrence_id):
    _validate(service,event,'child_process_intent',intent_id,dict(occurrence_id=occurrence_id))
    service._check_model_admission()
    return facts.intent(service._journal,service._fence,event,action_id=service._action.action_id,
        occurrence_id=occurrence_id,bounds=service._bounds,
        authorize=lambda db:_authorize_in_transaction(service,event,db,occurrence=occurrence_id))


def birth(service,event,*,intent_id,birth):
    from demiflow.execution.contracts.worker_process import (
        decode_child_process_fact,encode_child_process_fact,child_process_birth_digest)
    from demiflow.execution.contracts.request_shares import child_request_sender_id
    if not isinstance(birth,dict):
        raw=encode_child_process_fact(birth,bounds=service._bounds)
    else:raw=birth
    typed=decode_child_process_fact(raw,bounds=service._bounds)
    _validate(service,event,'child_process_birth',intent_id,dict(birth=raw))
    service._check_model_admission()
    with service._journal._execution_read(service._fence) as db:
        _,member=facts.read_member(db,event,intent_id,service._bounds)
    digest=child_process_birth_digest(typed)
    if member['birth_digest'] not in (None,digest) or member['state']=='retired':
        raise DataflowError('FENCED','Child birth changed or retired its original intent')
    _verify(service,event,intent_id,birth=typed)
    with service._lock:
        with service._journal.execution_guard(service._fence) as db:
            _authorize_in_transaction(service,event,db,occurrence=member['occurrence_id'])
            key,member=facts.read_member(db,event,intent_id,service._bounds)
            if member['state']=='retired' or member['birth_digest'] not in (None,digest):
                raise DataflowError('FENCED','Child birth changed during original physical verification')
            if (member['work_id'],member['assignment_epoch'])!=(event.work_id,event.assignment_epoch):
                raise DataflowError('FENCED','Child birth ACK must belong to its original intent work')
            if member['state']=='intent':
                member.update(state='born',birth=raw,birth_digest=digest,
                    authorized_work_id=event.work_id,authorized_assignment_epoch=event.assignment_epoch,
                    sender_id=child_request_sender_id(run_id=event.run_id,quota_epoch=event.attempt,
                        scope_id=event.scope_id,allocation_id=event.allocation_id,boot_id=event.boot_id,
                        intent_id=intent_id,birth=typed),binding_occurrence=member['occurrence_id'])
                binding=_binding(service,event,member,member['occurrence_id'])
                member['request_binding']=asdict(binding) if binding is not None else None
                facts.save_member(db,key,member,service._bounds)
            reply=_reply(member)

        # Durable birth precedes the usable ACK. Failure leaves the same born intent
        # and re-entry reinstalls the same transient sender; no new physical spawn.
        if member['request_binding'] is not None:
            from demiflow.execution.contracts.request_shares import RequestSenderBinding
            service._request_shares.register_sender(RequestSenderBinding(**member['request_binding']))
    return reply


def rebind(service,event,*,intent_id,occurrence_id):
    from demiflow.execution.contracts.request_shares import RequestSenderBinding
    _validate(service,event,'bind_child_request_scope',intent_id,dict(occurrence_id=occurrence_id))
    service._check_model_admission()
    with service._lock:
        with service._journal.execution_guard(service._fence) as db:
            _authorize_in_transaction(service,event,db,occurrence=occurrence_id)
            key,member=facts.read_member(db,event,intent_id,service._bounds)
            if member['state']!='born':
                raise DataflowError('FENCED','Only the original unretired physical child may rebind')
            binding=_binding(service,event,member,occurrence_id)
            value=asdict(binding) if binding is not None else None
            same = ((RequestSenderBinding(**member['request_binding']) if member['request_binding'] is not None else None)==binding
                and member['binding_occurrence']==occurrence_id
                and (member['authorized_work_id'],member['authorized_assignment_epoch'])==(event.work_id,event.assignment_epoch))
            if not same:
                if member['authorized_assignment_epoch']>=event.assignment_epoch:
                    raise DataflowError('FENCED','Child rebind must advance its original work epoch')
                old=member['request_binding']
                if old is not None:
                    service._request_shares.require_child_sender_drained(RequestSenderBinding(**old))
                member.update(request_binding=value,binding_occurrence=occurrence_id,
                              authorized_work_id=event.work_id,authorized_assignment_epoch=event.assignment_epoch)
                facts.save_member(db,key,member,service._bounds)
            reply=_reply(member)
        # A committed rebind whose ACK/registration failed retries this exact
        # installation, rather than returning before the original sender exists.
        if binding is not None:
            service._request_shares.register_sender(binding)
        return reply


def retired(service,event,*,intent_id,exit_proof):
    from demiflow.execution.contracts.worker_process import decode_child_process_fact,encode_child_process_fact
    raw=exit_proof if isinstance(exit_proof,dict) else encode_child_process_fact(exit_proof,bounds=service._bounds)
    proof=decode_child_process_fact(raw,bounds=service._bounds)
    _validate(service,event,'child_process_retired',intent_id,dict(exit_proof=raw))
    with service._journal._execution_read(service._fence) as db:
        _,member=facts.read_member(db,event,intent_id,service._bounds)
    if member['birth_digest'] is not None and proof.birth_digest!=member['birth_digest']:
        raise DataflowError('FENCED','Child exit proof differs from original persisted birth')
    if member['state']=='retired':
        if member['exit_proof']!=raw:
            raise DataflowError('FENCED','Child retirement changed its original terminal proof')
        if member['request_binding'] is not None:
            from demiflow.execution.contracts.request_shares import RequestSenderBinding
            service._request_shares.confirm_child_sender_exit(RequestSenderBinding(**member['request_binding']))
        return
    original_birth=decode_child_process_fact(member['birth'],bounds=service._bounds) if member['birth'] else None
    _verify(service,event,intent_id,birth=original_birth,exit_proof=proof)
    with service._lock, service._journal.execution_guard(service._fence) as db:
        _authorize_in_transaction(service,event,db,cleanup=True)
        key,member=facts.read_member(db,event,intent_id,service._bounds)
        if (member['birth_digest'] is not None and proof.birth_digest!=member['birth_digest']
                or member['exit_proof'] not in (None,raw)):
            raise DataflowError('FENCED','Child retirement changed its original terminal proof')
        if member['state']!='retired':
            member.update(state='retired',exit_proof=raw,birth_digest=proof.birth_digest)
            facts.save_member(db,key,member,service._bounds)
    if member['request_binding'] is not None:
        from demiflow.execution.contracts.request_shares import RequestSenderBinding
        service._request_shares.confirm_child_sender_exit(RequestSenderBinding(**member['request_binding']))


def request_binding(service,event,intent_id,*,occurrence=None,cleanup=False):
    from demiflow.execution.contracts.request_shares import RequestSenderBinding
    with service._journal._execution_read(service._fence) as db:
        _,member=facts.read_member(db,event,intent_id,service._bounds)
    if member['state']!='born' or member['request_binding'] is None:
        raise DataflowError('FENCED','Child request has no original born quota binding')
    binding=RequestSenderBinding(**member['request_binding'])
    if binding.sender_id!=member['sender_id']:
        raise DataflowError('FENCED','Child quota identity differs from its original physical birth')
    if not cleanup and ((binding.work_id,binding.assignment_epoch)!=(event.work_id,event.assignment_epoch)
                        or occurrence is not None and member['binding_occurrence']!=occurrence):
        raise DataflowError('FENCED','Child request differs from its current work/occurrence')
    if cleanup and (event.assignment_epoch>binding.assignment_epoch or event.plan_revision!=member['plan_revision']):
        raise DataflowError('FENCED','Child return cannot claim a future work or another plan')
    return binding
