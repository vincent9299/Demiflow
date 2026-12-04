"""Original real cumulative-budget fixture, without retired unrelated fetch imports.

Transport and engine are copied from test_resource_budget_native_request.
The search test separately uses the real08 guarded process and an explicitly
fake physical-child journal; cumulative attempts still use the real15 SQLite.
"""
from contextlib import contextmanager
import threading
import time
from demiflow.execution.contracts.dataflow import PartitionWork, WorkerLease
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.journal.resource_budget import ResourceBudgetDeclaration
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.runtime import WorkerJournalClient
from demiflow.planning.dataflow_policy import resolve_runtime_policy
ACTION = 'action-1'
NODE = 'node-1'
SCHEDULER_SCOPE = 'whole-stage-scheduler'

class Transport:
    def __init__(self, store, mailbox):
        self.store, self.mailbox = store, mailbox
        self.lose_one_grant = False
        self.lost_operation = None

    def request(self, event, *, deadline_ms):
        reply = self.mailbox.request(event, deadline_ms=deadline_ms)
        if (self.lose_one_grant and self.lost_operation is None and reply.status == 'ok'
                and event.payload['options'].get('step') == 'extend'):
            self.lost_operation = event.operation_id
            raise DataflowError('UNKNOWN_EFFECT', 'fixture discarded the approved control reply')
        return reply


@contextmanager
def engine(run, policy, *, declaration=None):
    _, bounds = resolve_runtime_policy({}, run.limits, provider='local')
    run.journal.bind_execution_action(run.fence, ACTION, {'kind': 'native-transfer-fixture'})
    action = RunAction(run, ACTION, {'kind': 'native-transfer-fixture'})
    port = DriverArtifactPort(action, bounds=bounds)
    store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='native-store',
                             journal=port, bounds=bounds)
    authority = DriverJournalService(action, store=store, bounds=bounds)
    declaration = declaration or ResourceBudgetDeclaration(identity(policy.declaration()), policy.max_object_bytes,
                                            2 * 1024**2, policy.max_attempts, policy.redirects,
                                            policy.total_timeout_s)
    authority.bind_resource_budget_declarations({NODE: declaration}, scope_id=SCHEDULER_SCOPE, plan_revision=0)
    expiry = int(time.time() * 1000) + bounds.timeout_ms
    grant = document({'grant_id': 'original-test-grant', 'run_id': run.ref.run_id,
                      'attempt': run.attempt, 'fence': run.fence,
                      'scope_id': SCHEDULER_SCOPE, 'controller_epoch': run.attempt,
                      'allocation_id': f'worker-{run.attempt}', 'boot_id': f'boot-{run.attempt}',
                      'expires_at_ms': expiry})
    ref = store.put(iter([grant]), max_bytes=len(grant), media_type='application/json')
    lease = WorkerLease(f'worker-{run.attempt}', f'boot-{run.attempt}', 'stage-1', ('p0',), 'host-1', 'ep-1',
                        ref, expiry)
    work = PartitionWork('demiflow.partition_work.v1', identity('original-search-work'),
                         lease.stage_id, 'p0', (), ())
    authority.register_worker(lease, (NODE,), work=work, assignment_epoch=1)
    mailbox = ControlMailbox(bounds=bounds, check_stop=run.check_stop)
    transport = Transport(store, mailbox)
    owner = WorkerJournalClient(transport=transport, lease=lease, bounds=bounds, action_id=ACTION)
    # This budget-only fixture has no executable plan/program. Read the real
    # grant, then bind its explicitly declared stage membership for09's current
    # original-work check; do not disable the production composition guard.
    from types import SimpleNamespace as NS
    owner._grant()
    owner._grant_assignment = NS(stages=(NS(stage_id=work.stage_id,
        partitions=lease.partition_ids, occurrences=(NODE,)),))
    client = owner.bind_work(work, assignment_epoch=1)
    stopped = threading.Event()
    observed = []

    def pump():
        while not stopped.is_set():
            for event in mailbox.drain(max_events=8):
                current = decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds),
                                      type_name='WorkerEvent', bounds=bounds)
                observed.append(current.operation_id)
                assert authority.submit(current)
            for completion in authority.poll_replies(max_replies=8):
                reply = decode_wire(encode_wire(completion.reply, type_name='ControlReply', bounds=bounds),
                                    type_name='ControlReply', bounds=bounds)
                mailbox.deliver(reply)
                authority.acknowledge_reply(completion)
            stopped.wait(.001)

    serving = threading.Thread(target=pump, daemon=True)
    serving.start()
    try:
        yield authority, client, lease, transport, declaration, bounds, observed
    finally:
        stopped.set()
        serving.join(timeout=5)
        assert not serving.is_alive()
        mailbox.close()
        authority.close(deadline_ms=1000)
        store.close()

