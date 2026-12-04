"""Native worker fixture for 13 capture/restore tests; no retired executor entry."""
from contextlib import contextmanager
import time
from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork, WorkerLease, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id, encode_wire
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_published_gc import put


def _completion_ref(store, service, lease, work, epoch, *, plan_revision=0):
    from test_work_completion_contract import completion
    action = service._action
    run = action.context
    owner = identity(['work-completion-owner-v1', run.ref.run_id, action.action_id,
                      lease.allocation_id, lease.boot_id, work.work_id, epoch])
    value = completion(run_id=run.ref.run_id, action_id=action.action_id, attempt=run.attempt, fence=run.fence,
        plan_revision=plan_revision, stage_id=work.stage_id, partition_id=work.partition_id,
        work_id=work.work_id, participant_id=compute_participant_id(work.stage_id, work.partition_id),
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=epoch)
    ref = put(store, encode_wire(value, type_name='WorkCompletion', bounds=store._bounds), WORK_COMPLETION_MEDIA)
    assert store.retain_closure(ref, owner=owner).present
    return ref, owner


class _Loopback:
    def __init__(self, store, service):
        self.store = store
        self.service = service

    def request(self, event, *, deadline_ms):
        return self.service.dispatch_reply(event)


@contextmanager
def _bound_worker(tmp_path, *, partitions=('partition-1',), configure=None, occurrence='occurrence',
                  ceiling=4 * 1024**2):
    from test_module_13_p_fixture_support import transaction_seal_scope
    with transaction_seal_scope(), store_fixture(tmp_path, ceiling=ceiling) as (run, root, port):
        service = DriverJournalService(port._action, store=root, bounds=root._bounds)
        if configure is not None:
            configure(service)
        allocation, boot, stage = ('allocation-1', 'boot-1', 'stage-1')
        partition = partitions[0]
        action = service._action.action_id
        grant = ArtifactRef('a' * 64, 1, root.store_id, 'a' * 64, 'application/octet-stream')
        lease = WorkerLease(allocation, boot, stage, partitions, 'host-1', 'endpoint', grant,
                            int(time.time() * 1000) + 100000)
        work = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(action, 0, stage, partition),
                             stage, partition, (), ())
        service.register_worker(lease, (occurrence,), work=work, assignment_epoch=3)
        from demiflow.execution.contracts.dataflow import WorkerAssignment, SealedExecution
        from test_runtime_v3_c import make
        stage_spec = make('StageSpec', stage_id=stage, occurrences=(identity(occurrence),), partitions=partitions)
        assignment = WorkerAssignment('demiflow.dataflow_assignment.v3', run.ref.run_id, action,
            run.attempt, run.fence, identity('fixture-plan'), 0, lease,
            SealedExecution(grant, grant, (), grant, grant, (), grant), (stage_spec,), (), (), (), (), root._bounds)
        client = WorkerJournalClient(transport=_Loopback(root, service), lease=lease, bounds=root._bounds,
                                     action_id=action, assignment=assignment)
        client._grant_doc = {'run_id': run.ref.run_id, 'attempt': run.attempt, 'fence': run.fence,
                             'scope_id': 'scope-1', 'controller_epoch': run.attempt}
        view = client.bind_work(work, assignment_epoch=3)
        store = root.with_journal(view)
        try:
            yield root, service, lease, work, view, store
        finally:
            store.close()
            service.close(deadline_ms=1000)
            root.close()


def _close_business(service, lease, work, epoch):
    service.register_worker(lease, ('occurrence',), work=work, assignment_epoch=epoch, business_enabled=False)


def _release(service, lease, work, ref, epoch=3):
    return service.release_work(lease, work_id=work.work_id, assignment_epoch=epoch, completion_ref=ref)



def receipt_driver(coordinator, registration, value):
    """Exercise actual 03/08 receipt preflight with the original capture identity."""
    from types import SimpleNamespace
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.hosts.endpoints import _EndpointBase
    driver = DataflowExecution.__new__(DataflowExecution)
    driver._physical, driver._action, driver._checkpoint = coordinator._physical, coordinator._action, coordinator
    capture = SimpleNamespace(capture_id=registration.capture_id, cut=registration.request,
        cut_id=registration.request.cut_id, work_id=value.work_id, assignment_epoch=value.assignment_epoch)
    endpoint = _EndpointBase.__new__(_EndpointBase)
    endpoint._allocation_id, endpoint._boot_id = value.allocation_id, value.boot_id
    endpoint._cuts, endpoint._checkpoint_captures = {}, {capture.capture_id: capture}
    endpoint._services = SimpleNamespace(bounds=coordinator._physical.bounds)
    endpoint._activity_generation = 11
    endpoint._business_batch = endpoint._work_binding = None
    driver._publication_receipt_targets = ((endpoint, value, registration.capture_id),)
    driver._restored_window_frontiers = {}
    return driver


def whole(pid='partition-1'):
    return PartitionWork('demiflow.partition_work.v1',compute_whole_work_id('action-1',0,'stage-1',pid),
        'stage-1',pid,(),())


def blocks(store,bounds,pid='partition-1'):
    from types import SimpleNamespace
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    return TerminalBlocks(SimpleNamespace(store=store,bounds=bounds,check_stop=lambda:None),pid,partitioned=False)


def add(writer,values,bounds):
    from test_runtime_v3_d import make_record
    from demiflow.execution.contracts.record_codec import encode_frame
    for value in values:
        item=make_record(value,{'id':value},bounds)
        writer.append(item,encode_frame(item,bounds))


def prepared(writer,work,store,bounds):
    from demiflow.execution.outputs.manifests import build_work_manifest,MANIFEST_MEDIA
    from demiflow.execution.contracts.recovery_contract import document
    value=build_work_manifest(action_id='action-1',sink_id='sink',work=work,
        partitions=writer.manifest_partitions(),columns=['id'],schema_ref=None,non_mapping_values=False,bounds=bounds)
    raw=document(value,bounds.max_control_bytes)
    return store.put(iter((raw,)),max_bytes=len(raw),media_type=MANIFEST_MEDIA)


def combine(refs,works,store,bounds,previous=None):
    from demiflow.execution.outputs.combine import combine_prepared_sinks
    return combine_prepared_sinks(tuple(refs),sink_id='sink',store=store,bounds=bounds,
        expected_work={work.work_id:work for work in works},confirmed_prefix=previous)
