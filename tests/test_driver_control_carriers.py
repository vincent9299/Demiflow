"""Real optional Ray carrier; run explicitly with the isolated Ray interpreter."""
from pathlib import Path
import tempfile

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext


def test_real_ray_pull_and_k3_materialize_only_after_original_raw_admission(tmp_path, monkeypatch):
    import ray
    from runtime_v3_support import _RayDataBlocker
    from demiflow.execution.action_driver.control_residency import _FrameAdmission
    assert Path(ray.__file__).is_file() and not ray.is_initialized()
    admitted, transport_responses = [], []
    reserve = _FrameAdmission.reserve_pull
    def record(port, maximum):
        result = reserve(port, maximum)
        if result:
            admitted.append((maximum, port.owner.budget.usage()['ingress']))
        return result
    monkeypatch.setattr(_FrameAdmission, 'reserve_pull', record)
    decode = _FrameAdmission.decode_frame
    def decoded(port, raw, decoder):
        result = decode(port, raw, decoder)
        if type(result) is dict and set(result) in ({'result'}, {'error'}):
            assert id(port.endpoint) in port.owner._raw
            assert id(result) in port.owner._frames
            transport_responses.append(result)
        return result
    monkeypatch.setattr(_FrameAdmission, 'decode_frame', decoded)
    from demiflow.execution.hosts.pipeline_deployment import PipelineWorkerDeployment, pipeline_worker_binding
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from test_host_domain_proofs import declaration
    with _RayDataBlocker() as blocked:
        try:
            ray.init(address='local', num_cpus=2, num_gpus=0, include_dashboard=False,
                object_store_memory=128*1024**2, _temp_dir=tempfile.mkdtemp(prefix='d13-ray-', dir='/tmp'))
            host = 'ray-' + ray.get_runtime_context().get_node_id()
            capability = declaration(tmp_path, provider='ray_core', hosts=(host,))
            binding = PipelineWorkerDeployment('carrier-ray', 'v1', 'ray_core', ray.get_runtime_context().namespace)
            with pipeline_worker_binding(binding), local_capacity_domain(
                    str(tmp_path / 'capacity'), store_capabilities=capability):
                with RunContext.start(tmp_path/'run', limits={
                        'memory_bytes': 1536 << 20, 'max_scratch_bytes': 384 << 20,
                        'max_state_bytes': 1 << 20, 'max_control_bytes': 24 << 20,
                        'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 60},
                        execution=ExecutionConfig(worker_host_ref='carrier-ray', workers=1, partitions=1)) as run:
                    assert data.range(3).run().committed_output_rows == 3
                    assert not any(run._driver_control_budget.usage().values())
            assert admitted and all(held >= 3*maximum for maximum, held in admitted)
            assert any(type(reply.get('result')) is dict and 'facts' in reply['result']
                       for reply in transport_responses)
            assert any(reply.get('result', False) is None for reply in transport_responses)
        finally:
            ray.shutdown()
        assert not blocked.attempts and not ray.is_initialized()


def test_real_ray_same_pull_retains_refused_input_and_allows_later_release(tmp_path):
    import time
    from types import SimpleNamespace
    import ray
    from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    from demiflow.execution.hosts.ray_endpoints import RayHostEndpoint
    from demiflow.execution.worker.mailbox import ControlMailbox
    from test_control_release_progress import owner_for, release_event
    from test_runtime_v3_journal_wakeup import event, service_env, wait_dispatched

    @ray.remote(num_cpus=1, max_restarts=0, max_task_retries=0)
    class Carrier:
        def __init__(self, bounds, values):
            self.bounds=bounds
            self.mailbox=ControlMailbox(bounds=bounds,check_stop=lambda:None)
            for raw in values:
                self.mailbox.send(decode_wire(raw,type_name='WorkerEvent',bounds=bounds))
            self.pulls=0
        def pull_events(self, limit, encoded=False):
            assert encoded
            self.pulls+=1
            return self.mailbox.drain_encoded(max_events=limit,
                encode=lambda value:encode_wire(value,type_name='WorkerEvent',bounds=self.bounds),
                maximum=MAX_DOCUMENT_BYTES)
        def send(self, raw):
            self.mailbox.send(decode_wire(raw,type_name='WorkerEvent',bounds=self.bounds))
        def deliver_control_reply(self, reply):
            self.mailbox.deliver(reply)
        def pull_count(self):
            return self.pulls

    assert not ray.is_initialized()
    try:
        ray.init(address='local',num_cpus=2,num_gpus=0,include_dashboard=False,
            object_store_memory=128*1024**2,_temp_dir=tempfile.mkdtemp(prefix='d13-release-ray-',dir='/tmp'))
        with service_env(tmp_path) as env:
            owner,budget=owner_for(env)
            blocker=budget.acquire(('held','ordinary'),budget.capacities['control']-budget.usage()['control'])
            actor=Carrier.remote(env.bounds,[encode_wire(event(env,i),type_name='WorkerEvent',bounds=env.bounds)
                                             for i in (1,2)])
            endpoint=RayHostEndpoint.__new__(RayHostEndpoint)
            endpoint._pending_pull,endpoint._pull_limit,endpoint._pull_started=None,0,0.
            endpoint._allocation_id='allocation'
            endpoint._boot_id, endpoint._scope_id = 'boot', 'scope'
            endpoint._assignment = SimpleNamespace(run_id=env.run.ref.run_id,
                attempt=env.run.attempt, fence=env.run.fence, plan_revision=0)
            endpoint._work_binding = (env.work.work_id, 1)
            endpoint._services=SimpleNamespace(bounds=env.bounds,policy=SimpleNamespace(control_timeout_ms=30000))
            endpoint._connector=SimpleNamespace(_actor=lambda allocation:actor)
            endpoint._frame_admission=owner.frame_admission(endpoint)
            try:
                received=endpoint._pull_ready(limit=8,wait_s=30)
                assert len(received)==1 and endpoint._pending_control_bytes is not None
                raw_hold=owner._raw[id(endpoint)]
                assert not raw_hold.released and not env.service.submit(received[0])
                second=endpoint._pull_ready(limit=8)
                assert len(second)==1 and endpoint._pending_control_bytes is None
                assert raw_hold.released and not env.service.submit(second[0])
                deferred = received + second
                original_holds = [owner._events[id(value)] for value in deferred]
                assert ray.get(actor.pull_count.remote())==1  # No second destructive read.
                release=release_event(env)
                ray.get(actor.send.remote(encode_wire(release,type_name='WorkerEvent',bounds=env.bounds)))
                values=endpoint._pull_ready(limit=8,wait_s=30)
                assert values==(release,) and env.service.submit(values[0])
                wait_dispatched(env.service)
                replies=env.service.poll_replies(max_replies=8)
                assert len(replies)==1 and budget.usage()['completion']>0
                assert env.run.journal.budget_consumed('requests')==0
                assert all(not hold.released for hold in original_holds)
                for reply in replies:
                    ray.get(actor.deliver_control_reply.remote(reply.reply))
                    env.service.acknowledge_reply(reply)
                blocker.release()
                for value, hold in zip(deferred, original_holds):
                    assert env.service.submit(value)
                    assert env.service._control_holds[value.operation_id] is hold
                wait_dispatched(env.service)
                replies = env.service.poll_replies(max_replies=8)
                assert len(replies) == 2 and env.run.journal.budget_consumed('requests') == 2
                for reply in replies:
                    ray.get(actor.deliver_control_reply.remote(reply.reply))
                    env.service.acknowledge_reply(reply)
                assert all(hold.released for hold in original_holds)
                assert budget.usage()['ingress']==budget.usage()['completion']==0
            finally:
                ray.kill(actor,no_restart=True)
                blocker.release();owner.close()
    finally:
        ray.shutdown()
