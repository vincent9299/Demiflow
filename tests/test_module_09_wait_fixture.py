"""Original wait-control fixture, independent of legacy SDK entrypoints."""
from collections import deque
from types import SimpleNamespace as NS
import threading
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def _driver(monkeypatch, *, peers=1):
    clock = [0.0]
    monkeypatch.setattr('demiflow.execution.action_driver.dataflow.time.monotonic', lambda: clock[0])
    driver = object.__new__(DataflowExecution)
    driver._checkpoint_deadline = 60.0
    driver._clear_checkpoint_wait()
    driver._checkpoint_requested = True
    driver._cut = driver._publication_future = None
    driver._stopping = False
    driver._idle = set()
    driver._endpoints = {}
    leases = {}
    driver._works = {}
    driver._phase_work_assignments = {}
    from demiflow.execution.hosts.endpoints import _EndpointBase
    for index in range(peers):
        key = 'worker-' + str(index)
        leases[key] = NS(boot_id='boot-' + str(index), partition_ids=('p0',))
        work_id = format(index + 1, '064x')
        endpoint = object.__new__(_EndpointBase)
        endpoint._allocation_id, endpoint._boot_id = key, leases[key].boot_id
        endpoint._lease = leases[key]
        endpoint._activated = True
        endpoint._transport_endpoint = None
        endpoint._work_dispatch = (NS(work_id=work_id, partition_id='p0'), 1)
        endpoint._work_started = True
        endpoint._scope_id = 'scope'
        endpoint._activity_generation = 1
        endpoint._work_binding = (work_id, 1)
        endpoint._last_released_work = None
        endpoint._assignment = NS(run_id='run', attempt=1, fence='fence', plan_revision=0,
            stages=(NS(occurrences=('fold',)),), source_splits=())
        driver._endpoints[key] = endpoint
        driver._works[work_id] = NS(partition_id='p0', source_split_ids=())
        driver._phase_work_assignments[work_id] = (key, leases[key].boot_id, 1)
    driver._scheduler = NS(leases=leases, scope_id='scope')
    driver._graph = NS(nodes=(NS(occurrence_id='fold', kernel=NS(kind='reduce',
        inputs=(NS(requirement='finite_complete'),),
        configuration={'execution_contract': {'business_wait': 'finite_finish'}})),))
    driver._physical = NS(plan_revision=0)
    driver._action = NS(context=NS(attempt=1, fence='fence', ref=NS(run_id='run'),
        limits={'checkpoint_timeout_s': 60}))
    return driver, clock


def _wait(driver, *, generation=1, sequence=1, occurrence='fold', worker='worker-0',
          partition='p0', boot=None, work_id=None, epoch=1):
    from demiflow.execution.contracts.dataflow import WorkerEvent
    event = WorkerEvent(schema='demiflow.dataflow_event.v4', kind='checkpoint_wait',
        operation_id='1' * 64, run_id='run', attempt=1, fence='fence',
        allocation_id=worker, boot_id=boot or driver._scheduler.leases[worker].boot_id,
        plan_revision=0, scope_id='scope', controller_epoch=1,
        payload_ref=None,
        work_id=work_id or driver._endpoints[worker]._work_binding[0], assignment_epoch=epoch,
        payload={'activity_generation': generation, 'sequence': sequence,
                 'partition_id': partition, 'occurrence_id': occurrence})
    driver._update_checkpoint_wait_clock()
    driver._validate_event(event)
    driver._handle_event(event)
    driver._update_checkpoint_wait_clock()
    return event


def _runner():
    runner = object.__new__(WorkerGraphRunner)
    runner._condition = threading.Condition()
    runner._checkpoint_finishes = set()
    runner._checkpoint_business_calls = set()
    runner._checkpoint_wait_requested = False
    runner._checkpoint_wait_signature = None
    runner._checkpoint_wait_sequence = 0
    runner._activity_generation = 0
    runner._wake_generation = 0
    runner.partition = 'p0'
    runner._paused = runner._idle_sent = False
    runner._queue = deque()
    runner.bounds = NS(max_pending_events=8)
    runner.notices = []
    runner._send = lambda kind, payload: runner.notices.append((kind, payload))
    return runner
