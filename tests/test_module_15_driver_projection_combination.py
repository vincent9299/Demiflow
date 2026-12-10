"""Actual M03 public consumers with M15, no whole-engine acceptance claim."""
from types import SimpleNamespace
import pytest
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.action_driver.control_residency import DriverControlResidency
from demiflow.execution.journal.run_telemetry import observe_stream_progress, record_execution_metadata
from test_module_15_restored_metrics import execution_for, image_for
from test_module_15_typed_closures import stored, put
from demiflow.execution.contracts.recovery_contract import document

pytestmark=pytest.mark.skipif(not hasattr(DataflowExecution,'_restore_node_metrics'),
                             reason='requires actual M03 public owner projection callers')


def test_original_driver_installs_same_hold_labels_and_unknown_bases(tmp_path):
    with stored(tmp_path) as (journal,store,bounds):
        fixture,budget=execution_for(store,bounds)
        fixture._control_residency.close()
        driver=object.__new__(DataflowExecution)
        driver.__dict__.update(fixture.__dict__)
        del driver.observation_snapshot
        driver._action.context=SimpleNamespace(journal=journal,ref=object())
        driver._graph.dag_id='graph';driver._physical.plan_id='plan'
        driver._track_input_progress=True
        driver._failure=None;driver._state='running';driver._terminal_result=None
        driver._confirmed_rows=None;driver._driver_diagnostics=None
        driver._control_residency=DriverControlResidency(driver,budget)
        journal.bind_source('fence','action-dataflow-sealed',dict(observation_labels={'map':'original map'}))
        ref=put(store,document(dict(schema='demiflow.worker-frontier.v3',metrics={})), 'application/json')
        original=driver._control_residency._retained
        try:
            labels=driver._load_observation_labels()
            with pytest.raises(TypeError):labels['map']='changed'
            driver._restore_node_metrics(image_for(driver,ref))
            assert driver._control_residency._retained is original and not original.released
            assert driver._node_metrics=={} and driver._restored_chunk_metric_rows=={}
            assert driver._unavailable_node_metric_bases=={('source','p0'),('map','p0')}
            held=budget.usage()['control']
            stats=SimpleNamespace(metrics={})
            assert observe_stream_progress(driver,stats,labels=labels)==0
            assert stats.stages['original map']['emitted'] is None
            assert budget.usage()['control']==held
            request=SimpleNamespace(observe=lambda _:None,source=object(),action=driver._action)
            projection=record_execution_metadata(request,driver,initialize=True,force=True)
            assert projection['rows_output'] is None
            assert projection['diagnostics']['action_id']=='action'
            assert budget.usage()['control']==held
        finally:driver._control_residency.close()
        assert budget.usage()['control']==0


def test_actual_driver_receiver_transfers_original_hold_until_reply_ack(tmp_path):
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from test_module_15_request_lifecycle import _service
    service,journal=_service(tmp_path)
    fixture,budget=execution_for(None,service._bounds,capacity=128<<20)
    fixture._control_residency.close()
    fixture._action.action_id='action-1'
    ingress=DriverControlResidency(fixture,budget)
    service.bind_control_budget(budget)
    service.bind_control_ingress(ingress)
    event=WorkerEvent('demiflow.dataflow_event.v3','check_grant','a'*64,'run',1,'fence','a','boot-a',0,'scope',1,None,{})
    original=ingress.acquire(128<<10,lane='control')
    ingress.accept_decoded_event(event,original)
    try:
        assert service.submit(event)
        with service._queue.all_tasks_done:
            assert service._queue.all_tasks_done.wait_for(lambda:service._queue.unfinished_tasks==0,timeout=2)
        assert service._control_holds[event.operation_id] is original
        assert id(event) not in ingress._events and not original.released
        service.close(deadline_ms=1000)
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with pytest.raises(DataflowError):service.unbind_control_ingress(ingress)
        for reply in service.poll_replies(max_replies=8):service.acknowledge_reply(reply)
        service.unbind_control_ingress(ingress)
        assert original.released
    finally:
        service.close(deadline_ms=1000)
        ingress.close()
    assert not any(budget.usage().values())
