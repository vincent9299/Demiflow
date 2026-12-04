"""Q2:09 calls real11 projection, preserving authorized unread finite tails."""
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.terminal_stop import validate_unused_finite_tails
from demiflow.execution.exchange.finite_boundary import project_finite_input_boundary
from test_module_11_finite_unused import authorized, setup
from test_finite_boundary_proof import finite_fixture
from test_runtime_v3_artifact_accounting import store_fixture


def test_original_runner_projects_partial_consumption_and_cold_proof(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        items, producer = finite_fixture(store)
        bounds, store, physical, spec, member, state = setup(items, producer)
        proof = authorized(items)
        r = NS(partition='c', bounds=bounds, services=NS(store=store),
            e=NS(_input_specs=(spec,),_output_specs=(),_channels=state),
            _finite_input=NS(checkpoint_positions=lambda value: {'p':2}),
            _finite_frame_call=lambda fn,*args,**kw:fn(*args,**kw),
            _checkpoint_prefix=dict(inputs=[], outputs=[], output_positions=[]),
            _terminal_stops={'original': (dict(satisfaction=proof), 0)})
        from demiflow.execution.storage.segments import FINITE_RECORDS_MEDIA
        read=store.read
        def metadata_only(ref,**kw):
            assert ref.media_type!=FINITE_RECORDS_MEDIA
            return read(ref,**kw)
        monkeypatch.setattr(store,'read',metadata_only)
        exact=WorkerGraphRunner.checkpoint_exchange_coverage(r)
        assert exact['inputs'][0]['coverage']['ranges']==[[0,2]]
        assert exact['unused_inputs'][0]['coverage']['ranges']==[[2,4]]
        _,_,gap=project_finite_input_boundary(spec=spec,producer_partition='p',target_partition='c',
            manifest_ref=member.manifest_ref,total_frames=4,position=2,bounds=bounds)
        validate_unused_finite_tails(r,[gap],exact,reason='terminal_satisfied')
        with pytest.raises(DataflowError):validate_unused_finite_tails(r,[gap],exact,reason='source_exhausted')
        with pytest.raises(DataflowError):validate_unused_finite_tails(r,[gap],dict(exact,unused_inputs=[]),reason='terminal_satisfied')
        r._terminal_stops={}
        with pytest.raises(DataflowError):WorkerGraphRunner.checkpoint_exchange_coverage(r)
