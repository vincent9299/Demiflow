"""The actual 14 reader shares one finite proof's retained memory budget."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_channels import read_cut_finite_outputs
from test_module_11_finite_waves import active_sealed
from test_runtime_v3_artifact_accounting import store_fixture


def test_frontier_channel_and_open_spool_read_keep_original_bounds_and_prior_material(tmp_path,monkeypatch):
    from demiflow.execution.storage import reading
    with store_fixture(tmp_path) as (_,store,_):
        _,contribution,_,args=active_sealed(store,sealed=False,include_consumer=False)
        work=args['cut'].work_specs[contribution.work_id]
        original=reading.read_json_artifact; calls=[]
        def observe(store,ref,*,max_bytes,bounds,resident_bytes=None,retained=0):
            calls.append((ref,max_bytes,bounds,resident_bytes,retained))
            return original(store,ref,max_bytes=max_bytes,bounds=bounds,resident_bytes=resident_bytes,retained=retained)
        monkeypatch.setattr(reading,'read_json_artifact',observe)
        successful,pending=read_cut_finite_outputs(contribution,work=work,physical=args['physical'],store=store,bounds=args['bounds'])
        assert not successful and len(pending)==1 and len(calls)==3
        assert all(c[2] is args['bounds'] and c[3]==args['bounds'].max_resident_bytes for c in calls)
        assert calls[0][4]>0 and calls[1][4]>calls[0][4] and calls[2][4]>calls[1][4]
        assert calls[1][1]==calls[0][1]-calls[0][0].size_bytes
        assert calls[2][1]==calls[1][1]-calls[1][0].size_bytes
        monkeypatch.setattr(store,'read',lambda *a,**kw: pytest.fail('IO before original resident budget'))
        with pytest.raises(DataflowError) as raised:
            read_cut_finite_outputs(contribution,work=work,physical=args['physical'],store=store,
                                    bounds=replace(args['bounds'],max_resident_bytes=1))
        assert raised.value.code=='BUDGET_EXCEEDED'
