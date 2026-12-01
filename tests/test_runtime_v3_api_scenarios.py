"""Independent real API groups; the full mapping never labels missing work passed."""
from types import SimpleNamespace
import os
import pytest
from runtime_v3_api_scenarios import api_matrix
from runtime_v3_api_catalog import api_symbols


@pytest.mark.parametrize('group',['sources','readers','transforms','relations','terminals','retired','writers','native','models','documents','acquisition','management'])
def test_actual_api_behavior_group(tmp_path,group):
    fx=SimpleNamespace(root=tmp_path, evidence_dir=tmp_path/'evidence',provider=os.environ.get('DF_API_TEST_PROVIDER','local'))
    report=api_matrix(fx,group)
    assert report['api_count']==len(api_symbols())
    assert set(report['api']) == api_symbols()
    assert report['cases']
    assert not report['failed'], {key:value['failed'] for key,value in report['failed'].items()}
    assert report['not_run'] and not report['complete']  # a selected subset is never the full target-census proof
    assert all(report['api'][key]['positive'] or report['api'][key]['disposition']=='retired_preserved_rejection' for key in report['tested'])
