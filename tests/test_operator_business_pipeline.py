"""Real ordinary search, download, row transformation and graph-write composition."""
import pytest
from runtime_v3_operator_business_scenarios import run_business


@pytest.mark.parametrize('recover',[False,True])
def test_ordinary_business_chain_has_shared_accounting_and_confirmed_output(tmp_path,recover):
    result=run_business(tmp_path/'business',recover=recover)
    assert result['http_requests']==result['charged_requests']==6
    assert result['confirmed_replay'] is recover
