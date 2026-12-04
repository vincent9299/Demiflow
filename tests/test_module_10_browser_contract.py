"""M08-C20/K3-4, FOLLOWUP 2026-12-04 + COMMON independent contract tests.

Only09 child_process_intent's return value is substituted with its original
16-validated intent after the real durable ACK.08 namespace/process,10 browser
and HTTP sender,09 envelopes,15 request shares and the HTTP server remain real.
This suite is NOT recorded as a real full-composition acceptance pass.
"""
import pytest
from test_module_10_browser_targets import original, original_one_child, browser_server, bridge_site
import test_module_10_browser_targets as scenarios
import test_module_10_child_sender as sender


@pytest.fixture(autouse=True)
def original_intent_return(monkeypatch):
    scenario = sender.test_actual_child_consumes_redirect_rate_and_keeps_one_sender_on_rebind
    def run(*args, **kwargs):
        return scenario(*args, **kwargs, intent_contract=True)
    monkeypatch.setattr(sender, 'test_actual_child_consumes_redirect_rate_and_keeps_one_sender_on_rebind', run)


def test_frames_redirect_background_and_no_permit(original, tmp_path, browser_server):
    scenarios.test_managed_browser_frame_background_redirect_and_no_permit_no_send(original, tmp_path, browser_server)


def test_cancel_retains_sender_until_tree_exit(original, tmp_path, browser_server):
    scenarios.test_managed_browser_cancel_keeps_quota_until_original_tree_exit(original, tmp_path, browser_server)


def test_post_cookie_redirect_response(original, tmp_path, bridge_site):
    scenarios.test_isolated_browser_cookie_post_redirect_uses_same_original_sender(original, tmp_path, bridge_site)


def test_deadline_keeps_unknown_http_until_actual_two_tree_close(original, tmp_path, browser_server):
    import asyncio
    source = dict(name='browser-fixture',engine='google',backend='browser',enable_http=True,
                  timeout=2,base_url=browser_server[0].replace('127.0.0.1','localhost')+'/hang')
    async def timeout(session,effects,authority,commands,bindings):
        unknown=[]
        effects.unknown_http=unknown.append
        result=await session.search('deadline')
        assert result['engine_receipts'][0]['status']=='timeout', result
        assert len(browser_server[1])==1
        assert effects.finished==[] and len(unknown)==1
        assert original.counts==dict(files=0,memory=0)
        assert session.workers[0].process is None
    sender.test_actual_child_consumes_redirect_rate_and_keeps_one_sender_on_rebind(
        original,tmp_path,({},),browser_server,'deadline','timeout',1,
        source_config=source,exercise=timeout)
