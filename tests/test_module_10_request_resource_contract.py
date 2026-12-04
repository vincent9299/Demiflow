"""Real HTTP boundary cases using the current explicit RuntimeServices ports.

The earlier test factory obtained bindings through journal callbacks. Adapt only
that test factory; its real HTTP, quota ledger and assertions remain unchanged.
"""
import inspect
from types import SimpleNamespace

import pytest

import test_request_client_resource as cases


@pytest.fixture(autouse=True)
def current_service_factory(monkeypatch):
    def namespace(**fields):
        if 'work' in fields and 'assignment_epoch' in fields and 'journal' in fields:
            control = fields['journal'].sender_request_control()
            fields.update(request_bindings=control.keys.bindings, request_control=control)
        return SimpleNamespace(**fields)
    monkeypatch.setattr(cases, 'SimpleNamespace', namespace)


@pytest.mark.asyncio
@pytest.mark.parametrize('name,reader', [
    ('test_real_request_stream_redirect_and_same_scope_instances_charge_separately', None),
    ('test_actual_chunked_response_bound_cannot_be_bypassed', 'request'),
    ('test_actual_chunked_response_bound_cannot_be_bypassed', 'bytes'),
    ('test_actual_chunked_response_bound_cannot_be_bypassed', 'raw'),
    ('test_credentials_body_encoding_and_current_work_fail_before_or_at_real_send', None),
    ('test_total_budget_stops_before_second_http_and_detach_closes_real_owner', None),
    ('test_work_rebind_preserves_proxy_but_never_reuses_prior_authorization', None),
    ('test_metadata_context_is_data_and_uses_original_sender_binding', None),
    ('test_explicit_client_samples_only_real_sends_on_original_optional_ring', None),
])
async def test_current_resource_contract(tmp_path, monkeypatch, name, reader):
    function = getattr(cases, name)
    available = dict(tmp_path=tmp_path, monkeypatch=monkeypatch, reader=reader)
    await function(**{key: available[key] for key in inspect.signature(function).parameters})
