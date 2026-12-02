"""Reusable image responses own bounded bytes, never temporary output URLs."""
import asyncio
import base64
import hashlib
import json

import pytest

from image_http_fixture import fixture_http, picture
from demiflow.operator_llm.media import reusable_image_bytes


@pytest.mark.parametrize('fault', ['uri_only', 'checksum', 'encoding', 'too_wide', 'response_room'])
def test_unreliable_image_response_is_a_miss_before_publication(fault):
    raw = picture()
    record = {'body': {'image_response': 'demiflow.image-response.v1',
        'sha256': hashlib.sha256(raw).hexdigest(), 'data': base64.b64encode(raw).decode()}}
    options = {'limits': {'max_image_bytes': 4096}}
    if fault == 'uri_only':
        record['body'] = {'image': {'uri': 'file:///must-not-be-opened', 'sha256': '0'*64}}
    elif fault == 'checksum':
        record['body']['sha256'] = '0'*64
    elif fault == 'encoding':
        record['body']['data'] = 'not base64!'
    elif fault == 'too_wide':
        options['limits']['max_image_bytes'] = 1
    else:
        options['limits']['max_response_bytes'] = 1
    assert reusable_image_bytes(record, options) is None


@pytest.mark.asyncio
async def test_image_encoding_is_after_optional_admission_and_drains_original_hold(monkeypatch):
    from demiflow.operator_llm.response_records import (
        OptionalResponseRecords, record_response, response_record_policy)
    from demiflow.operator_llm.client import _journal_io
    raw, saved = picture(), []
    owner = OptionalResponseRecords(response_record_policy({'response_records': {}}),
                                   create_task=asyncio.create_task, io_workers=2)
    class Journal:
        records_enabled = True
        optional_records = owner
        def _save_optional(self, operation, request, record):
            assert owner.bytes > 0
            saved.append(record)
            return True
    original = base64.b64encode
    def encode(value):
        assert owner.bytes > 0, 'base64 allocated before the original optional buffer admission'
        return original(value)
    monkeypatch.setattr(base64, 'b64encode', encode)
    record = {'status_code': 200, 'body': {'image': {
        'uri': 'file:///unconfirmed-output', 'sha256': hashlib.sha256(raw).hexdigest()}}}
    assert owner.reserve_lookup()
    assert owner.reserve_lookup()
    await record_response(Journal(), {'request': 'original'}, record, _journal_io, image_bytes=raw)
    assert owner.dropped == 1 and not saved and not owner.pending
    owner.release_lookup()
    owner.release_lookup()
    await record_response(Journal(), {'request': 'original'}, record, _journal_io, image_bytes=raw)
    assert await owner.drain() is None
    assert not owner.pending and owner.bytes == 0 and len(saved) == 1
    assert reusable_image_bytes(saved[0], {'limits': {'max_image_bytes': 4096}}) == raw
    assert 'unconfirmed-output' not in json.dumps(saved)


@pytest.mark.parametrize('wire', ['inline', 'url'])
def test_real_image_record_contains_received_content_and_original_paid_charge(tmp_path, fixture_http, wire):
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.objects import ObjectRef
    from test_managed_image_execution import run_limits
    from test_optional_response_records import _saved
    from test_prompt_image import node, settings
    if wire == 'url':
        fixture_http['mode'] = 'url'
    options = {**settings(tmp_path/'assets'), 'io_workers': 2,
               'response_records': {'reuse': True}}
    with RunContext.start(tmp_path/'run', limits=run_limits()) as run, local_execution():
        row, = node(tmp_path/'assets', fixture_http, [{'instruction': 'paint', 'refs': []}],
                    options=options).take(1)
        assert row['error'] is None
        assert ObjectRef(**row['image']).read(max_bytes=4096) == fixture_http['raw']
        records = _saved(run)
        assert len(records) == 1
        record = json.loads(records[0][1])
        assert reusable_image_bytes(record, options) == fixture_http['raw']
        assert 'image' not in record['body']
        assert run.journal.budget_consumed('requests') == 1
    assert len(fixture_http['requests']) == (2 if wire == 'url' else 1)
