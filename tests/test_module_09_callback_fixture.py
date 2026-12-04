"""Observe actual callback entries/exits without acquiring execution authority."""
from contextlib import contextmanager
import os
import threading
import time
from _worker_event_fixtures import emit, events


@contextmanager
def observed(path, stage):
    token = f'{stage}:{os.getpid()}:{threading.get_ident()}:{time.monotonic_ns()}'
    emit(path, 'enter', token=token, stage=stage)
    try:
        yield
    finally:
        emit(path, 'exit', token=token, stage=stage)


def scalar(path, stage, *, delay=.005):
    def call(row):
        with observed(path, stage):
            time.sleep(delay)
            return row
    return call


def assert_lifetimes(path, *, limit, minimum=1):
    active, peak, count = set(), 0, 0
    log = events(path)
    for entry in log:
        if entry['event'] == 'enter':
            assert entry['token'] not in active
            active.add(entry['token'])
            peak = max(peak, len(active))
            count += 1
        elif entry['event'] == 'exit':
            assert entry['token'] in active
            active.remove(entry['token'])
    assert not active and minimum <= peak <= limit
    assert count > 0
    return log, peak


PACK = '''
schema_version: demiflow_prompt_pack_v2
prompts:
  enrich:
    version: v1
    model:
      name: local-fixture
      transport: openai_compatible
      base_url_env: DF_V3_NATIVE_TEST_URL
      api_key_env: DF_V3_NATIVE_TEST_KEY
    schema_retries: 0
    response_schema:
      type: object
      additionalProperties: false
      required: [result]
      properties:
        result: {type: string}
    template: '{{ payload | json }}'
'''
