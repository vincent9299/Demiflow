"""Read-only validators for the original closed historical model summaries.

No production report producer or response writer calls this module. Explicit
historical inspection/tests may validate the original per-instance fields;
these values never become current billing, recovery or authorization facts.
"""
from __future__ import annotations

import json
import math
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document

_COUNTS = {'call_records', 'reused', 'input_tokens', 'output_tokens', 'records_without_usage', 'errors'}
_TIMINGS = {'first_byte_s', 'first_event_s', 'first_content_s', 'max_body_gap_s'}
_HIST = {'count', 'total_s', 'bucket_s', 'overflow_count', 'p50_upper_s', 'p95_upper_s'}


def _number(value):
    return (type(value) is int and value >= 0
            or type(value) is float and math.isfinite(value) and value >= 0)


def _histogram(value):
    return (isinstance(value, Mapping) and set(value) == _HIST
        and type(value['count']) is int and value['count'] >= 0
        and type(value['overflow_count']) is int and 0 <= value['overflow_count'] <= value['count']
        and _number(value['total_s']) and type(value['bucket_s']) is float and value['bucket_s'] == .25
        and all(value[k] is None or _number(value[k]) for k in ('p50_upper_s', 'p95_upper_s')))


def validate_summaries(value, *, maximum, max_bytes, kind='embedding'):
    if kind not in {'embedding', 'prompt', 'agent'}:
        raise DataflowError('INVALID_CONTRACT', 'unknown model observation kind')
    if type(value) is not list or len(value) > maximum:
        raise DataflowError('INVALID_CONTRACT', 'model observation instance count exceeds assignment')
    for item in value:
        fields = _COUNTS | {'latency', 'stream_timings'}
        counters = _COUNTS
        if kind == 'embedding':
            fields = fields | {'profiled_batches', 'phases', 'shared_admission'}
            counters = counters | {'profiled_batches'}
        if (type(item) is not dict or set(item) not in (fields, fields | {'shared_admission'})
                or any(type(item[k]) is not int or item[k] < 0 for k in counters)
                or item['reused'] > item['call_records'] or item['records_without_usage'] > item['call_records']
                or not _histogram(item['latency'])
                or type(item['stream_timings']) is not dict or set(item['stream_timings']) != _TIMINGS
                or not all(_histogram(h) for h in item['stream_timings'].values())
                or kind == 'embedding' and (type(item['phases']) is not dict or len(item['phases']) > 32)):
            raise DataflowError('INVALID_CONTRACT', 'invalid model actor observation')
        for key, phase in item.get('phases', {}).items():
            if (type(key) is not str or not 1 <= len(key) <= 64
                    or type(phase) is not dict or set(phase) != {'count', 'total', 'max'}
                    or type(phase['count']) is not int or not 0 <= phase['count'] <= item['profiled_batches']
                    or not _number(phase['total']) or not _number(phase['max']) or phase['max'] > phase['total']):
                raise DataflowError('INVALID_CONTRACT', 'invalid embedding phase observation')
        if 'shared_admission' not in item:
            continue
        gate = item['shared_admission']
        if (type(gate) is not dict or set(gate) not in ({'requests', 'peak', 'wait_s'},
                {'requests', 'peak', 'wait_s', 'adaptive'})
                or any(type(gate[k]) is not int or gate[k] < 0 for k in ('requests', 'peak'))
                or not _number(gate['wait_s'])):
            raise DataflowError('INVALID_CONTRACT', 'invalid model admission observation')
        if 'adaptive' in gate:
            _validate_adaptive(gate['adaptive'])
    # Snapshot copies cannot retain mutable actor state. The original canonical
    # writer checks depth/nodes/bytes before a bounded JSON copy is allocated.
    return json.loads(document(value, max_bytes))


def _validate_adaptive(value):
    from demiflow.services.adaptive_requests import DEFAULTS, request_admission_policy
    counters = {'capacity', 'maximum', 'active', 'peak', 'admitted', 'fresh_responses',
                'adjustments', 'coalesced_transient_failures', 'deferred_transient_failures',
                'transient_window_samples', 'transient_window_failures'}
    fields = counters | {'last_reason', 'policy', 'observed_at', 'stopped', 'recovery_remaining_s'}
    if (type(value) is not dict or set(value) != fields
            or any(type(value[k]) is not int or value[k] < 0 for k in counters)
            or any(type(value[k]) is not str or len(value[k]) > 128 for k in ('last_reason', 'stopped'))
            or not _number(value['observed_at']) or not _number(value['recovery_remaining_s'])
            or type(value['policy']) is not dict or set(value['policy']) != set(DEFAULTS)):
        raise DataflowError('INVALID_CONTRACT', 'invalid adaptive request observation')
    try:
        request_admission_policy(value['policy'])
    except (TypeError, ValueError) as error:
        raise DataflowError('INVALID_CONTRACT', 'invalid observed adaptive policy') from error


def validate_routed_model_summaries(value, *, configuration, max_bytes):
    routes = set(configuration['routes'])
    maximum = configuration.get('concurrency', 1)
    if (not 1 <= len(routes) <= 32 or type(value) is not list or len(value) > maximum * len(routes)):
        raise DataflowError('INVALID_CONTRACT', 'routed model observations exceed declared instance window')
    groups = {}
    for entry in value:
        if (type(entry) is not dict or set(entry) != {'instance', 'route', 'summary'}
                or type(entry['instance']) is not int or not 0 <= entry['instance'] < maximum
                or type(entry['route']) is not str or entry['route'] not in routes):
            raise DataflowError('FENCED', 'routed observation differs from the sealed routes')
        seen = groups.setdefault(entry['instance'], set())
        if entry['route'] in seen:
            raise DataflowError('INVALID_CONTRACT', 'duplicate routed model observation')
        seen.add(entry['route'])
    if any(seen != routes for seen in groups.values()):
        raise DataflowError('INVALID_CONTRACT', 'routed observation omitted a declared child')
    validate_summaries([entry['summary'] for entry in value], maximum=maximum * len(routes),
                       max_bytes=max_bytes, kind='prompt')
    return json.loads(document(value, max_bytes))
