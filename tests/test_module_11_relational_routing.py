"""Original relational selection precedes the one versioned routing codec."""
from dataclasses import replace
import hashlib

import pytest

from demiflow.execution.contracts.dataflow import Distribution, thaw_record_value
from demiflow.execution.contracts.relational_keys import group_key as encode_key
from demiflow.execution.exchange.dataflow_channels import route_record, repartition_records
from demiflow.execution.exchange.dataflow_state import RoutingCounters
from demiflow.operators.relational import group_key_row
from test_runtime_v3_x import make_bounds, make_record
from test_whole_channel_completion import _channel


def spec(version='relational-key-v1'):
    consumers = tuple('c' + str(index) for index in range(32))
    distribution = Distribution('demiflow.distribution.v1', 'hash', consumers, ('k',),
        version, 'sha256_u64be_mod_v1')
    return replace(_channel('grouped', 'p', 'c'), consumer_partitions=consumers,
                   routing='hash', keys=('k',), distribution=distribution)


def target(row, channel):
    raw = encode_key(group_key_row(row, channel.keys), channel.keys).encode('utf-8')
    return channel.consumer_partitions[int.from_bytes(hashlib.sha256(raw).digest()[:8], 'big')
                                       % len(channel.consumer_partitions)]


def test_live_relational_route_keeps_original_rows_and_uses_operator_null_selection():
    channel = spec()
    state = RoutingCounters(values={channel.channel_id: 0}, route_epoch=channel.route_epoch)
    rows = [{'value': 'missing'}, {'k': None}, {'k': True}, {'k': 1}, {'k': [1]}, {'k': (1,)}]
    destinations = []
    for ordinal, row in enumerate(rows):
        record = make_record(row, sequence=ordinal)
        routed, = route_record(record, spec=channel, state=state, producer_partition='p')
        assert routed.record is record
        assert thaw_record_value(record.inline) == row
        assert routed.reader_id == target(row, channel)
        destinations.append(routed.reader_id)
    assert destinations[0] == destinations[1]
    assert state.current_ordinal(channel.channel_id) == len(rows)


def test_typed_record_route_keeps_strict_missing_key_and_original_ordinal():
    channel = spec('typed-record-v3')
    state = RoutingCounters(values={channel.channel_id: 0}, route_epoch=channel.route_epoch)
    with pytest.raises(KeyError, match='k'):
        route_record(make_record({'value': 'missing'}), spec=channel, state=state, producer_partition='p')
    assert state.current_ordinal(channel.channel_id) == 0


def test_repartition_iterator_uses_the_same_selected_relational_values():
    channel, bounds = spec(), make_bounds()
    rows = [{'value': 'missing'}, {'k': None}, {'k': True}, {'k': 1}]
    records = [make_record(row, sequence=index) for index, row in enumerate(rows)]
    iterator = repartition_records(iter(records), exchange=channel, bounds=bounds,
        check_stop=lambda: None, input_size=lambda record: record.encoded_bytes,
        read_row=lambda record: thaw_record_value(record.inline))
    try:
        results = list(iterator)
    finally:
        iterator.close()
    assert [item.reader_id for item in results] == [target(row, channel) for row in rows]
    assert all(item.record is record for item, record in zip(results, records))
