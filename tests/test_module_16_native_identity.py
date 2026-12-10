"""Local holding identity survives object-address reuse without keeping a pin."""
import gc
import weakref

import pyarrow as pa

from demiflow.execution.contracts.buffer_layout import (
    BufferBlock, buffer_block_holding_facts, native_buffer_holding_facts)
from test_runtime_v3_c import bounds


def block(body):
    layout = dict(schema='demiflow.buffer_layout.v1', records=[dict(value_index=1)],
        values=[dict(kind='bytes', buffer_index=0, offset=0, length=len(body)),
                dict(kind='mapping', fields=[['body', 0]])],
        buffers=[dict(length=len(body), alignment=1)])
    return BufferBlock(layout, (memoryview(body),), body, len(body))


def test_buffer_tokens_never_recycle_and_facts_still_pin_the_actual_owner():
    identities = set()
    for i in range(64):
        value = block(bytes([i]) * 17)
        ref = weakref.ref(value)
        facts = buffer_block_holding_facts(value)
        assert buffer_block_holding_facts(value).identity == facts.identity
        assert facts.identity not in identities
        identities.add(facts.identity)
        del value
        assert ref() is facts.block
        del facts
        assert ref() is None


def test_arrow_weak_identity_has_no_lifetime_pin_and_new_objects_get_new_tokens():
    from demiflow.execution.contracts import buffer_layout as contract
    value = pa.record_batch({'x': [1, 2]})
    ref, address = weakref.ref(value), id(value)
    facts = native_buffer_holding_facts(value, bounds=bounds())
    token = facts.identity
    assert native_buffer_holding_facts(value, bounds=bounds()).identity == token
    assert address in contract._holding_identities
    del value, facts
    gc.collect()
    assert ref() is None and address not in contract._holding_identities
    other = pa.record_batch({'x': [3, 4]})
    assert native_buffer_holding_facts(other, bounds=bounds()).identity != token
