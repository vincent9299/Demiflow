"""Real source reads obey the worker's grant without recharging saved chunks."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_chunk_source_reader import memory_source


def test_refused_source_admission_does_not_advance_and_flush_does_not_charge():
    with memory_source(5, rows=4) as (reader, peer):
        accepted = []
        assert reader.next_chunk(max_records=1, deadline_ms=10,
            before_source_read=lambda: False, after_source_accept=accepted.append) == ('pending', None, 1)
        assert reader.reader._next_sequence == 0 and reader._rows == 0
        assert not accepted and not peer._buffers

        def account(record):
            assert reader._records[-1] is record
            assert reader._rows == 1
            accepted.append(record)

        assert reader.next_chunk(max_records=1, deadline_ms=10,
            before_source_read=lambda: True, after_source_accept=account) == ('pending', None, 1)
        assert len(accepted) == 1 and accepted[0].inline['id'] == 0
        assert accepted[0].encoded_bytes == reader._bytes

        def forbidden(*args):
            pytest.fail('Saved or flushed material must not charge source reads again')

        status, chunk, _ = reader.next_chunk(max_records=10, deadline_ms=10, flush=True,
            before_source_read=forbidden, after_source_accept=forbidden)
        assert status == 'chunk' and chunk.row_count == 1
        assert reader.reader._next_sequence == 1
        # An unsent original descriptor can be redelivered without another read.
        reader._unsent.append(chunk.chunk_ordinal)
        assert reader.next_chunk(max_records=10, deadline_ms=10,
            before_source_read=forbidden, after_source_accept=forbidden) == ('chunk', chunk, 0)
        assert len(accepted) == 1


def test_empty_source_never_reports_an_accepted_record():
    with memory_source(0) as (reader, peer):
        accepted = []
        status, chunk, _ = reader.next_chunk(max_records=1, deadline_ms=10,
            before_source_read=lambda: True, after_source_accept=accepted.append)
        assert status == 'chunk' and chunk.row_count == 0 and chunk.last_in_split
        assert accepted == []


def test_failed_accept_accounting_keeps_original_material_without_next_read():
    with memory_source(3) as (reader, peer):
        def failed(record):
            assert reader._records[-1] is record
            raise DataflowError('FENCED', 'Original grant is no longer usable')

        with pytest.raises(DataflowError, match='Original grant'):
            reader.next_chunk(max_records=3, deadline_ms=10,
                before_source_read=lambda: True, after_source_accept=failed)
        assert reader._rows == 1 and len(reader._records) == 1
        assert reader.reader._next_sequence == 1
        assert reader._records[0].inline['id'] == 0
        assert not peer._buffers


@pytest.mark.parametrize('admission', [1, None, 'allowed'])
def test_invalid_source_admission_cannot_authorize_a_read(admission):
    with memory_source(1) as (reader, peer):
        with pytest.raises(DataflowError, match='exact boolean'):
            reader.next_chunk(max_records=1, deadline_ms=10,
                before_source_read=lambda: admission)
        assert reader.reader._next_sequence == 0 and reader._rows == 0
