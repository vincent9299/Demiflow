"""Partition binding for the original aggregation algorithms."""
from demiflow.execution.contracts.dataflow import stage_resident_bytes
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.streams import materialize_row as _materialize_row
from demiflow.operators.aggregate import resolve_aggregates


def accumulate_partial(records, *, spec, services):
    from demiflow.operators.aggregate import accumulate_partial as accumulate
    aggregates = resolve_aggregates(spec.configuration, services.programs)
    return accumulate(records, aggregates=aggregates, bounds=services.bounds,
        store=services.store, check_stop=services.check_stop,
        read_row=lambda record: _materialize_row(record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None)))


def merge_partials(partials, *, spec, services):
    from demiflow.operators.aggregate import merge_partials as merge
    if not spec.mergeable:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'non-mergeable kernel cannot decompose into partials')
    aggregates = resolve_aggregates(spec.configuration, services.programs)
    return merge(partials, aggregates=aggregates, bounds=services.bounds,
        store=services.store, check_stop=services.check_stop)


def aggregate_records(program, read_records, *, services, workspace, batch_eligible, node_empty=False,
                      batch_rows=None):
    from demiflow.operators.aggregate import aggregate_records as accumulate
    def call_codec(function, *args, **kwargs):
        return function(*args,
            resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)),
            **kwargs)
    native_rows = (services.constants.get('native_limits') or {}).get('batch_rows', batch_rows or 1)
    return accumulate(program, read_records, bounds=services.bounds,
        resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)),
        batch_rows=min(native_rows, batch_rows or native_rows),
        workspace=workspace, batch_eligible=batch_eligible, call_codec=call_codec, node_empty=node_empty)


def aggregate_window(spec, services):
    from demiflow.execution.contracts.record_codec import resident_limit
    from .dataflow import _occurrence

    assignment = getattr(services, 'assignment', None)
    occurrence = _occurrence(spec)
    stage = next((stage for stage in getattr(assignment, 'stages', ())
                  if occurrence in stage.occurrences), None)
    granted = resident_limit(services.bounds, None if stage is None else stage.resident_bytes)
    reader = granted // 2
    return reader, granted - reader


def finish_aggregate(port, *, spec, services):
    """Fold one closed finite port and return its single, ordinary record."""
    from contextlib import closing
    from demiflow.execution.contracts.record_codec import (
        _decode_payload, _typed_shape, admit_row_copies, admit_workspace, is_arrow_record, metadata_bytes,
        raw_workspace, record_identity,
    )
    from demiflow.execution.storage.arrow_payload import ArrowBatchCache
    from demiflow.execution.storage.streams import read_document
    from .dataflow import RECORD_DOMAIN, _occurrence, _output_record

    occurrence = _occurrence(spec)
    program = services.programs.get(occurrence)
    if program is None or program.kind != 'aggregate' or not isinstance(program.value, tuple):
        raise DataflowError('INVALID_CONTRACT', 'AggregateOp requires its sealed aggregate declarations')
    if tuple(aggregate.name for aggregate in program.value) != tuple(spec.configuration['aggregate_names']):
        raise DataflowError('INVALID_CONTRACT', 'AggregateOp output fields differ from its sealed declarations')
    if not port.eoi:
        raise DataflowError('INVALID_CONTRACT', 'AggregateOp requires true input EOI')
    reader, workspace = aggregate_window(spec, services)
    records, _ = port.bounded_order_records(services, reader, reader, ordered_members=True)

    def read_records(*, codec_call):
        arrow = ArrowBatchCache(services.store, services.bounds, assignment=getattr(services, 'assignment', None))

        def cached_bytes():
            return 0 if arrow.ref is None else (
                arrow.ref.size_bytes + arrow.batch.get_total_buffer_size() + metadata_bytes(arrow.header))

        with closing(records):
            for record in records:
                services.check_stop()
                if record.encoded_bytes > min(services.bounds.max_row_bytes, services.bounds.max_batch_bytes):
                    raise DataflowError('BUDGET_EXCEEDED', 'aggregate row exceeds its sealed payload budget')
                cached = cached_bytes()
                if record.inline is not None:
                    charge = codec_call(admit_row_copies, record.inline, services.bounds, retained_input=cached)
                    row = _materialize_row(record, store=services.store, bounds=services.bounds)
                elif is_arrow_record(record):
                    codec_call(admit_workspace, 12 * record.payload_ref.size_bytes + 16384,
                               services.bounds, retained_input=cached)
                    row = arrow.row(record)
                    charge = _typed_shape(row, services.bounds.max_row_bytes)[1] + 512
                    cached = cached_bytes()
                else:
                    raw = codec_call(read_document, record.payload_ref, services.store, services.bounds,
                                     retained_input=cached, _maximum=services.bounds.max_row_bytes)
                    codec_call(admit_workspace, raw_workspace(raw), services.bounds, retained_input=cached)
                    row = _decode_payload(raw, max_bytes=services.bounds.max_row_bytes)
                    charge = _typed_shape(row, services.bounds.max_row_bytes)[1] + 512
                    del raw
                yield row, record.encoded_bytes, charge, cached
                del row, record

    values = aggregate_records(program.value, read_records, services=services, workspace=workspace,
                               batch_eligible=spec.configuration.get('integer_aggregate_blocks') is True,
                               node_empty=True, batch_rows=spec.configuration.get('aggregate_batch_rows'))
    services.check_stop()
    return _output_record(record_identity([RECORD_DOMAIN, occurrence, 'aggregate', 0]),
                          {'aggregate_index': 0}, values, 0, services, retained=reader)
