"""Key-only anti join, scan-order reconstruction, then pinned payload hydration."""
from dataclasses import replace
from demiflow.execution.contracts.dataflow import clone_record

from demiflow.execution.storage.record_schema import RecordSchemas
from demiflow.execution.kernels.dataflow import _output_record, _OutputBudget
from demiflow.execution.contracts.record_codec import record_identity as _hash_id
from .ordering import build_sort_runs, merge_sort_runs


def exclude_keys(left, right, *, spec, services):
    from .join_spool import join_pairs
    from demiflow.execution.sources.source_readers import PinnedKeyPayload
    source = PinnedKeyPayload(spec, services)
    schema_ref = RecordSchemas(services).put(source.schema)
    keys = tuple(spec.configuration['on'])
    pairs = join_pairs(left, right, left_keys=keys, right_keys=keys, how='anti', services=services)

    def ids():
        for record, _ in pairs:
            pos = record.source_position
            source.validate_position(pos)
            # The sort relation has only a row ID and two integers. Body fields
            # never enter either the hash relation or the ordering scratch.
            order = source.scan_order(pos)
            yield _output_record(record.record_id, pos, {'ordinal':order, 'row_id':pos['row_id']},
                                 record.sequence, services)
    from ..contracts.dataflow_codec import _thaw_json
    config = _thaw_json(spec.configuration)
    config.update(keys=['ordinal'], descending=False)
    ordering = replace(spec, kind='SortOp', configuration=config)
    runs = build_sort_runs(ids(), spec=ordering, services=services)
    ordered = merge_sort_runs(runs, spec=ordering, services=services)
    bulk = bool(spec.configuration.get('bulk_key_hydration'))
    batch_rows = source.hydration_rows(bulk=bulk)
    pending, sequence, budget = [], 0, _OutputBudget(spec, services, streaming=True)
    def batches():
        for record in ordered:
            pending.append(record)
            if len(pending) == batch_rows:
                yield pending
                pending.clear()
        if pending:
            yield pending

    for batch in batches():
        for original, row in zip(batch, source.read_rows(
                [r.source_position['row_id'] for r in batch], bulk=bulk), strict=True):
            out = _output_record(_hash_id([spec.configuration['occurrence_id'],original.record_id]),
                                 original.source_position, row, sequence, services)
            budget.charge(out)
            sequence += 1
            yield clone_record(out, schema_ref=schema_ref)
