"""Key-only anti join, scan-order reconstruction, then pinned payload hydration."""
from demiflow.execution.contracts.dataflow import clone_record

from demiflow.execution.storage.record_schema import RecordSchemas
from demiflow.execution.kernels.dataflow import _output_record, _OutputBudget
from demiflow.execution.contracts.record_codec import record_identity as _hash_id
from .ordering import build_sort_runs, merge_sort_runs


def fixed_key_projection(spec):
    """Describe the single key required by the sealed finite-key algorithm."""
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    fields = spec.configuration.get('on')
    if not isinstance(fields, (tuple, list)) or len(fields) != 1 or type(fields[0]) is not str:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Fixed key selection requires one sealed key field')
    return fields[0]


def bind_fixed_key_kernel(spec, services, *, left, right):
    """Bind the existing finite algorithm to proven scans and the work's ports.

    Return None before consuming input when this optional algorithm is not
    feasible. Source credits, work ownership and checkpoint timing stay in09.
    """
    from demiflow.execution.contracts.relational_region import KEY_SET_WINDOW
    from demiflow.execution.sources.source_readers import PinnedKeyPayload
    from demiflow.operators.key_exclusion import BatchKeySelection
    maximum = min(KEY_SET_WINDOW, services.bounds.max_resident_bytes)
    if left is None or right is None or not BatchKeySelection.admits(left, right, max_resident_bytes=maximum):
        return None
    payload = PinnedKeyPayload(spec, services)
    if not payload.supports_batch_output():
        return None
    keys = BatchKeySelection(dtype=left.dtype, max_resident_bytes=maximum)
    return FixedKeyKernel(keys, payload, services.check_stop)


class FixedKeyKernel:
    """Finite key-selection state and typed payload output; no runner authority."""
    def __init__(self, keys, payload, check_stop):
        self._keys, self._payload, self._check_stop = keys, payload, check_stop

    def push(self, port, fragment, offset, batch):
        """Consume one admitted left/right key batch with its original positions."""
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if port not in ('left', 'right'):
            raise DataflowError('INVALID_CONTRACT', 'Unknown fixed-key input port')
        self._keys.append('lkeys' if port == 'left' else 'rkeys', fragment, offset, batch)

    def finish(self, *, skip):
        """Yield bounded selected payload batches after true finite input end."""
        from contextlib import closing
        with closing(self._keys.survivors(check_stop=self._check_stop, skip=skip,
                batch_size=self._payload.hydration_rows(bulk=True))) as selections:
            for positions in selections:
                table = self._payload.read_table(positions.column('row_id').to_numpy())
                yield positions, table, self._payload.version

    def close(self):
        """Drop this algorithm's state after the worker closes its output iterator."""
        self._keys = self._payload = None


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
                                 record.sequence, services, material_refs=record.material_refs)
    from contextlib import ExitStack, closing
    from demiflow.operators.ordering import field_sort_key
    from .ordering import _release_runs
    with ExitStack() as cleanup:
        cleanup.callback(pairs.close)
        runs = build_sort_runs(ids(), spec=spec, services=services,
                               key_for_row=lambda row: field_sort_key(row, ('ordinal',), False))
        cleanup.callback(_release_runs, runs, services)
        ordered = cleanup.enter_context(closing(merge_sort_runs(runs, spec=spec, services=services)))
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
            with closing(source.read_rows([r.source_position['row_id'] for r in batch], bulk=bulk)) as rows:
                for original, row in zip(batch, rows, strict=True):
                    out = _output_record(_hash_id([spec.configuration['occurrence_id'],original.record_id]),
                                         original.source_position, row, sequence, services,
                                         material_refs=original.material_refs)
                    budget.charge(out)
                    sequence += 1
                    yield clone_record(out, schema_ref=schema_ref)
