"""Pure complete-input proofs for the actual finite operator implementation.

The compiler supplies original source proofs and the already selected working
grant. This query neither allocates memory nor establishes source provenance.
Unknown input grammar or an algorithm without a complete proof stays finite.
"""
from collections.abc import Mapping
from dataclasses import replace
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import Bounds, KernelSpec, RuntimePolicy
from demiflow.execution.contracts.dataflow_errors import DataflowError


def finite_input_residency(spec, *, input_bounds, bounds, memory_bytes, policy):
    """Prove closed-source repartition or bounded sort in original P/C/E.

    All rows can be pushed before EOI. The original spool retains them in P;
    partition_records then emits one BlockPartition clone at a time. Both the
    full original input and one output/codec peak must fit simultaneously.
    Whole-write seals, joins, native backing and arbitrary callbacks
    need their own proofs and cannot borrow this one.
    """
    if type(spec) is not KernelSpec or type(bounds) is not Bounds or type(policy) is not RuntimePolicy:
        raise DataflowError('INVALID_CONTRACT', 'Finite residency requires original sealed inputs')
    if type(memory_bytes) is not int or not 0 < memory_bytes < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Finite residency requires the original working grant')
    if (spec.kind not in ('RepartitionOp', 'SortOp') or spec.state != 'none' or spec.effect != 'pure'
            or spec.implementation_ref is not None
            or len(spec.inputs) != 1 or spec.inputs[0].name != 'main'
            or spec.inputs[0].requirement != 'finite_complete'):
        return None
    if spec.kind == 'RepartitionOp' and any(spec.configuration.get(key) for key in
                   ('keys', 'sort', 'shuffle', 'shuffle_order_version')):
        return None
    if spec.kind == 'SortOp' and (not spec.configuration.get('keys')
            or len(spec.configuration['keys']) > bounds.max_nodes):
        return None
    if not isinstance(input_bounds, Mapping) or set(input_bounds) != {'main'}:
        return None
    fact = input_bounds['main']
    if (not isinstance(fact, Mapping)
            or set(fact) != {'rows', 'record_bytes', 'material_bytes', 'payload_bytes'}
            or any(type(value) is not int or not 0 <= value < 2**63 for value in fact.values())
            or min(fact['record_bytes'], fact['material_bytes'], fact['payload_bytes']) <= 0
            or fact['payload_bytes'] > bounds.max_row_bytes):
        return None

    # These helpers own the actual spool descriptors, window partition and
    # original record formats. Do not reproduce their coefficients here.
    from demiflow.execution.kernels.operator import (
        finite_spool_input_bound, finite_spool_record_bound, finite_spool_windows,
    )
    from demiflow.execution.worker.checkpoint_budget import closed_record_sizes
    from demiflow.execution.contracts.state_codec import embedded_records_workspace_bound

    try:
        windows = finite_spool_windows(spec, bounds=bounds, memory_bytes=memory_bytes)
        # Only the hard source payload proof narrows this passive calculation.
        # Runtime Bounds and all metadata/schema/source maxima remain intact.
        proved_bounds = replace(bounds, max_row_bytes=fact['payload_bytes'])
        input_record = finite_spool_record_bound(bounds=bounds, policy=policy,
                                                payload_bytes=fact['payload_bytes'])
        _, input_body, input_codec, _ = closed_record_sizes(bounds=proved_bounds, policy=policy)
        if (fact['record_bytes'] < input_record or fact['record_bytes'] > bounds.max_batch_bytes
                or fact['material_bytes'] < input_body + input_codec):
            return None
        held = finite_spool_input_bound(rows=fact['rows'], record_bytes=fact['record_bytes'],
            material_bytes=fact['material_bytes'], segment_rows=max(1, fact['rows']), bounds=bounds)
        if held > windows['port_bytes']:
            return None
        storage = 0
        if spec.kind == 'SortOp':
            from demiflow.operators.ordering import closed_sort_run_bound
            storage = closed_sort_run_bound(rows=fact['rows'], payload_bytes=fact['payload_bytes'],
                record_bytes=fact['record_bytes'], material_bytes=fact['material_bytes'],
                key_count=len(spec.configuration['keys']), bounds=bounds, grant=windows['execution_bytes'])
            if storage is None:
                return None
        elif fact['rows']:
            output_record = finite_spool_record_bound(bounds=bounds, policy=policy,
                payload_bytes=fact['payload_bytes'], block_partition=True)
            if output_record > bounds.max_batch_bytes:
                return None
            _, body, codec, _ = closed_record_sizes(bounds=proved_bounds, policy=policy,
                                                 block_partition=True)
            # Original generic state encoding also admits the embedded Record
            # document and escaped fragment. Reserving its whole one-record
            # peak is conservative for the smaller record_fragment path; it
            # includes the live clone, all temporary trees and encoded copies.
            peak = embedded_records_workspace_bound([], max_bytes=bounds.max_batch_bytes,
                record_count=1, record_bytes=output_record, record_memory_bytes=body + codec)
            if peak > windows['codec_bytes'] or peak > windows['execution_bytes']:
                return None
    except DataflowError as error:
        if error.code in {'RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'}:
            return None
        raise
    # Preserve both originally reserved recovery ports. Unused reservations
    # are not transferred to the algorithm or copied into each input port.
    return MappingProxyType(dict(resident_bytes=sum(windows.values()), storage_bytes=storage))
