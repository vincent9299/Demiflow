"""Read the existing file's structure under its immutable target baseline.

CSV owns names only. JSONL requires scanning all bounded records to discover
names; sampling a prefix would silently drop later columns. Parquet carries its
typed schema in a bounded footer. No sidecar or schema registry is created.
"""
import io
import json
import os
import stat

import pyarrow as pa

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from .write_schema import check_schema


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise RecoveryContractError('Existing JSON target has duplicate fields')
        result[key] = value
    return result


def _invalid_constant(value):
    raise RecoveryContractError('Existing JSON target contains a nonfinite value')


def read_file_schema(path, format, baseline, run):
    from .file_sink import _info
    from demiflow.execution.contracts.record_codec import json_metadata_memory_bound, _json_shape
    from demiflow.execution.contracts.record_schema import encode
    from .write_schema import schema_bounds

    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or _info(path) != baseline
                or (info.st_dev, info.st_ino, info.st_size) !=
                   (baseline['device'], baseline['inode'], baseline['bytes'])):
            raise RecoveryContractError('File target changed during schema admission')
        maximum = min(run.limits['max_batch_bytes'], run.limits['memory_bytes'])
        if format == 'parquet':
            import pyarrow.parquet as pq
            if info.st_size < 12:
                raise RecoveryContractError('Existing Parquet target has no valid footer')
            stream.seek(-8, os.SEEK_END)
            footer = stream.read(8)
            size = int.from_bytes(footer[:4], 'little')
            if footer[4:] != b'PAR1' or size > info.st_size - 12:
                raise RecoveryContractError('Existing Parquet target has no valid footer')
            if size > run.limits['max_control_bytes'] or size * 64 > maximum:
                raise DataflowError('BUDGET_EXCEEDED', 'Existing Parquet structure exceeds metadata workspace')
            stream.seek(0)
            with pq.ParquetFile(stream, thrift_string_size_limit=run.limits['max_control_bytes'],
                                thrift_container_size_limit=run.limits['max_control_bytes']) as reader:
                schema = check_schema(reader.schema_arrow, run.limits)
        elif format == 'csv':
            from demiflow.execution.sources.csv_source import bounded_csv_rows
            with io.TextIOWrapper(stream, encoding='utf-8-sig', newline='') as text:
                names = next(bounded_csv_rows(text, record_bytes=run.limits['max_row_bytes'],
                             workspace_bytes=maximum, check_stop=run.check_stop), [])
            schema = check_schema(pa.schema([(name, pa.string()) for name in names]), run.limits)
        else:
            schema = pa.schema([])
            # The bound covers the raw line, JSON containers and type inference;
            # it is not a claim about arbitrary native allocations or process RSS.
            line_limit = min(run.limits['max_row_bytes'], maximum // 1024)
            while True:
                run.check_stop()
                raw = stream.readline(line_limit + 1)
                if not raw:
                    break
                if len(raw) > line_limit or json_metadata_memory_bound(len(raw)) * 2 + len(raw) > maximum:
                    raise DataflowError('BUDGET_EXCEEDED', 'Existing JSON row exceeds schema workspace')
                if not raw.strip():
                    continue
                try:
                    row = json.loads(raw, object_pairs_hook=_pairs, parse_constant=_invalid_constant)
                except (ValueError, RecursionError) as exc:
                    raise RecoveryContractError('Existing JSON target has an invalid record') from exc
                if type(row) is not dict:
                    raise RecoveryContractError('Existing JSON target requires object records')
                _json_shape(row, maximum)
                incoming = check_schema(pa.schema([(name, pa.infer_type([value])) for name, value in row.items()]), run.limits)
                try:
                    schema = check_schema(pa.unify_schemas([schema, incoming]), run.limits)
                except pa.ArrowException as exc:
                    raise RecoveryContractError('Existing JSON target has ambiguous field types') from exc
                del row, incoming, raw
        run.check_stop()
        if _info(path) != baseline:
            raise RecoveryContractError('File target changed during schema admission')
        return encode(schema, bounds=schema_bounds(run.limits))
