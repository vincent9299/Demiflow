"""Optional SQL subprocess over fixed private Lance inputs."""
from __future__ import annotations

import ctypes
import faulthandler
import gc
import hashlib
import os
from pathlib import Path
import signal
import sys
import time


def main():
    import cloudpickle
    with open(sys.argv[1], 'rb') as stream:
        request = cloudpickle.load(stream)
    # A parent crash must not leave a native query holding admission forever.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'Unable to set DataFusion parent-death signal')
    if os.getppid() != request['parent_pid']:
        raise RuntimeError('DataFusion parent exited before worker initialization')
    options = request['options']
    allowed = sorted(os.sched_getaffinity(0))
    end = len(allowed) - request['slot'] * options['threads']
    os.sched_setaffinity(0, allowed[end-options['threads']:end])
    faulthandler.enable()
    # Periodic traceback dumping reproducibly crashed this runtime during Python
    # transforms. Keep fatal-error diagnostics; the parent enforces deadlines
    # and reports progress/RSS without asynchronously walking Python frames.
    from demiflow.execution.hosts.bounded_process import write_json_atomic as _save
    managed = request.get('managed_diagnostics', False)
    if managed:
        from demiflow.execution.hosts.bounded_process import mandatory_json as _save
    directory = Path(request['directory'])
    diagnostic = Path(request['diagnostic'])
    started = time.monotonic()
    result = {'complete': False, 'success': False, 'rows': 0, 'phase': 'initializing'}
    def note(**values):
        result.update(values, seconds=time.monotonic()-started)
        _save(diagnostic / 'worker_result.json', result)
    try:
        import datafusion
        import lance
        import pyarrow as pa
        from demiflow.lance.arrow_batches import LANCE_BATCH_ROWS, ARROW_BATCH_BYTES
        # Requests from already running parents may predate this option.
        max_row_bytes = options.get('max_row_bytes', ARROW_BATCH_BYTES)
        writer_batch_bytes = min(ARROW_BATCH_BYTES, max_row_bytes)
        from datafusion import RuntimeEnvBuilder, SessionConfig, SessionContext
        from datafusion.context import SQLOptions
        if datafusion.__version__ != '54.0.0' or getattr(lance, '__build_version__', None) != '12.0.0+demiflow.arrowfix1':
            raise RuntimeError('This adapter is validated for datafusion==54.0.0 and pylance==12.0.0+demiflow.arrowfix1')
        pa.set_cpu_count(options['threads'])
        pa.set_io_thread_count(min(options['threads'], 4))
        spill = directory / 'spill'
        spill.mkdir()
        config = (SessionConfig().with_target_partitions(options['partitions']).with_batch_size(options['batch_rows'])
            .set('datafusion.optimizer.prefer_hash_join', str(options['prefer_hash_join']).lower()))
        context = SessionContext(config,
            RuntimeEnvBuilder().with_fair_spill_pool(options['memory_bytes']).with_disk_manager_specified(str(spill)))
        sql_options = SQLOptions().with_allow_ddl(False).with_allow_dml(False).with_allow_statements(False)
        for name, reference in request['sources'].items():
            dataset = lance.dataset(reference['uri'], version=reference['version'])
            context.register_table(name, lance.FFILanceTableProvider(dataset, with_row_id=False, with_row_addr=False))
        for name, sql in request['views'].items():
            context.register_view(name, context.sql(sql, options=sql_options))
        frame = context.sql(request['sql'], options=sql_options)
        if not managed:
            (diagnostic / 'plan.txt').write_text(str(frame.execution_plan()))
        schema = request['schema'] if request['schema'] is not None else frame.schema()
        note(phase='query', datafusion_version=datafusion.__version__, lance_version=lance.__version__, lance_build_version=lance.__build_version__,
             schema=str(schema), cpu_affinity=sorted(os.sched_getaffinity(0)),
             worker_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
        ipc = directory / 'output.arrow'
        last_note = time.monotonic()
        transform = request['batch_transform']
        from demiflow.lance.write import native_arrow_writer, cast_native_result_batch
        with native_arrow_writer(ipc, schema) as writer:
            for item in frame.execute_stream():
                batch = item.to_pyarrow()
                if transform is not None:
                    batch = transform(batch)
                batch = cast_native_result_batch(batch, schema)
                writer.write_batch(batch)
                result['rows'] += batch.num_rows
                if time.monotonic() - last_note >= 5:
                    note(phase='query')
                    last_note = time.monotonic()
        # Keep wide-query batches bounded through the private writer too.
        # Batch sizes no longer need to divide the file row count.
        writer_batch_rows = min(LANCE_BATCH_ROWS, options['batch_rows'])
        note(phase='private_write', query_seconds=time.monotonic()-started,
             writer_batch_rows=writer_batch_rows, writer_batch_bytes=writer_batch_bytes,
             writer_max_row_bytes=max_row_bytes)
        # Drain the native stream before entering the Lance writer. The disk
        # boundary prevents an engine callback from being nested inside a sink.
        frame = context = None
        gc.collect()
        # Read one IPC batch into ordinary buffers. Mapping the whole IPC file
        # made its touched pages accumulate in worker RSS during private writes.
        from demiflow.lance.write import write_native_output
        output = write_native_output(ipc, schema, directory, writer_batch_rows=writer_batch_rows,
            writer_batch_bytes=writer_batch_bytes, max_row_bytes=max_row_bytes, rows=result['rows'])
        note(complete=True, success=True, phase='finished', version=output.version)
        return 0
    except Exception as exc:
        note(complete=True, success=False, error_type=type(exc).__name__, message=str(exc)[:4096] if managed else str(exc))
        raise


if __name__ == '__main__':
    sys.exit(main())
