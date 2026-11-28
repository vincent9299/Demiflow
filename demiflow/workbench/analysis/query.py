"""Fixed native query entrypoint. It is never a Web-process SQL executor."""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import tempfile
import time

from demiflow.forge.io import no_symlinks
from demiflow.forge.schema import ForgeError
from demiflow.workbench.analysis import contracts as c
from demiflow.workbench.analysis.arrow_bridge import schema_description
from demiflow.workbench.analysis.arrow_bridge import schema_digest
from demiflow.workbench.analysis.job_context import current
from demiflow.workbench.analysis.job_context import job_path
from demiflow.workbench.analysis.resource_profile import profile
from demiflow.workbench.analysis.result_transfer import send_result
from demiflow.workbench.analysis.sandbox import require_job

NATIVE_OPTIONS = profile()[0]["native_options"]
NATIVE_CAPACITY = profile()[0]["native_session"]["slot_capacity"]
_OBJECT = re.compile(r"o[0-9a-f]{32}\Z")


@contextmanager
def native_slot(resource_directory=None):
    """Acquire the bounded single-slot native analysis lock without Engine coupling."""
    import pyarrow as pa

    threads = int(NATIVE_OPTIONS.get("threads", 1))
    pa.set_cpu_count(threads)
    pa.set_io_thread_count(threads)
    slots_dir = Path(
        job_path("/var/lib/demiflow-analysis/native-slots")
        if resource_directory is None
        else resource_directory
    )
    no_symlinks(slots_dir)
    if current() is not None or not str(slots_dir).startswith("/var/lib/"):
        slots_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    elif not slots_dir.is_dir():
        c.reject("Native analysis slot directory is unavailable", code="operation_rejected")
    lock_path = no_symlinks(slots_dir / "slot-0.lock")
    deadline = time.monotonic() + float(NATIVE_OPTIONS.get("admission_timeout_s", 2))
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    c.reject("Native analysis slot admission timed out", code="busy")
                time.sleep(0.02)
        try:
            yield NATIVE_OPTIONS
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def query_config(value):
    c.fields(value, {"operation", "sql", "sources", "publish_id"}, label="native query configuration")
    if value["operation"] != "query":
        c.reject("Unknown native analysis operation")
    c.text(value["sql"], "analysis SQL", 16384)
    c.identity(value["publish_id"], "owned publish ID")
    sources = c.sequence(value["sources"], "native sources", 16)
    aliases = set()
    result = {}
    for source in sources:
        c.fields(source, {"alias", "object_id"}, label="native source")
        alias = c.sql_alias(source["alias"])
        if alias in aliases or type(source["object_id"]) is not str or not _OBJECT.fullmatch(source["object_id"]):
            c.reject("Duplicate alias or invalid private object ID")
        aliases.add(alias)
        # Sources are helper-owned immutable private objects only. No URI,
        # version override, provider, views, callback or host path is admitted.
        result[alias] = dict(uri=job_path("/sources/" + source["object_id"] + "/data.lance"), version=1)
    return result


def run_query(config):
    sources = query_config(config)
    # Imports remain after the role/sandbox checks performed by main().
    import datafusion
    from datafusion import RuntimeEnvBuilder, SessionConfig, SessionContext
    from datafusion.context import SQLOptions
    import lance
    import pyarrow as pa

    scratch_root = no_symlinks(Path(job_path("/scratch/native")))
    if current() is not None or not str(scratch_root).startswith("/scratch/"):
        scratch_root.mkdir(parents=True, mode=0o700, exist_ok=True)
    with native_slot(), tempfile.TemporaryDirectory(prefix="demiflow-query-", dir=str(scratch_root)) as temp_dir:
        work = Path(temp_dir)
        spill = work / "spill"
        spill.mkdir(mode=0o700)
        output = work / "output.lance"
        try:
            session_cfg = (
                SessionConfig()
                .with_target_partitions(int(NATIVE_OPTIONS["partitions"]))
                .with_batch_size(int(NATIVE_OPTIONS["batch_rows"]))
                .set("datafusion.optimizer.prefer_hash_join", str(bool(NATIVE_OPTIONS["prefer_hash_join"])).lower())
            )
            runtime_env = (
                RuntimeEnvBuilder()
                .with_fair_spill_pool(int(NATIVE_OPTIONS["memory_bytes"]))
                .with_disk_manager_specified(str(spill))
            )
            ctx = SessionContext(session_cfg, runtime_env)
            for alias, ref in sources.items():
                src_path = no_symlinks(Path(ref["uri"]))
                ds = lance.dataset(str(src_path), version=int(ref["version"]))
                ctx.register_table(
                    alias,
                    lance.FFILanceTableProvider(ds, with_row_id=False, with_row_addr=False),
                )
            sql_options = SQLOptions().with_allow_ddl(False).with_allow_dml(False).with_allow_statements(False)
            frame = ctx.sql(config["sql"], options=sql_options)
            out_schema = frame.schema()
            schema = schema_description(out_schema)
            deadline = time.monotonic() + float(NATIVE_OPTIONS.get("timeout_s", 30))
            streamed_rows = 0
            streamed_logical_bytes = 0

            def bounded_stream():
                nonlocal streamed_rows, streamed_logical_bytes
                for item in frame.execute_stream():
                    if time.monotonic() > deadline:
                        c.reject("Native SQL query timed out", code="resource_limit")
                    batch = item.to_pyarrow()
                    if (
                        streamed_rows + batch.num_rows > 100000
                        or streamed_logical_bytes + batch.nbytes > 32 * 1024 * 1024
                        or batch.get_total_buffer_size() > 8 * 1024 * 1024
                    ):
                        c.reject("Native result row or buffer budget exceeded", code="resource_limit")
                    streamed_rows += batch.num_rows
                    streamed_logical_bytes += batch.nbytes
                    yield batch

            reader = pa.RecordBatchReader.from_batches(out_schema, bounded_stream())
            written = lance.write_dataset(
                reader,
                str(output),
                schema=out_schema,
                mode="create",
                max_rows_per_file=100000,
                max_rows_per_group=1024,
                max_bytes_per_file=64 * 1024 * 1024,
            )
            del frame, ctx
        except ForgeError:
            raise
        except MemoryError:
            c.reject("Native SQL query exceeded memory budget", code="resource_limit")
        except Exception as exc:
            msg = str(exc)
            if "Resources exhausted" in msg:
                c.reject("Native SQL query exhausted memory pool", code="resource_limit")
            c.reject("Native SQL query failed: " + msg[:512], code="operation_failed")

        if not output.is_relative_to(scratch_root) or written.version != 1:
            c.reject("Native query returned an unexpected result location/version", code="operation_failed")
        snapshot = lance.dataset(str(output), version=1)
        rows = snapshot.count_rows()
        if rows != streamed_rows or rows > 100000:
            c.reject("Native query result row quota exceeded or receipt differs", code="resource_limit")
        logical_bytes = observed_rows = 0
        batches = snapshot.scanner(
            batch_size=1024,
            batch_size_bytes=1024 * 1024,
            batch_readahead=1,
            fragment_readahead=1,
            io_buffer_size=1024 * 1024,
            scan_in_order=True,
        ).to_batches()
        try:
            for batch in batches:
                if logical_bytes + batch.nbytes > 32 * 1024 * 1024 or batch.get_total_buffer_size() > 8 * 1024 * 1024:
                    c.reject("Native result logical/decoded buffer budget exceeded", code="resource_limit")
                logical_bytes += batch.nbytes
                observed_rows += batch.num_rows
        finally:
            batches.close()
        if observed_rows != rows:
            c.reject("Native result scan differs from its row receipt", code="operation_failed")
        description = dict(
            format="lance",
            version=1,
            rows=rows,
            schema=schema,
            schema_sha256=schema_digest(snapshot.schema),
            logical_bytes=logical_bytes,
            complete=True,
        )
        from demiflow.workbench.analysis.case_index import build_index

        build_index(snapshot, output)
        return send_result(output, publish_id=config["publish_id"], description=description)


def main():
    job = require_job("native")
    query_config(job["config"])
    Path(job_path("/scratch/native")).mkdir(mode=0o700)
    Path(job_path("/scratch/diagnostics")).mkdir(mode=0o700)
    run_query(job["config"])


if __name__ == "__main__":
    main()
