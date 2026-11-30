"""Fixed native query entrypoint. It is never a Web-process SQL executor.

The native job admits a query, runs its SQL in a private child process and samples that child: elapsed
time, its RSS, its scratch bytes and the detected cgroup memory each stop it under a named guard.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import tempfile
import time
import uuid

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

_PROFILE = profile()[0]
NATIVE_OPTIONS = _PROFILE["native_options"]
NATIVE_SESSION = _PROFILE["native_session"]
_OBJECT = re.compile(r"o[0-9a-f]{32}\Z")
_RECORD_BYTES = 4096
# Helper backends start workers with -I, so the SQL child imports from its parent's own path.
_CHILD = ("import json, pathlib, sys; request = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8')); "
          "sys.path[:] = request['path']; from demiflow.workbench.analysis.query import sql_child; "
          "raise SystemExit(sql_child(request))")
_CHILD_OPTIONS = ("memory_bytes", "partitions", "batch_rows", "prefer_hash_join", "threads")
_PR_SET_PDEATHSIG = 1
_SAMPLE_SECONDS = 0.1


def _cgroup_levels():
    """This process's cgroup v2 directory and its visible ancestors, detected from /proc."""
    try:
        with open("/proc/self/cgroup", encoding="utf-8") as stream:
            own = next((line[3:].rstrip("\n") for line in stream if line.startswith("0::")), None)
        with open("/proc/self/mountinfo", encoding="utf-8") as stream:
            mounts = [line.split(" - ", 1) for line in stream]
    except (OSError, UnicodeError):
        return []
    for left, right in (mount for mount in mounts if own is not None and len(mount) == 2):
        root, point = left.split()[3:5]
        prefix = root.rstrip("/")
        if right.split(" ", 1)[0] != "cgroup2" or not (own == root or own.startswith(prefix + "/")):
            continue
        base = Path(point)
        directory = base / own[len(prefix):].lstrip("/")
        return [directory, *(parent for parent in directory.parents if parent.is_relative_to(base))]
    return []


def _cgroup_memory(levels):
    """(working set, limit) of every memory-limited level; clean inactive file cache is reclaimable."""
    limited = []
    for directory in levels:
        try:
            raw = (directory / "memory.max").read_text().strip()
            if raw == "max":
                continue
            limit, charged = int(raw), int((directory / "memory.current").read_text())
        except (OSError, ValueError):
            continue
        reclaimable = 0
        try:
            stats = {key: int(value) for key, value in
                     (line.split() for line in (directory / "memory.stat").read_text().splitlines())}
            reclaimable = max(0, stats["inactive_file"] - stats["file_dirty"] - stats["file_writeback"])
        except (OSError, ValueError, KeyError):
            pass
        limited.append((max(0, charged - reclaimable), limit))
    return limited


def _cpu_capacity(levels):
    """CPUs this process may use: its affinity, narrowed by any cgroup cpu.max quota."""
    available = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else (os.cpu_count() or 1)
    for directory in levels:
        try:
            quota, period = (directory / "cpu.max").read_text().split()
            if quota != "max":
                available = min(available, max(1, int(quota) // int(period)))
        except (OSError, ValueError):
            continue
    return available


def _slot_capacity():
    """Slot count and per-slot capacity that every user of the slot directory must share."""
    slots, capacity = NATIVE_SESSION["max_concurrent"], NATIVE_SESSION["slot_capacity"]
    if (type(slots) is not int or slots < 1 or type(capacity) is not dict
            or set(capacity) != {"max_rss_bytes_per_slot", "threads_per_slot"}
            or any(type(value) is not int or value < 1 for value in capacity.values())
            or capacity["max_rss_bytes_per_slot"] < NATIVE_OPTIONS["max_rss_bytes"]
            or capacity["threads_per_slot"] < NATIVE_OPTIONS["threads"]):
        c.reject("Invalid native analysis slot capacity")
    return dict(slots=slots, **capacity)


@contextmanager
def _exclusive(path):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _read_record(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        raw = stream.read(_RECORD_BYTES + 1)
    if len(raw) > _RECORD_BYTES:
        raise ValueError("Native slot record exceeds its bound")
    return json.loads(raw)


def _write_record(path, value):
    temporary = path.with_suffix(".tmp")
    fd = os.open(temporary, os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(value, stream)
    os.replace(temporary, path)


def _reservation(slots, slot, capacity):
    """RSS a busy slot still reserves. Only a live lease authenticates a smaller record."""
    fallback = (capacity["max_rss_bytes_per_slot"], NATIVE_OPTIONS["cgroup_headroom_bytes"])
    try:
        record = _read_record(slots / f"slot-{slot}.json")
        rss, headroom = record["max_rss_bytes"], record["cgroup_headroom_bytes"]
        if type(rss) is not int or not 0 < rss <= fallback[0] or type(headroom) is not int or headroom <= 0:
            return fallback
        lease = os.open(slots / f"slot-{slot}.lease", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return rss, headroom
        finally:
            os.close(lease)
        return fallback[0], max(fallback[1], headroom)
    except (OSError, ValueError, KeyError, TypeError):
        return fallback


def _admit(slots, capacity, levels):
    """One pass under capacity.lock: take a free slot only if its reservation fits every memory limit."""
    with _exclusive(slots / "capacity.lock"):
        free, reserved, headroom = [], 0, NATIVE_OPTIONS["cgroup_headroom_bytes"]
        try:
            for slot in range(capacity["slots"]):
                fd = os.open(slots / f"slot-{slot}.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    os.close(fd)
                    rss, extra = _reservation(slots, slot, capacity)
                    reserved, headroom = reserved + rss, max(headroom, extra)
                    continue
                free.append((slot, fd))
            # Live RSS may be counted twice: deliberately conservative admission.
            needed = reserved + NATIVE_OPTIONS["max_rss_bytes"] + headroom
            if not free or any(used + needed >= limit for used, limit in _cgroup_memory(levels)):
                return None
            slot, fd = free.pop(0)
            lease = os.open(slots / f"slot-{slot}.lease", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                _write_record(slots / f"slot-{slot}.json", dict(
                    max_rss_bytes=NATIVE_OPTIONS["max_rss_bytes"], cgroup_headroom_bytes=NATIVE_OPTIONS["cgroup_headroom_bytes"],
                    pid=os.getpid(), token=uuid.uuid4().hex))
            except BaseException:
                os.close(lease)
                os.close(fd)
                raise
            return slot, fd, lease
        finally:
            for _, other in free:
                os.close(other)


@contextmanager
def native_slot():
    """Admit one native caller through the shared slot directory, without Engine coupling.

    Slot root, count and per-slot capacity come from the resource profile; CPU and
    memory allowances are detected from this process's affinity and cgroup.
    """
    import pyarrow as pa

    capacity, levels = _slot_capacity(), _cgroup_levels()
    if capacity["threads_per_slot"] * capacity["slots"] > _cpu_capacity(levels):
        c.reject("Native analysis slots exceed the CPU allowance", code="resource_limit")
    reservation = capacity["max_rss_bytes_per_slot"] * capacity["slots"] + NATIVE_OPTIONS["cgroup_headroom_bytes"]
    if any(reservation >= limit for _, limit in _cgroup_memory(levels)):
        c.reject("Native analysis slot reservations exceed the memory allowance", code="resource_limit")
    pa.set_cpu_count(NATIVE_OPTIONS["threads"])
    pa.set_io_thread_count(NATIVE_OPTIONS["threads"])
    slots = no_symlinks(Path(job_path(NATIVE_SESSION["resource_directory"])))
    slots.mkdir(parents=True, mode=0o700, exist_ok=True)
    with _exclusive(slots / "capacity.lock"):
        recorded = slots / "capacity.json"
        if not recorded.exists():
            _write_record(recorded, capacity)
        else:
            try:
                existing = _read_record(recorded)
            except (OSError, ValueError):
                existing = None
            if existing != capacity:
                c.reject("Native analysis slot directory has a different slot capacity", code="conflict")
    deadline = time.monotonic() + NATIVE_OPTIONS["admission_timeout_s"]
    while (admitted := _admit(slots, capacity, levels)) is None:
        if time.monotonic() >= deadline:
            c.reject("Native analysis slot admission timed out", code="busy")
        time.sleep(0.05)
    slot, lock, lease = admitted
    try:
        yield NATIVE_OPTIONS
    finally:
        try:
            with _exclusive(slots / "capacity.lock"):
                (slots / f"slot-{slot}.json").unlink(missing_ok=True)
        finally:
            os.close(lease)
            os.close(lock)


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


def _directory_bytes(path, *, max_entries=1_000_000):
    """Regular-file bytes under `path`, never following links; spill entries may vanish while sampled."""
    total, seen, pending = 0, 0, [path]
    while pending:
        try:
            entries = os.scandir(pending.pop())
        except FileNotFoundError:
            continue
        with entries:
            for entry in entries:
                seen += 1
                if seen > max_entries:
                    c.reject("Native query scratch exceeds its scan bound", code="resource_limit")
                try:
                    info = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                if stat.S_ISDIR(info.st_mode):
                    pending.append(entry.path)
                elif stat.S_ISREG(info.st_mode):
                    total += info.st_size
    return total


def _stop(process):
    """Stop the SQL child's own process group: SIGTERM, then SIGKILL."""
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=5)


def _supervise(work, request, options):
    """Run the SQL child and stop it on the first guard it trips; returns its row receipt.

    Every 0.1 s: elapsed time, the child's RSS, its scratch bytes (scanned each second) and the working
    set of every memory-limited cgroup level detected for this process, less the profile's headroom.
    """
    import psutil

    levels = _cgroup_levels()
    unit = (current().value["unit_fd"],) if current() is not None else ()
    with (work / "worker.log").open("wb") as log:
        process = subprocess.Popen([sys.executable, "-I", "-B", "-c", _CHILD, str(request)], cwd=work,
            stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, start_new_session=True, pass_fds=unit)
    guard, scratch, peak_rss, peak_scratch, scanned = None, 0, 0, 0, None
    started = time.monotonic()
    try:
        watched = psutil.Process(process.pid)
        while process.poll() is None:
            try:
                rss = watched.memory_info().rss
            except psutil.NoSuchProcess:
                break
            now = time.monotonic()
            if scanned is None or now - scanned >= 1:
                scratch, scanned = _directory_bytes(work), now
            peak_rss, peak_scratch = max(peak_rss, rss), max(peak_scratch, scratch)
            if now - started > options["timeout_s"]:
                guard = "timeout"
            elif rss > options["max_rss_bytes"]:
                guard = "rss"
            elif scratch > options["max_scratch_bytes"]:
                guard = "scratch"
            elif any(used > limit - options["cgroup_headroom_bytes"] for used, limit in _cgroup_memory(levels)):
                guard = "cgroup_memory"
            if guard:
                break
            time.sleep(_SAMPLE_SECONDS)
    finally:
        _stop(process)
    if guard == "timeout":
        c.reject("Native SQL query timed out", code="resource_limit")
    if guard:
        c.reject(f"Native SQL query stopped by its {guard} guard "
                 f"(peak RSS {peak_rss} bytes, peak scratch {peak_scratch} bytes)", code="resource_limit")
    try:
        outcome = _read_record(work / "outcome.json")
    except (OSError, ValueError):
        outcome = None
    if process.returncode == 1 and type(outcome) is dict and set(outcome) == {"error", "code"}:
        c.reject(str(outcome["error"]), code=str(outcome["code"]))
    if process.returncode != 0 or type(outcome) is not dict or set(outcome) != {"rows"} or type(outcome["rows"]) is not int:
        with (work / "worker.log").open("rb") as log:
            log.seek(max(0, log.seek(0, os.SEEK_END) - 512))
            tail = log.read().decode("utf-8", "replace").strip()
        c.reject(f"Native SQL query worker ended without a result (exit {process.returncode}): {tail}",
                 code="operation_failed")
    return outcome["rows"]


def sql_child(request):
    """The private SQL child: one admitted query into its work directory, then its receipt.

    Its parent samples and stops it; if that parent dies first, the kernel kills it.
    """
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(_PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0) != 0 or os.getppid() != request["parent"]:
        return 2
    work = Path(request["directory"])
    try:
        outcome = dict(rows=_execute(request, work))
    except ForgeError as exc:
        outcome = dict(error=str(exc)[:512], code=exc.code)
    except MemoryError:
        outcome = dict(error="Native SQL query exceeded memory budget", code="resource_limit")
    except Exception as exc:
        message = str(exc)
        outcome = (dict(error="Native SQL query exhausted memory pool", code="resource_limit")
                   if "Resources exhausted" in message
                   else dict(error="Native SQL query failed: " + message[:512], code="operation_failed"))
    _write_record(work / "outcome.json", outcome)
    return 0 if "rows" in outcome else 1


def _execute(request, work):
    """The read-only SQL over its private Lance sources, written to `work/output.lance`; returns its rows."""
    try:
        from datafusion import RuntimeEnvBuilder, SessionConfig, SessionContext
        from datafusion.context import SQLOptions
    except ModuleNotFoundError as exc:
        if exc.name != "datafusion":
            raise
        c.reject("Interactive SQL requires demiflow[workbench-sql] in the analysis runtime.",
                 code="operation_rejected")
    import lance
    import pyarrow as pa

    options = request["options"]
    pa.set_cpu_count(options["threads"])
    pa.set_io_thread_count(options["threads"])
    spill = work / "spill"
    spill.mkdir(mode=0o700)
    session_cfg = (
        SessionConfig()
        .with_target_partitions(int(options["partitions"]))
        .with_batch_size(int(options["batch_rows"]))
        .set("datafusion.optimizer.prefer_hash_join", str(bool(options["prefer_hash_join"])).lower())
    )
    runtime_env = (
        RuntimeEnvBuilder()
        .with_fair_spill_pool(int(options["memory_bytes"]))
        .with_disk_manager_specified(str(spill))
    )
    ctx = SessionContext(session_cfg, runtime_env)
    for alias, ref in request["sources"].items():
        ds = lance.dataset(ref["uri"], version=int(ref["version"]))
        ctx.register_table(alias, lance.FFILanceTableProvider(ds, with_row_id=False, with_row_addr=False))
    sql_options = SQLOptions().with_allow_ddl(False).with_allow_dml(False).with_allow_statements(False)
    frame = ctx.sql(request["sql"], options=sql_options)
    out_schema = frame.schema()
    streamed_rows = 0
    streamed_logical_bytes = 0

    def bounded_stream():
        nonlocal streamed_rows, streamed_logical_bytes
        for item in frame.execute_stream():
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

    written = lance.write_dataset(
        pa.RecordBatchReader.from_batches(out_schema, bounded_stream()),
        str(work / "output.lance"),
        schema=out_schema,
        mode="create",
        max_rows_per_file=100000,
        max_rows_per_group=1024,
        max_bytes_per_file=64 * 1024 * 1024,
    )
    if written.version != 1:
        c.reject("Native query returned an unexpected result location/version", code="operation_failed")
    return streamed_rows


def run_query(config):
    sources = query_config(config)
    # Imports remain after the role/sandbox checks performed by main().
    import lance

    scratch_root = no_symlinks(Path(job_path("/scratch/native")))
    with native_slot() as options, tempfile.TemporaryDirectory(prefix="demiflow-query-", dir=str(scratch_root)) as temp_dir:
        work = Path(temp_dir)
        request = work / "request.json"
        request.write_text(json.dumps(dict(
            sql=config["sql"], directory=str(work), parent=os.getpid(), path=[str(p) for p in sys.path],
            sources={alias: dict(ref, uri=str(no_symlinks(Path(ref["uri"])))) for alias, ref in sources.items()},
            options={key: options[key] for key in _CHILD_OPTIONS})), encoding="utf-8")
        streamed_rows = _supervise(work, request, options)
        output = work / "output.lance"
        snapshot = lance.dataset(str(output), version=1)
        schema = schema_description(snapshot.schema)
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
