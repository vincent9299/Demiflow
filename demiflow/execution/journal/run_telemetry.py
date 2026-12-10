"""Optional bounded performance sidecar. Never authorizes or finalizes a run."""

import time
from collections.abc import Mapping
from demiflow.execution.contracts.dataflow_errors import DataflowError


import json
from contextlib import closing
import math
import os
from pathlib import Path
import re
import sqlite3

import uuid

MAX_BYTES = 16 * 1024**2
RAW_POINTS = 900
MINUTES = 10080
_SAMPLE_QUERY = ("SELECT CASE WHEN typeof(sequence)='integer' THEN sequence END,"
                 "CASE WHEN typeof(attempt)='integer' THEN attempt END,"
                 "CASE WHEN typeof(epoch)='text' AND length(CAST(epoch AS BLOB))=32 THEN epoch END,"
                 "CASE WHEN typeof(time) IN ('real','integer') THEN time END,"
                 "CASE WHEN typeof(document)='text' THEN substr(document,1,2049) END FROM samples")


def _engine_sample(value, *, minute):
    fields = {'kind', 'sequence', 'attempt', 'epoch', 'time', 'action_id', 'occurrence_id',
              'category', 'count', 'total_ns', 'min_ns', 'max_ns', 'error_count', 'probability',
              'coverage', 'p50_ns', 'p95_ns', 'overflow_count'}
    if minute or set(value) != fields:
        raise ValueError('Invalid engine sample schema or resolution')
    for name in ('action_id', 'occurrence_id'):
        if type(value[name]) is not str or not 1 <= len(value[name]) <= 256:
            raise ValueError('Invalid engine sample identity')
    if (value['category'] not in {'callback_timing', 'request_timing'} or value['coverage'] != 'partial'
            or type(value['epoch']) is not str or not re.fullmatch(r'[0-9a-f]{32}', value['epoch'])):
        raise ValueError('Invalid engine sample category or coverage')
    _number(value['time'])
    _number(value['sequence'], integer=True, minimum=1)
    _number(value['attempt'], integer=True, minimum=1)
    _number(value['count'], integer=True, minimum=1)
    for key in ('total_ns', 'min_ns', 'max_ns', 'error_count', 'overflow_count'):
        _number(value[key], integer=True)
    for key in ('p50_ns', 'p95_ns'):
        _number(value[key], integer=True, nullable=True)
    probability = value['probability']
    if (type(probability) not in (int, float) or not math.isfinite(probability) or not 0 < probability <= 1
            or not value['min_ns'] <= value['max_ns'] <= value['total_ns']
            or max(value['error_count'], value['overflow_count']) > value['count']
            or value['attempt'] > 32):
        raise ValueError('Invalid engine sample aggregate')
    return value


def _number(value, *, nullable=False, integer=False, minimum=0):
    if value is None and nullable:
        return
    types = (int,) if integer else (int, float)
    if (
        type(value) not in types
        or not math.isfinite(value)
        or not minimum <= value < 2**63
    ):
        raise ValueError("Invalid optional metric number")


def _document(raw, *, minute=False):
    """Validate optional bytes independently of reliable journal failures."""
    if type(raw) is not str or len(raw.encode()) > (1024 if minute else 2048):
        raise ValueError("Optional metric document exceeds budget")
    value = json.loads(raw)
    if type(value) is not dict:
        raise ValueError("Invalid optional metric object")
    if value.get('kind') == 'engine_sample':
        return _engine_sample(value, minute=minute)
    _number(value.get("time"))
    if value.get("coverage") not in {"sampled", "partial"}:
        raise ValueError("Invalid optional metric coverage")
    if minute:
        fields = {
            "time",
            "count",
            "cpu_count",
            "cpu_sum",
            "cpu_max",
            "rss_max",
            "output_max",
            "attempts",
            "coverage",
        }
        if set(value) != fields:
            raise ValueError("Invalid optional metric aggregate fields")
        _number(value["count"], integer=True, minimum=1)
        _number(value["cpu_count"], integer=True)
        _number(value["cpu_sum"])
        if value["cpu_count"] > value["count"]:
            raise ValueError("Invalid optional metric aggregate count")
        for key in ("cpu_max", "rss_max", "output_max"):
            _number(value[key], nullable=True, integer=key != "cpu_max")
        attempts = value["attempts"]
        if (
            type(attempts) is not list
            or len(attempts) != 1
            or type(attempts[0]) is not int
            or not 1 <= attempts[0] <= 32
        ):
            raise ValueError("Invalid optional metric aggregate attempt")
        return value
    fields = {
        "time",
        "attempt",
        "epoch",
        "sequence",
        "cpu_cores",
        "rss_bytes",
        "output_bytes",
        "process_count",
        "io",
        "scope",
        "coverage",
        "reasons",
        "usage_complete",
        "throughput",
        "probe_ms",
    }
    if (
        set(value) - fields
        or type(value.get("attempt")) is not int
        or not 1 <= value["attempt"] <= 32
    ):
        raise ValueError("Invalid optional metric fields/attempt")
    if type(value.get("epoch")) is not str or not re.fullmatch(
        r"[0-9a-f]{32}", value["epoch"]
    ):
        raise ValueError("Invalid optional metric epoch")
    _number(value.get("sequence"), integer=True, minimum=1)
    for key in ("cpu_cores", "rss_bytes", "output_bytes", "process_count", "probe_ms"):
        _number(
            value.get(key),
            nullable=True,
            integer=key in {"rss_bytes", "output_bytes", "process_count"},
        )
    if "usage_complete" in value and type(value["usage_complete"]) is not bool:
        raise ValueError("Invalid optional usage flag")
    if "scope" in value and value["scope"] != "observed_worker_descendants":
        raise ValueError("Invalid optional metric scope")
    reasons = value.get("reasons", [])
    if (
        type(reasons) is not list
        or len(reasons) > 16
        or any(type(x) is not str or len(x) > 1536 for x in reasons)
    ):
        raise ValueError("Invalid optional metric reasons")
    io = value.get("io")
    if io is not None:
        if type(io) is not dict or set(io) != {
            k + "_per_s" for k in ("read_bytes", "write_bytes", "rchar", "wchar")
        }:
            raise ValueError("Invalid optional I/O fields")
        for number in io.values():
            _number(number)
    throughput = value.get("throughput")
    if throughput is not None:
        if type(throughput) is not dict or set(throughput) != {
            "action_id",
            "node_id",
            "occurrence",
            "rows_output",
            "rows_per_s",
            "window_s",
        }:
            raise ValueError("Invalid optional throughput fields")
        for key in ("action_id", "node_id"):
            if type(throughput[key]) is not str or not 1 <= len(throughput[key]) <= 64:
                raise ValueError("Invalid optional throughput identity")
        for key in ("occurrence", "rows_output", "rows_per_s", "window_s"):
            _number(
                throughput[key],
                nullable=key == "rows_per_s",
                integer=key in {"occurrence", "rows_output"},
            )
    return value


def _sample(row):
    sequence, attempt, epoch, stamp, raw = row
    value = _document(raw)
    if (value["sequence"], value["attempt"], value["epoch"], value["time"]) != (
        sequence,
        attempt,
        epoch,
        stamp,
    ):
        raise ValueError("Optional metric identity differs")
    return value


def connect(path, *, write=False, timeout=0.1, sample_cache_bytes=None):
    if path.exists() and (path.is_symlink() or path.stat().st_size > MAX_BYTES):
        raise ValueError("Telemetry unavailable or over budget")
    options = {}
    if sample_cache_bytes is not None:
        if type(sample_cache_bytes) is not int or not 8192 <= sample_cache_bytes <= 65536:
            raise ValueError('Optional sample cache must use its finite admitted allowance')
        options['cached_statements'] = 0
    db = sqlite3.connect(
        path if write else path.resolve().as_uri() + "?mode=ro",
        uri=not write,
        timeout=timeout,
        **options,
    )
    try:
        if sample_cache_bytes is None:
            db.execute("PRAGMA cache_size=-2048")
        else:
            # Engine samples have their own already-accounted small cache. Do
            # not inherit the resource sampler's 2 MiB or statement/mmap cache.
            db.execute('PRAGMA cache_size=-%d' % (sample_cache_bytes // 1024))
            db.execute('PRAGMA mmap_size=0')
            db.execute('PRAGMA temp_store=FILE')
        if write:
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("PRAGMA synchronous=NORMAL")
            page_bytes = db.execute('PRAGMA page_size').fetchone()[0]
            db.execute('PRAGMA max_page_count=' + str(MAX_BYTES // page_bytes))
            db.executescript(
                """
        CREATE TABLE IF NOT EXISTS samples(sequence INTEGER PRIMARY KEY,attempt INTEGER,epoch TEXT,time REAL,document TEXT);
        CREATE TABLE IF NOT EXISTS minutes(attempt INTEGER,bucket INTEGER,document TEXT,PRIMARY KEY(attempt,bucket));
        CREATE INDEX IF NOT EXISTS minute_time ON minutes(bucket,attempt);
        """
            )
        return db
    except BaseException:
        db.close()
        raise


class Telemetry:
    def __init__(self, target, attempt, *, sample_buffer_bytes=0, action_id=None,
                 occurrences=(), probabilities=(), start_samples=True):
        if type(sample_buffer_bytes) is not int or not 0 <= sample_buffer_bytes <= MAX_BYTES:
            raise ValueError('Invalid optional telemetry buffer size')
        if type(start_samples) is not bool or not start_samples and not sample_buffer_bytes:
            raise ValueError('Deferred start belongs only to an optional sample exporter')
        self.path = Path(target) / "telemetry.sqlite"
        self.attempt = attempt
        self.epoch = uuid.uuid4().hex
        self._exporter = None
        self.db = None
        if sample_buffer_bytes:
            from .sample_exporter import SampleExporter
            self._exporter = SampleExporter(self, capacity_bytes=sample_buffer_bytes,
                action_id=action_id, occurrences=occurrences, probabilities=probabilities)
            if start_samples:
                self.start_samples()
        else:
            self._open_database()

    def _open_database(self, *, timeout=0.1):
        self.db = connect(self.path, write=True, timeout=timeout,
            sample_cache_bytes=self._exporter.SQLITE_CACHE_BYTES if self._exporter is not None else None)
        self.sequence = self.db.execute(
            "SELECT coalesce(max(sequence),0) FROM samples"
        ).fetchone()[0]

    def start_samples(self):
        """Start only after 03 registered this owner and its existing byte hold."""
        if self._exporter is None:
            raise ValueError('Telemetry has no optional sample exporter')
        self._exporter.start()

    def submit_samples(self, *, action_id, allocation_id, boot_id, work_id, assignment_epoch, samples):
        """Nonblocking optional input, after the driver authenticated control."""
        if self._exporter is None:
            return False
        return self._exporter.submit(action_id=action_id, allocation_id=allocation_id,
            boot_id=boot_id, work_id=work_id, assignment_epoch=assignment_epoch, samples=samples)

    def request_samples_flush(self):
        """Ask the existing optional exporter to flush, without waiting for I/O."""
        if self._exporter is not None:
            self._exporter.request_flush()

    def _drain_samples(self):
        self._exporter.run()

    @property
    def samples_released(self):
        """True only after the exporter released its actual buffers and SQLite."""
        if self._exporter is not None:
            self._exporter.release_unstarted()
        return (self._exporter is None or
                self._exporter.exited.is_set() and not self._exporter.thread.is_alive())

    def write(self, sample):
        self.sequence += 1
        now = sample["time"]
        sample = dict(
            sample, attempt=self.attempt, epoch=self.epoch, sequence=self.sequence
        )
        raw = json.dumps(sample, separators=(",", ":"), allow_nan=False)
        if len(raw.encode()) > 2048:
            raise ValueError("Optional telemetry sample byte budget exceeded")
        _document(raw)
        bucket = int(now // 60)
        with self.db:
            self.db.execute(
                "INSERT INTO samples VALUES (?,?,?,?,?)",
                (self.sequence, self.attempt, self.epoch, now, raw),
            )
            self.db.execute(
                "DELETE FROM samples WHERE sequence<=? OR time<?",
                (self.sequence - RAW_POINTS, now - 1800),
            )
            if sample.get('kind') == 'engine_sample':
                return sample  # Same finite raw table, never the resource minute aggregate.
            old = self.db.execute(
                "SELECT CASE WHEN typeof(document)='text' THEN substr(document,1,1025) END "
                "FROM minutes WHERE attempt=? AND bucket=?",
                (self.attempt, bucket),
            ).fetchone()
            aggregate = (
                _document(old[0], minute=True)
                if old
                else dict(
                    time=bucket * 60,
                    count=0,
                    cpu_count=0,
                    cpu_sum=0.0,
                    cpu_max=None,
                    rss_max=None,
                    output_max=None,
                    attempts=[],
                    coverage="sampled",
                )
            )
            aggregate["count"] += 1
            if self.attempt not in aggregate["attempts"]:
                aggregate["attempts"].append(self.attempt)
            cpu = sample.get("cpu_cores")
            if cpu is not None:
                aggregate["cpu_count"] += 1
                aggregate["cpu_sum"] += cpu
                aggregate["cpu_max"] = max(aggregate["cpu_max"] or 0, cpu)
            for key, source in [
                ("rss_max", "rss_bytes"),
                ("output_max", "output_bytes"),
            ]:
                if sample.get(source) is not None:
                    aggregate[key] = max(aggregate[key] or 0, sample[source])
            if sample.get("coverage") != "sampled":
                aggregate["coverage"] = "partial"
            encoded = json.dumps(aggregate, separators=(",", ":"), allow_nan=False)
            if len(encoded.encode()) > 1024:
                raise ValueError("Telemetry aggregate byte budget exceeded")
            self.db.execute(
                "INSERT OR REPLACE INTO minutes VALUES (?,?,?)",
                (self.attempt, bucket, encoded),
            )
            self.db.execute(
                "DELETE FROM minutes WHERE bucket<?", (bucket - MINUTES + 1,)
            )
            self.db.execute(
                "DELETE FROM minutes WHERE rowid IN (SELECT rowid FROM minutes ORDER BY bucket DESC,attempt DESC LIMIT -1 OFFSET ?)",
                (MINUTES,),
            )
        return sample

    def close(self):
        if self._exporter is not None:
            self._exporter.close()
        elif self.db is not None:
            self.db.close()
            self.db = None


def latest(target, attempt=None):
    path = Path(target) / "telemetry.sqlite"
    try:
        if not path.exists():
            return dict(availability="unavailable", sample=None)
        with closing(connect(path)) as db:
            query = _SAMPLE_QUERY
            args = ()
            if attempt is not None:
                query += " WHERE attempt=?"
                args = (attempt,)
            row = db.execute(query + " ORDER BY sequence DESC LIMIT 1", args).fetchone()
            if not row:
                return dict(availability="unavailable", sample=None)
            value = _sample(row)
            return dict(
                availability="available",
                sample=value,
                age_s=max(0, time.time() - value["time"]),
            )
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        RecursionError,
        sqlite3.Error,
    ):
        return dict(availability="unavailable", sample=None)


def series(target, *, attempt=None, points=600, resolution="raw"):
    if (
        type(points) is not int
        or not 1 <= points <= 600
        or resolution not in {"raw", "minute"}
    ):
        raise ValueError("Invalid telemetry query budget")
    path = Path(target) / "telemetry.sqlite"
    try:
        if not path.exists():
            return dict(points=[], availability="unavailable")
        with closing(connect(path)) as db:
            if resolution == "raw":
                where = " WHERE attempt=?" if attempt is not None else ""
                args = (attempt, points + 1) if attempt is not None else (points + 1,)
                rows = db.execute(
                    _SAMPLE_QUERY
                    + where
                    + " ORDER BY sequence DESC LIMIT ?",
                    args,
                )
            else:
                where = " WHERE attempt=?" if attempt is not None else ""
                args = (attempt, points + 1) if attempt is not None else (points + 1,)
                rows = db.execute(
                    "SELECT attempt,bucket,substr(document,1,1025) FROM minutes"
                    + where
                    + " ORDER BY bucket DESC LIMIT ?",
                    args,
                )
            result = []
            size = 0
            truncated = False
            for row in rows:
                if len(result) == points:
                    truncated = True
                    break
                if resolution == "raw":
                    value = _sample(row)
                else:
                    value = _document(row[-1], minute=True)
                    if value["attempts"] != [row[0]] or value["time"] != row[1] * 60:
                        raise ValueError("Optional aggregate identity differs")
                size += len(row[-1].encode())
                if size > 240 * 1024:
                    truncated = True
                    break
                if (
                    resolution == "minute"
                    and attempt is not None
                    and attempt not in value["attempts"]
                ):
                    continue
                result.append(value)
            return dict(
                points=list(reversed(result)),
                availability="available",
                resolution=resolution,
                retention="last_execution_window",
                truncated=truncated,
            )
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        RecursionError,
        sqlite3.Error,
    ):
        return dict(points=[], availability="unavailable")


def observe(target, attempt, worker_pid, deadline):
    """One optional process, no overlapping probes and no browser dependency."""
    import resource
    from demiflow.resources.process_observation import ProcessSampler

    # stdlib only: measured virtual footprint plus explicit allocation headroom.
    baseline = int(Path("/proc/self/statm").read_text().split()[0]) * os.sysconf(
        "SC_PAGE_SIZE"
    )
    resource.setrlimit(
        resource.RLIMIT_AS, (baseline + 64 * 1024**2, baseline + 64 * 1024**2)
    )
    resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
    sampler = ProcessSampler()
    store = Telemetry(target, attempt)
    window = []
    try:
        while time.monotonic() < deadline:
            started = time.monotonic()
            sample = sampler.sample(worker_pid)
            sample["time"] = time.time()
            path = Path(target) / "run.sqlite"
            with closing(
                sqlite3.connect(
                    path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1
                )
            ) as db:
                raw = db.execute("SELECT document FROM execution_state").fetchone()[0]
                if len(raw) > 65536:
                    raise ValueError("Control sample exceeds budget")
                state = json.loads(raw)
                sample["output_bytes"] = state.get("usage", {}).get("output_bytes")
                sample["usage_complete"] = state.get("usage_complete", False)
                row = db.execute(
                    "SELECT action_id,node_id,occurrence,json_extract(document,'$.rows_output') FROM node_observations WHERE attempt=? AND action_id=node_id ORDER BY terminal,sequence DESC LIMIT 1",
                    (attempt,),
                ).fetchone()
                if row and row[3] is not None:
                    identity = tuple(row[:3])
                    count = row[3]
                    window = [
                        p for p in window if p[1] == identity and p[0] >= started - 10
                    ][-5:]
                    rate = None
                    if window and count >= window[0][2] and started > window[0][0]:
                        rate = (count - window[0][2]) / (started - window[0][0])
                    window.append((started, identity, count))
                    sample["throughput"] = dict(
                        action_id=row[0],
                        node_id=row[1],
                        occurrence=row[2],
                        rows_output=count,
                        rows_per_s=rate,
                        window_s=started - window[0][0],
                    )
                else:
                    window = []
                    sample["throughput"] = None
            duration = time.monotonic() - started
            sample["probe_ms"] = duration * 1000
            if duration > 0.05:
                sample["coverage"] = "partial"
                sample["reasons"].append("probe_time_budget")
            store.write(sample)
            if state["status"] not in {"starting", "running", "stopping"}:
                break
            time.sleep(max(0.01, 2 - (time.monotonic() - started)))
    finally:
        store.close()


class LatencySummary:
    """Bounded histogram; quantiles are upper bounds in 0.25-second buckets."""
    def __init__(self):
        self.buckets={};self.count=0;self.total=0.
    def observe(self,seconds):
        import math
        if type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds < 0:
            raise ValueError('Latency sample must be finite and nonnegative')
        # Values above one day occupy one overflow bucket, explicitly labelled.
        bucket=345601 if seconds > 86400 else max(0,math.ceil(seconds*4))
        self.buckets[bucket]=self.buckets.get(bucket,0)+1
        self.count+=1;self.total+=seconds
    def summary(self):
        import math
        result={'count':self.count,'total_s':self.total,'bucket_s':.25,'overflow_count':self.buckets.get(345601,0)}
        for label,p in [('p50_upper_s',.5),('p95_upper_s',.95)]:
            cumulative=0;result[label]=None
            for bucket,n in sorted(self.buckets.items()):
                cumulative+=n
                if cumulative>=math.ceil(self.count*p):
                    result[label]=bucket/4 if bucket<345601 else None;break
        return result


def observe_graph_progress(observations, graph, bounds, payload):
    """Read-only first completion evidence after original worker authentication."""
    if payload.get('node_finished') is not True:
        return
    occurrence, partition = payload['occurrence_id'], payload['partition_id']
    node = next(node for node in graph.nodes if node.occurrence_id == occurrence)
    if not node.kernel.configuration.get('graph_observe'):
        return
    # Missing historical or budget-truncated times remain unavailable.
    if len(observations) < bounds.max_control_bytes // 512:
        observations.setdefault((occurrence, partition), time.monotonic())

def committed_graph_metrics(graph, physical, image, store, *, bounds, live_rows=None):
    """Project available output counts for the final image's authenticated Work."""
    from demiflow.execution.contracts.dataflow import RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    if image is None or not image.cut.final:
        raise DataflowError('INVALID_CONTRACT', 'graph result has no original final cut')
    owners = {compute_participant_id(stage.stage_id, partition): (stage, partition)
              for stage in physical.stages for partition in stage.partitions}
    chunk_image = image.schema == 'demiflow.dataflow_recovery_image.v6'
    if chunk_image:
        stages = {stage.stage_id: stage for stage in physical.stages}
        for work in image.cut.work_specs.values():
            stage = stages.get(work.stage_id)
            if stage is None or work.partition_id not in stage.partitions:
                raise DataflowError('CORRUPT_ARTIFACT', 'Graph final work differs from its sealed stage')
            participant = compute_participant_id(work.stage_id, work.partition_id,
                work_id=None if work.chunk is None else work.work_id)
            owners[participant] = stage, work.partition_id
    wanted = {node.occurrence_id for node in graph.nodes if node.kernel.configuration.get('graph_observe')}
    result = {}
    for contribution in image.contributions:
        if contribution.participant_id not in owners:
            raise DataflowError('CORRUPT_ARTIFACT', 'unknown participant in graph final cut')
        stage, partition = owners[contribution.participant_id]
        if chunk_image:
            work = image.cut.work_specs.get(contribution.work_id)
            if (work is None or contribution.cut_id != image.cut.cut_id
                    or contribution.participant_id != compute_participant_id(work.stage_id, work.partition_id,
                        work_id=None if work.chunk is None else work.work_id)):
                raise DataflowError('CORRUPT_ARTIFACT', 'Graph final contribution differs from its original work')
            if work.chunk is not None:
                # The retained active window is not a complete history of this
                # node's retired chunks. Do not reopen retired frontiers or
                # promote current-window/live counts to an entire-run total.
                continue
        occurrences = wanted.intersection(stage.occurrences)
        if not occurrences:
            continue
        if image.schema in (RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7) or chunk_image:
            if (live_rows is not None and contribution.chunk is None and contribution.completion_ref is not None
                    and image.completed_work.get(contribution.work_id) == contribution.completion_ref):
                for occurrence in occurrences:
                    key = (occurrence, partition)
                    count = live_rows.get(key)
                    if type(count) is int and 0 <= count < 2**63:
                        result[key] = {'rows_output': count}
            continue
        ref = contribution.operator_states.get(identity(['worker-frontier', partition]))
        if ref is None:
            continue
        from demiflow.execution.storage.reading import read_json_artifact
        from demiflow.execution.contracts.control_memory import owned_control_memory
        retained = owned_control_memory((graph, physical, image, owners, wanted, result, live_rows),
                                        maximum=bounds.max_resident_bytes, unique=True)
        frontier = read_json_artifact(store, ref, max_bytes=bounds.max_state_bytes,
                                     bounds=bounds, retained=retained)
        if frontier.get('schema') not in ('demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
            raise DataflowError('CORRUPT_ARTIFACT', 'graph contribution has an unknown frontier')
        if frontier['schema'] in ('demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
            from ..contracts.worker_frontier import worker_frontier_roots
            worker_frontier_roots(frontier, bounds=bounds)
        for occurrence in occurrences:
            values = frontier.get('metrics', {}).get(occurrence)
            if values is None:
                continue
            count = values.get('rows_output') if type(values) is dict else None
            if type(count) is not int or not 0 <= count < 2**63 or occurrence not in frontier['nodes']:
                raise DataflowError('CORRUPT_ARTIFACT', 'graph node has no committed completion counters')
            result[(occurrence, partition)] = {'rows_output': count}
    return result


def record_execution_metadata(request, execution, *, initialize: bool = False,
                              force: bool = False) -> Mapping | None:
    """Return passive SDK facts and retire the original final control copies.

    Initialization only projects the existing execution; it neither creates an
    observation owner nor marks its final view delivered. A forced diagnostic
    flush merely wakes the already admitted exporter. The SDK caller owns the
    public metadata value and its observer, including callback failures.
    """
    if type(initialize) is not bool or type(force) is not bool:
        raise TypeError('Metadata initialization and force flags must be bool')
    try:
        if force:
            execution.flush_observations()
        return _record_execution_metadata(request, execution)
    finally:
        if not initialize:
            retire = getattr(execution, 'retire_control_observations', None)
            if retire is not None:
                retire()


def _record_execution_metadata(request, execution):
    """Retain the SDK result identity and original completion, without a report ledger."""
    if request.observe is None:
        return
    original = execution.execution_metadata()
    if original['action_id'] != request.action.action_id:
        raise DataflowError('FENCED', 'Execution metadata belongs to another original action')
    diagnostics = {key:original[key] for key in ('state','status','dag_id','plan_id','action_id')}
    diagnostics['engine'] = 'dataflow_v3'
    if original['failure_type'] is not None:
        diagnostics['failure_type'] = original['failure_type']
    return dict(source_name=type(request.source).__name__, stages=(),
        rows_output=original['confirmed_rows'], diagnostics=diagnostics, run_ref=request.action.context.ref)


def observe_stream_progress(execution, stats, *, labels):
    """Consume one borrowed 03 snapshot and explicitly supplied sealed labels.

    The caller obtains labels through observation_labels and owns their original
    control hold. None denotes absent labels; missing metric bases remain
    unknown. Callback exceptions and final observation retirement stay with
    the original caller.
    """
    from demiflow.execution.journal.dataflow_operator_observations import stream_observations
    with execution.observation_snapshot(labels=labels) as snapshot:
        stream_observations(snapshot, stats)
        total = 0
        for node in snapshot['graph'].nodes:
            for (occurrence, _), value in snapshot['node_metrics'].items():
                if occurrence == node.occurrence_id:
                    total += (value['rows_input'] or 0) + value['rows_output']
        return total - snapshot['restored_metric_output_baseline']
