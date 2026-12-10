# Streaming execution and concurrency

`Dataset.map` runs row by row, serially, by default. Give it concurrency parameters and the node runs as a stream: several rows are processed at once, nodes are connected by bounded queues, and a slow downstream makes the upstream wait.

## Quick start

```python
from demiflow import data

def prepare(row, *, scale):
    return {**row, "value": row["value"] * scale}

result = (
    data.from_items([{"value": i} for i in range(12)])
    .map(prepare, fn_kwargs={"scale": 2},
         concurrency=4, queue_depth=2, execution="thread", label="prepare")
    .materialize()
)
print(sorted(row["value"] for row in result.take_all(max_rows=1000, max_bytes=8 * 1024**2)))
# [0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22]
```

Concurrent execution does not guarantee output order, which is why the example sorts before printing.

## Scheduling parameters

| Parameter | Default | Meaning |
| --- | --- | --- |
| `concurrency` | `1` | The most rows this node processes at once |
| `queue_depth` | same as `concurrency` | The most rows waiting in this node's input queue |
| `execution` | `'inline'` | `'inline'` runs on the event loop; `'thread'` uses a thread pool dedicated to this node |
| `catch` | `()` | Tuple of exception types; a matching row is dropped and counted, not retried |
| `label` | function name | Node name shown in the statistics |
| `callable_scope` | `'stage'` | `'stage'` shares one callable across the node; `'worker'` gives each worker its own instance |

Choosing `execution`:

- Use `'thread'` when the function does blocking I/O (HTTP requests, file reads) or calls a library that releases the GIL.
- A synchronous `'inline'` function occupies the event loop; raising `concurrency` alone does not make it parallel.
- Pure Python CPU work does not speed up linearly with threads.
- Both synchronous and asynchronous functions use `map`; asynchronous functions run inline.

## How to run it

| Method | Behaviour |
| --- | --- |
| `run()` | Executes the chain and returns its confirmed `RunResult` without collecting business rows |
| `materialize()` | Runs and pins the result, ready for bounded `take_all`, aggregation, or relational operations |
| `take` / `take_all` / `iter_rows` / `iter_batches` | Consume directly into a bounded result or iterator |

`write(target, mode=...)` declares a lazy write, executed by `run()` or another consumption action. `count()` also declares a lazy aggregate. Other consumption actions do not require a preceding `run()`.

Local and Ray Core use the same dataflow runtime. Pass run configuration through `run(execution=ExecutionConfig(...))`.

## Handling exceptions

An undeclared exception ends the whole stream. Use `catch` to skip bad rows instead:

```python
def parse(row):
    if row["value"] % 5 == 0:
        raise ValueError("bad row")
    return row

stats = (
    data.from_items([{"value": i} for i in range(12)])
    .map(parse, catch=(ValueError,), concurrency=2, label="parse")
    .run()
)
print(stats.committed_output_rows)  # 9
print(stats.run_ref)               # Original run directory and identity
```

- `catch` covers only exceptions raised by the per-row call. Failures of reading the source, writing a table, constructing or cleaning up an object are not swallowed by it.
- When an exception ends the stream, the caller gets the original exception type for the common built-ins (`ValueError`, `KeyError`, `TimeoutError` and so on). A custom subclass is restored as its nearest built-in parent, so `class BadRecord(ValueError)` arrives as `ValueError` with the same message.
- `run(stall_timeout=seconds)`: raises `StallError` when no node makes progress for that long.
- Threads cannot be killed. A function with blocking I/O must set its own timeout.

## Stateful processing: one instance per worker

When each worker needs its own state (a connection, a counter, a model handle), pass a **class** and set `callable_scope='worker'`:

```python
class Normalize:
    def __init__(self, offset):
        self.offset = offset

    def __call__(self, row):
        return {**row, "value": row["value"] + self.offset}

stats = (
    data.from_items([{"value": i} for i in range(100)])
    .map(Normalize, fn_constructor_args=[3], callable_scope="worker",
         concurrency=4, execution="thread", label="normalize")
    .run()
)
```

- An instance is created when its first row arrives, at most `concurrency` of them; one instance never processes two rows at once.
- Optional lifecycle methods: `astart` (once before work), `astop` (after the node has finished), `aclose` (on exit). Cleanup also happens on failure and cancellation.
- Only the instance's own attributes are isolated. Shared objects passed in through constructor arguments are still shared, and their thread safety is yours to ensure.
- A worker is not bound to a fixed operating system thread; do not rely on thread affinity.
- With the default `'stage'`, the whole node shares one function or instance, and thread safety is the caller's responsibility.

## Return value rules

- Whole-row `map` returns a complete row mapping; use `filter` to select rows.
- With fields bound through `inputs` / `output` / `outputs`, fields not involved are kept as they are; returning `None` is then a legitimate column value and does not drop the row.

## Order and repeated execution

- An inline node with `concurrency=1` processes rows in the order received. Output order of several threads or workers is not guaranteed; logic that depends on order has to handle it.
- An ordinary `map` does not guarantee that side effects happen once: when an interrupted run is resumed, rows not yet committed may run again.
- Start with `ds.run(directory="runs/example")`. After interruption, rebuild the same Dataset declaration and explicitly continue with `ds.run(resume="runs/example")`, its original `RunRef`, or an incomplete `RunResult`. Completed runs cannot resume. No user-managed run context is required.

## Estimating memory

Concurrency and queue sizes bound row counts. Execution also charges input/output payloads, retained native buffers, callback state and checkpoint windows against the admitted byte budgets. A small view may retain a larger parent allocation.

Actual parallelism is limited by both the declared concurrency and the available call window. When the window fills, new calls wait while admitted calls and asynchronous persistence drain. This does not authorize larger grants. A row, state image or indivisible native allocation that cannot fit fails explicitly.

Project unused fields, bound response sizes, and lower concurrency or queue depth for wide rows. Arbitrary Python callbacks must bound their own temporary allocations and I/O deadlines; the engine cannot impose a hard in-process allocation limit on them.

## Results and progress

`run()` returns `RunResult`: `run_ref` identifies the original run; `completion` describes completion; `committed_output_rows` is its confirmed row count (possibly `None`); `write_receipts` contains the last acknowledged receipt for each write node. The `on_progress` callback receives live `StreamStats`; observation does not authorize commits.

A standalone run may continue once after worker connection loss, after original recovery checks and cleanup succeed. It retains the same identity and remaining budget. Cancellation, business errors and unknown external outcomes do not trigger this retry. If the calling process exits, its host must restart it and explicitly resume.

Long-running actions normally emit a liveness message about every 30 seconds with phase, elapsed time and confirmed output rows. An unchanged confirmed row count alone does not establish a deadlock; use on_progress for more detailed observations.
