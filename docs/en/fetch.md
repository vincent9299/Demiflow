# Fetching, running and documents

The public download operator is `Dataset.map_fetch`. It retrieves and verifies complete original content. Parsing, image decoding and business filtering belong to subsequent operators.

## Downloading

```python
from demiflow import data
from demiflow.collect import FetchPolicy

flow = data.from_items([
    {"id": "a", "request": "https://example.org/page"},
]).map_fetch(
    policy=FetchPolicy(max_object_bytes=1024 * 1024),
    layout="bytes", max_bytes=1024 * 1024, concurrency=2,
)
rows = flow.take_all(max_rows=10, max_bytes=4 * 1024**2)
print(rows[0]["result"])
```

`request` names the request column and `output` names the result column; their defaults are `request` and `result`. Null requests propagate null without I/O. Output order is not guaranteed.

- The default `layout="reference"` returns `raw_ref`, referencing authenticated material in the original run store.
- `layout="bytes"` returns the original bytes in `body`, subject to `max_bytes` and the admitted memory budget.
- Authenticated input material references reuse their original dependency. External local URI/SHA256 references require `policy.local=LocalSource(...)`; the root, relocations and layout are sealed, with no directory search to guess a path.
- Local file errors return `status="error"`; an ordinary `filter` can select results or a `map` can raise. Cancellation, exhausted resources and unconfirmed persistence are not successful results.

## Running and continuing

For immediate bounded results, call `take_all` directly without a preceding `run()`. To select a durable run directory:

```python
result = flow.run(directory="runs/fetch")
print(result.run_ref)
```

After interruption, rebuild the same Dataset declaration and explicitly continue it:

```python
result = flow.run(resume="runs/fetch")
```

An original `RunRef` or incomplete `RunResult` also selects the run. Completed runs cannot resume. Recovery reuses confirmed original material. Pass worker configuration through `run(execution=ExecutionConfig(...))`; no user-managed run context is required.

## Requests and resources

`FetchPolicy` controls object size, attempts, total timeout, redirects and source configuration. Credentials use `Secret("ENVIRONMENT_VARIABLE")`; local or private-network fixtures require an explicit `HttpSource(allow_private=True)`. Source constraints remain fixed during recovery.

Concurrency and queues bound row counts, not object bytes. Download completion does not establish business acceptance. Material references remain subject to the original run's retention dependencies; they are not independently retained external files of unlimited lifetime.

The former queue module, `enqueue`, `read_queue`, `ack_queue` and queue examples are retired. `Dataset.write_datasink(sink)` remains a lazy write declaration; consume it with `run()` or another Dataset action. Query current signatures and related document APIs with `demiflow forge context --root . --api Dataset.map_fetch` and the corresponding public API selectors.
