# Calling LLMs

`map_prompt` turns a model call into a Dataset node: each row renders a prompt, calls the model, has the reply validated against a JSON Schema, and gets the result written back. The model, the prompt and the reply format live together in one versioned YAML file (a prompt pack); secrets are supplied only through environment variables.

## Quick start

```yaml
# prompts.yaml
schema_version: demiflow_prompt_pack_v2
prompts:
  summarize:
    version: summarize-v1
    model:
      name: gpt-4o-mini
      transport: openai_compatible
      base_url_env: MODEL_BASE_URL
      api_key_env: MODEL_API_KEY
    schema_retries: 1
    response_schema:
      type: object
      additionalProperties: false
      required: [summary]
      properties:
        summary: {type: string, maxLength: 280}
    template: |
      Summarize this paper title in one sentence for a newsletter:
      {{ title }}
```

```python
from demiflow import data

table = data.from_items([{"title": "Attention is all you need"}])
rows = table.map_prompt(
    "summarize", config="prompts.yaml",
    inputs={"title": "title"}, output="summary",
    max_requests=1_000,
).take_all(max_rows=1000, max_bytes=8 * 1024**2)
# [{'title': 'Attention is all you need', 'summary': '...'}]
```

## Concurrency and failures

By default `map_prompt` calls the model one row at a time. For large volumes, set `concurrency` to the number of requests in flight and `queue_depth` to bound the rows waiting upstream:

```python
rows = table.map_prompt(
    "summarize", config="prompts.yaml",
    inputs={"title": "title"}, output="summary",
    concurrency=8, call_output="call", error_output="error",
    max_requests=10_000,
)
```

- Without `error_output`, a failing row ends the whole action and its error is reported.
- With `error_output`, a failing row is kept with the reason recorded and the other rows continue; see "Handling failures" below.

The result of `map_prompt` can feed joins, filters and writes directly.

## Writing a prompt pack

Each prompt consists of:

| Item | Meaning |
|---|---|
| `version` | Version label of this prompt; change it when the prompt changes |
| `model` | `name`, `transport` (`openai_compatible` or `azure_openai`), `api_key_env`, and exactly one of `base_url` and `base_url_env`. Azure also needs `api_version` |
| `response_schema` | JSON Schema of the reply; the root must be an object |
| `schema_retries` | Retries when the reply is invalid: 0 or 1 |
| `template` | The prompt template, one string |

The configuration stores names of environment variables, never the secrets themselves.

### Template placeholders

| Form | Use |
|---|---|
| `{{ name }}` or `{{ name \| text }}` | Text or scalars |
| `{{ name \| json }}` | Embeds the value as JSON |
| `{{ name \| image }}` | Images: image bytes, data URLs, HTTP(S) URLs, or a list of them |
| `{{ name \| numbered_image }}` | The same, with `Image 1:`, `Image 2:` before each image |

### Reply format

Keywords supported in `response_schema`: `type`, `properties`, `required`, `additionalProperties`, `items`, `minItems`, `maxItems`, `minLength`, `maxLength`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `enum`, `const`, `format` (`date`, `date-time`).

The platform adds a system instruction that asks for JSON satisfying the schema and nothing else. A reply that is not valid JSON or does not satisfy the schema is retried as `schema_retries` allows; if it is still invalid, the row fails.

## Binding inputs and outputs

- `inputs` maps placeholder names of the template to field names of the row and must cover all placeholders exactly.
- `output="column"`: for a schema with one required top-level property. It writes **the value of that property**, not the whole reply object.
- `outputs={"property": "column", ...}`: for several properties, mapped one by one.

Use exactly one of `output` and `outputs`.

## Controlling cost

- `max_requests`: the most new model requests this node may make; retries count, results that already exist do not. Once the budget is spent no further request is sent: with `error_output`, the remaining rows are kept and marked `request_budget`; otherwise the action ends with `PromptBudgetExceededError`.
- A node budget is shared by its workers and survives resuming the run. Independent nodes retain separate node limits, within the unchanged run-wide budget.
- `token_budget`: checks the token count of the complete rendered messages before a request is sent.
- `temperature`: sent only when given explicitly; the platform injects no default.

## Handling failures

```python
rows = table.map_prompt(
    "summarize", config="prompts.yaml", inputs={"title": "title"}, output="summary",
    concurrency=8, call_output="call", error_output="error", max_requests=10_000,
).take_all(max_rows=1000, max_bytes=8 * 1024**2)

failed = [row for row in rows if row.get("error")]
```

- `error_output="column"`: when the call or the validation of a row fails, the original row is kept with `{category, type, detail, call}` in this column and no result column. For example, `category` is `invalid_response` when both attempts return invalid JSON.
- `call_output="column"`: attaches available receipt fields to successful calls, such as duration, HTTP status, model and request identifier. Failure receipts are in error_output.call; not every failure has every field.
- `when=function`: rows for which it returns `False` pass through unchanged without a model call. For a single-route `map_prompt` node, a `when` predicate can provide `snapshot_state()` and `restore_state(value)` to preserve state across rows. Predicate state is saved and restored with that operator’s input progress. New runs use independent asynchronous operator checkpoints, without a coordinated whole-graph cut. Continuing from an older checkpoint that omitted an already-used predicate’s state requires a new run.
- `catch=(ExceptionType, ...)`: matching rows are dropped and counted.
- There is no implicit transport retry. options.http_error_retry can explicitly retry selected complete HTTP error responses with bounded attempts and backoff; uncertain outcomes and cancellation are not made retryable by this option. A managed model service that fails to start ends the whole node, even with `error_output`.

## Interruption and recovery

When another stage fails, the engine closes admission for new model requests. Calls already sent may finish within their request deadline and the run’s cleanup grace period. Their responses are recorded in the original journal for replay. The action reports the original failure.

Execute with `Dataset.run(directory=...)` and explicitly continue the same Dataset declaration with `run(resume=original_directory)`. Recovery reuses confirmed original results. Whether an unconfirmed call can be retried depends on its original recovery contract; an unknown outcome is not proof that a call never happened. See "Resume where you stopped" in the README.

Omitting `resume` creates a new run; identical code does not select an older run. Multiple consumption actions on an unmaterialized Dataset may repeat model calls; use `materialize()` when reusing results. `take`, `take_all`, `materialize`, `iter_rows`, and `iter_batches` remain direct consumption actions without a user-managed run context.

To reuse replies across runs, give the node a private cache:

```python
options={"sqlite_journal": {"path": "/abs/path/review.sqlite", "max_requests": 100}}
```

The cache identifies requests by what is actually sent: a change of model, prompt, input or request parameters is a new request.

## Request and connection options

Passed through `options`:

| Option | Default | Meaning |
|---|---|---|
| `stream` | `False` | `True` receives the reply as a stream (SSE); each row still yields one complete, validated result |
| `timeout_s` | 120 | Total time limit of one request |
| `connect_timeout_s` | min(10, total) | Time limit for establishing the connection |
| `read_timeout_s` | total | Idle limit while waiting for data; every chunk restarts it |
| `write_timeout_s` / `pool_timeout_s` | total / min(30, total) | Idle limit of the upload / wait for a pool slot |
| `max_connections` | same as `concurrency` | Connection pool limit |
| `request_options` | — | Extra parameters passed through to the model API |
| `gateway` | none | `litellm` explicitly turns off the gateway's retries and fallbacks |
| `max_response_bytes` | 8 MiB | Byte cap of one reply; a larger reply fails. A smaller cap reduces each call's memory reservation and raises how many calls run at once; see the call window in the streaming map guide |

`request_policy="name"` refers to a request policy declared in the execution configuration (`ExecutionConfig.request_policies`). Quotas for external requests are counted there against their owners, such as accounts, egresses and services, and adaptive concurrency settings belong to that declaration too. Only a policy name is accepted here, not a dictionary. See [request policies and resources](request-policies.md) for complete declarations and scope.

## Several models in one node: `routes`

Send different rows to different models, decided by an upstream field:

```python
rows.map_prompt(
    "review", config=pack_a, inputs={"payload": "request"}, output="result",
    routes={"a": {"config": pack_a, "concurrency": 4},
            "b": {"config": pack_b, "concurrency": 8}},
    route="reviewer", concurrency=12, error_output="error",
)
```

- Each row enters the route named by its `reviewer` field. The platform does not choose a model for you and does not send a failed row to another model.
- At most 32 routes; each can have its own `options`, `max_requests` and model service.
- `isolate_route_failures=True` together with `error_output`: when the service of one route is unavailable, only the rows assigned to it are marked `route_unavailable` and the other routes continue.

## Supplying your own messages

For full control over the conversation (multi-turn history, a custom system prompt), use `input_mode: messages` in the prompt instead of `template` and bind `inputs={"messages": "column"}`. The column holds `[{role, content}, ...]`, where `content` is a string or a list of text and image parts.

In this mode the platform sends the messages as they are: no system instruction is added, nothing is trimmed, and `schema_retries` is not supported; put any output requirements into your own messages. The reply is still validated against `response_schema`.

## Using a local model server

`service=VLLMService({...})` is a passive declaration. The admitted host starts and retires the service under its deployment and GPU/resource limits; it does not replicate arbitrary local servers to Ray nodes. Use materialize() to separate stages that need to reuse GPU capacity.

## Limits to be aware of

- Concurrency and queues limit rows. Estimate the memory of large images and long contexts yourself as "concurrency × size of one request".
- `max_requests` is the node's cumulative request budget. It is shared across workers and keeps accumulating after a recovery.

Ordinary text/JSON `map_prompt` supports Local and Ray Core, subject to the original host, model credentials and deployment capabilities. Image, CLI/offline and managed-service paths retain their own restrictions. Named policies and resources are declared through [ExecutionConfig](request-policies.md).

Actual concurrency is bounded by node/worker settings, request quotas and admitted memory. Full windows cause backpressure; an indivisible row or state that cannot fit fails explicitly. There is no fixed default of seven calls.

A private SQLite cache requires an explicit bounded declaration and a path accessible on the actual host. It does not automatically provide cross-host sharing or replace original recovery evidence.

## Write every row, including failures

Successful, failed and skipped rows can have different fields. Declare a complete table schema rather than relying on the first row. This example keeps every row:

```python
import pyarrow as pa
from demiflow.operator_llm import prompt_error_for_table, prompt_error_type

def for_table(row):
    return {"title": row["title"], "summary": row.get("summary"),
            "error": prompt_error_for_table(row.get("error"))}

schema = pa.schema([("title", pa.string()), ("summary", pa.string()),
                    ("error", prompt_error_type())])
flow = table.map_prompt(
    "summarize", config="prompts.yaml", inputs={"title": "title"}, output="summary",
    error_output="error", concurrency=2, max_requests=100,
)
result = flow.map(for_table).write_lance("summaries.lance", mode="create", schema=schema).run()
```

`prompt_error_for_table` leaves the original error unchanged and returns category/type/detail/call_json. call_json losslessly stores the complete nested call receipt as JSON; decode it with json.loads. Successful rows have a null error. max_bytes bounds the original error before encoding (default 1 MiB); excess data fails explicitly. prompt_error_type() supplies the fixed Arrow type, including for all-success batches. Image error strings are supported. This example projects the listed business columns; declare and keep any others you need. Existing tables and batch commits must retain the same explicit schema.
