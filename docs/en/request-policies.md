# Request policies and resources

`ExecutionConfig.request_policies` names policies; `request_resources` declares the actual accounts, egresses and services whose quotas are shared. An operator's `request_policy="name"` references that declaration, not an inline dictionary. Declarations send no requests or start services. Execute through `Dataset.run(execution=...)`.

## Complete minimal example

This ordinary async map makes HTTP requests and writes a table. Replace the origin and path with the actual service. Use a new table and run directory on the first execution. Pass `RequestClient` explicitly through fn_kwargs; a policy name alone cannot intercept an arbitrary HTTP library.

```python
from demiflow import RequestClient, data
from demiflow.execution import (
    ExecutionConfig, QuotaLimit, RateLimit,
    RequestPolicyDeclaration, RequestResourceDeclaration,
)

origin = "https://example.org"  # replace with the actual service origin
execution = ExecutionConfig(
    request_policies={"web": RequestPolicyDeclaration()},
    request_resources={
        "site": RequestResourceDeclaration(
            kind="target", quota_identity="example-site", origins=(origin,),
            limit=QuotaLimit(concurrency=2, rate=RateLimit(starts=20, period_s=1)),
        ),
    },
)
client = RequestClient("web")

async def fetch(row, *, client):
    response = await client.request("GET", row["url"], timeout_s=10)
    response.raise_for_status()
    return {**row, "body": response.text}

result = (
    data.from_items([{"url": origin + "/page"}])
    .map(fetch, fn_kwargs={"client": client}, request_policy="web", concurrency=1)
    .write_lance("pages.lance", mode="create")
    .run(directory="runs/pages", execution=execution)
)
print(result.write_receipts)
```

Built-in request operators such as map_prompt, map_embeddings and map_fetch bind their own native request capability. Reference a declared policy there without injecting another RequestClient. Their model/source and per-object limits still apply.

## Declaration types

Import these from demiflow.execution; no internal run context is needed.

| Type | Purpose |
|---|---|
| `RateLimit(starts, period_s)` | Limits request starts within a finite time window |
| `QuotaLimit(concurrency=..., rate=...)` | Limits in-flight requests, start rate, or both; at least one is required |
| `RequestResourceDeclaration(...)` | Names an actual resource with a stable quota_identity; aliases share accounting |
| `QuotaRule(selector, limit)` | Limits a resource combination; selector values name resources |
| `RequestPolicyDeclaration(...)` | Chooses accounts, egresses and services, combination quotas and adaptive concurrency |

Resource kinds:

| kind | Fields |
|---|---|
| account | Optional credential_ref=Secret("API_KEY"); credentials require explicit permitted origins |
| egress | egress_identity_kind="ip" uses a stable IP identity; "entry" names an egress entry. An optional proxy selects the declared route; changing a name cannot change the network exit |
| target | origins binds actual HTTP origins: scheme, host and optional port, without a path |
| replica | endpoint gives the service address |
| pool | members and member_kind declare same-kind resources |

Import Secret from demiflow.collect and keep credential values out of configuration. Policy accounts, egresses and services are tuples of resource names; services refers to replicas or replica pools. Declare allowed_pairs to constrain account/egress combinations.

Example combination rule (account_a and exit_a must already exist in request_resources):

```python
from demiflow.execution import QuotaRule

policy = RequestPolicyDeclaration(
    accounts=("account_a",), egresses=("exit_a",),
    quotas={"account_exit": QuotaRule(
        {"account": "account_a", "egress": "exit_a"}, QuotaLimit(concurrency=2))},
    adaptive={"min_concurrency": 1, "initial_concurrency": 2, "max_concurrency": 4},
)
```

Adaptive concurrency stays inside hard quotas. Node concurrency, memory windows, run-wide request budgets and model-node max_requests remain in force. Retries count as actual new requests; an unknown result does not establish that no request was sent or justify a refund.

## Scope and recovery

- Only scope="run" is supported. Workers in one run share the original resource accounting. This is not a global quota service across independent runs or applications; scope="shared" is rejected.
- Resume with dataset.run(resume=original_result_or_ref_or_directory). Original configuration and consumed budgets survive; renaming or rebuilding a client does not reset them.
- Rates count request starts, not business rows. A row may make several requests or reuse an original result without sending one.
- Policies govern requests sent through the engine's request capability, not arbitrary external clients created by user callbacks.
- An unused policy creates no client. Unknown names, wrong resource roles and unsupported scope fail explicitly without expanding quota or selecting another service.

The example starts at concurrency 1. Account for request, exchange and writer windows before raising it. ExecutionConfig cannot exceed the admitted run memory ceiling, and concurrency/rate settings do not enlarge it.
