# 请求策略与资源

`ExecutionConfig.request_policies` 给请求策略命名，`request_resources` 声明实际账户、出口和服务的额度。算子的 `request_policy="名称"` 引用前者，不接受内联字典。声明不发请求、不启动服务；执行统一从 `Dataset.run(execution=...)` 进入。

## 最小完整示例

以下用普通异步 `map` 发 HTTP 请求并写表。修改 `origin` 和路径为实际服务；目标表和运行目录首次执行时应不存在。`RequestClient` 通过 `fn_kwargs` 显式交给算子，不能只传策略名然后用任意 HTTP 库绕过记账。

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

`map_prompt`、`map_embeddings`、`map_fetch` 等内置请求算子自行绑定原生请求能力，只需给出同一配置中已声明的策略名，无需再注入 `RequestClient`。具体来源、模型和单对象大小限制仍按各算子文档声明。

## 五个声明类型

都从 `demiflow.execution` 导入，不需要内部运行上下文。

| 类型 | 用途 |
|---|---|
| `RateLimit(starts, period_s)` | 有限时间窗口内允许启动的请求数 |
| `QuotaLimit(concurrency=..., rate=...)` | 同时在途数、启动速率或两者；至少给出一项 |
| `RequestResourceDeclaration(...)` | 声明实际资源及其稳定 `quota_identity`；同一身份的别名共用额度 |
| `QuotaRule(selector, limit)` | 限制一组资源组合，如某账户经某出口访问某目标；selector 的值为资源名 |
| `RequestPolicyDeclaration(...)` | 选择账户／出口／服务、配置组合额度与自适应并发 |

资源的 `kind`：

| kind | 关键字段 |
|---|---|
| `account` | 可用 `credential_ref=Secret("API_KEY")` 引用环境变量；带凭据时必须声明允许的 `origins` |
| `egress` | `egress_identity_kind="ip"` 时身份是稳定 IP；`"entry"` 时是出口入口名。可显式提供 `proxy`，改名字不会自动改变网络出口 |
| `target` | 用 `origins` 绑定实际 HTTP 来源，写 scheme + host + 可选端口，不带路径 |
| `replica` | 用 `endpoint` 指定服务地址 |
| `pool` | 用 `members=(...)` 和 `member_kind` 声明同类成员，不能把任意不同资源混作一个池 |

`Secret` 从 `demiflow.collect` 导入。凭据值不要写在配置里。策略的 `accounts`、`egresses`、`services` 都是资源名元组，`services` 指向 replica 或对应池。需要限制账户／出口搭配时显式声明 `allowed_pairs`。

组合额度示例（`account_a`、`exit_a` 必须已在 `request_resources` 中声明）：

```python
from demiflow.execution import QuotaRule

policy = RequestPolicyDeclaration(
    accounts=("account_a",), egresses=("exit_a",),
    quotas={"account_exit": QuotaRule(
        {"account": "account_a", "egress": "exit_a"}, QuotaLimit(concurrency=2))},
    adaptive={"min_concurrency": 1, "initial_concurrency": 2, "max_concurrency": 4},
)
```

自适应并发只在硬额度以内调整；节点并发、内存窗口、运行总请求预算和模型节点 `max_requests` 仍同时生效。重试会产生新的实际请求，计入相应预算；结果未知不能当作没发送后退款。

## 范围、恢复和边界

- 当前仅支持 `scope="run"`。同一运行中的 worker 共用原资源的额度，不是跨独立运行或跨应用的全局限流服务；`scope="shared"` 会明确拒绝。
- 恢复用 `dataset.run(resume=原结果／引用／目录)`，沿用原配置和已消耗预算，不能通过改名或重建客户端清零。
- 限速计算请求开始次数，不等于业务行吞吐。一行可发多个请求，也可能命中原结果而不发请求。
- 策略只约束经过引擎请求能力的真实请求。任意用户函数自行启动的外部客户端不自动受它控制。
- 只有策略定义而未使用它不会创建客户端。未声明引用、错误资源角色或不支持的范围会拒绝；不会偷偷扩额或选择替代服务。

示例以单并发起步。提高并发前需核算请求、交换和写表窗口；ExecutionConfig 不能突破已准入的运行内存上限，并发／限速设置也不会扩大它。
