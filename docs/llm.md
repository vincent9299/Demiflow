# 调用大模型

`map_prompt` 把一次模型调用变成 Dataset 的一个节点：每行渲染一段提示词，调用模型，按 JSON Schema 校验返回，再把结果写回这一行。模型、提示词和返回格式集中写在一个带版本的 YAML 文件（prompt pack）里，密钥只通过环境变量提供。

## 快速开始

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

## 并发与失败处理

`map_prompt` 默认逐行调用模型。大批量调用时，用 `concurrency` 设置同时进行的请求数，用 `queue_depth` 限制上游排队的行数：

```python
rows = table.map_prompt(
    "summarize", config="prompts.yaml",
    inputs={"title": "title"}, output="summary",
    concurrency=8, call_output="call", error_output="error",
    max_requests=10_000,
)
```

- 不设 `error_output` 时，一行失败会终止整个动作，并报告这一行的错误。
- 设了 `error_output` 时，失败的行予以保留并记录原因，其余行继续处理，见下文“处理失败”。

`map_prompt` 的结果可以直接接关联、过滤、写表等后续运算。

## 编写 prompt pack

每个 prompt 由这几项组成：

| 项 | 含义 |
|---|---|
| `version` | 这个 prompt 的版本标识，改了提示词就换一个 |
| `model` | `name`、`transport`（`openai_compatible` 或 `azure_openai`）、`api_key_env`，以及 `base_url` 或 `base_url_env` 二选一。Azure 还需要 `api_version`。可以不写：这时由 `map_prompt(model=...)` 指定回答的模型，见[让训练出的模型回答](#让训练出的模型回答model) |
| `response_schema` | 返回的 JSON Schema，根必须是 object |
| `schema_retries` | 返回不合格时重试的次数，0 或 1 |
| `template` | 提示词模板，一个字符串 |

配置里只写环境变量的名字，不写密钥本身。

### 模板占位符

| 写法 | 用途 |
|---|---|
| `{{ name }}` 或 `{{ name \| text }}` | 文本或标量 |
| `{{ name \| json }}` | 把值按 JSON 嵌入 |
| `{{ name \| image }}` | 图片：图片字节、data URL、HTTP(S) 地址，或它们的列表 |
| `{{ name \| numbered_image }}` | 同上，并在每张图前加 `Image 1:`、`Image 2:` |

### 返回格式

`response_schema` 支持的关键字：`type`、`properties`、`required`、`additionalProperties`、`items`、`minItems`、`maxItems`、`minLength`、`maxLength`、`minimum`、`maximum`、`exclusiveMinimum`、`exclusiveMaximum`、`enum`、`const`、`format`（`date`、`date-time`）。

平台会自动加上一条要求“只输出符合该 Schema 的 JSON”的系统指令。返回不是合法 JSON 或不符合 Schema 时，按 `schema_retries` 重试；仍不合格则这一行失败。

## 绑定输入和输出

- `inputs` 把模板里的占位符名映射到行里的字段名，必须正好覆盖所有占位符。
- `output="列名"`：Schema 只有一个必填的顶层属性时使用，写入的是**这个属性的值**，不是整个返回对象。
- `outputs={"属性名": "列名", ...}`：有多个属性时使用，逐个映射。

`output` 和 `outputs` 只能用一个。

## 控制花费

- `max_requests`：这个节点最多发起多少次新的模型请求，重试也计入。命中已有结果不计数。预算用完后不再发出新的请求：设了 `error_output` 时，后续的行保留并标记为 `request_budget`；否则动作以 `PromptBudgetExceededError` 结束。
- 节点请求额度在其各 worker 间共用，继续原运行时不清零。重试也消耗额度；运行总额度及请求资源的并发／速率限制同时生效。独立声明的节点各有节点上限，不会因此扩大运行总额度。
- `token_budget`：发请求前按渲染后的完整消息检查 token 数。
- `temperature`：只在显式给出时发送，平台不注入默认值。

## 处理失败

```python
rows = table.map_prompt(
    "summarize", config="prompts.yaml", inputs={"title": "title"}, output="summary",
    concurrency=8, call_output="call", error_output="error", max_requests=10_000,
).take_all(max_rows=1000, max_bytes=8 * 1024**2)

failed = [row for row in rows if row.get("error")]
```

- `error_output="列名"`：这一行调用或校验失败时，保留原行并写入 `{category, type, detail, call}`，不写结果列。例如返回两次都不是合法 JSON 时，`category` 为 `invalid_response`。
- `call_output="列名"`：成功调用时附带原回执中可用的信息，如耗时、HTTP 状态、模型名和请求标识；失败回执在 `error_output` 的 `call` 中。不同错误不保证所有字段都有值。
- `when=函数`：返回 `False` 的行不调用模型，原样通过。 单路 `map_prompt` 的 `when` 判断器可用成对的 `snapshot_state()` 和 `restore_state(value)` 保存跨行状态。判断器状态与该算子的输入进度一起保存、恢复；新运行使用算子独立异步 Checkpoint，不要求全图同步制作切点。旧检查点缺少已使用的判断器状态时，继续计算需要新开一次运行。
- `catch=(异常类型, ...)`：命中的行被丢弃并计数。
- 默认不隐式重试传输错误。`options.http_error_retry` 可显式配置已完整收到的 HTTP 错误响应的状态码、有限次数与退避；它不把结果未知或取消变成可重试事件。受管模型服务启动失败会终止整个节点，即使设置了 `error_output`。

## 中断与恢复

上游某一行失败时，引擎停止准入新的模型请求。已经发出的请求可以在原请求期限和运行清理期限内收完并记入原账本，供恢复时复用。该次操作仍会报告最初的失败。

用 `Dataset.run(directory=...)` 执行，并用同一个 Dataset 声明和 `run(resume=原目录)` 显式继续。恢复复用已确认的原始结果；尚未确认的调用是否可以重试，取决于原调用的恢复契约，不能把结果未知视为没有发生。用法见 README 的“Resume where you stopped”。

不传 `resume` 会新建运行，不会因代码相同而自动续跑。同一个未物化的 Dataset 上执行多个消费动作可能重复调用，需要复用结果时先 `materialize()`。`take`、`take_all`、`materialize`、`iter_rows`、`iter_batches` 均可直接消费，不需要用户创建运行上下文。

需要跨运行复用返回结果时，可以给节点一个私有缓存：

```python
options={"sqlite_journal": {"path": "/abs/path/review.sqlite", "max_requests": 100}}
```

缓存按实际发出的请求内容识别：模型、提示词、输入或请求参数任何一项变化都是新的请求。

## 请求与连接选项

通过 `options` 传入：

| 选项 | 默认 | 含义 |
|---|---|---|
| `stream` | `False` | `True` 时以流式（SSE）接收，仍然每行只产出一个完整、校验过的结果 |
| `timeout_s` | 120 | 单个请求的总时限 |
| `connect_timeout_s` | min(10, 总时限) | 建立连接的时限 |
| `read_timeout_s` | 总时限 | 等待数据的空闲时限，每收到一块数据重新计时 |
| `write_timeout_s` / `pool_timeout_s` | 总时限 / min(30, 总时限) | 上传空闲时限 / 等待连接池的时限 |
| `max_connections` | 等于 `concurrency` | 连接池上限 |
| `request_options` | — | 透传给模型接口的额外参数 |
| `gateway` | 无 | 设为 `litellm` 时明确关闭网关的重试和回退 |
| `max_response_bytes` | 8MiB | 单个回复的字节上限，超出即失败。调小可以减少每个调用的内存预留，提高同时进行的调用数，见流式 map 文档“调用窗口” |

`request_policy="策略名"` 引用执行配置（`ExecutionConfig.request_policies`）里声明的请求策略：外部请求的额度在那里按账号、出口、服务等归属统一计数，自适应调节并发的设置也写在该声明里。这里只接受策略名，不接受字典。完整声明和作用范围见[请求策略与资源](request-policies.md)。

## 一个节点里用多个模型：`routes`

把不同的行分给不同的模型，由上游的一个字段决定去向：

```python
rows.map_prompt(
    "review", config=pack_a, inputs={"payload": "request"}, output="result",
    routes={"a": {"config": pack_a, "concurrency": 4},
            "b": {"config": pack_b, "concurrency": 8}},
    route="reviewer", concurrency=12, error_output="error",
)
```

- 每行按 `reviewer` 字段的值进入对应路由。平台不替你选模型，也不会把失败的行转给另一个模型。
- 最多 32 个路由；每个路由可以有自己的 `options`、`max_requests` 和模型服务。
- `isolate_route_failures=True` 配合 `error_output`：某个路由的服务不可用时，只把分给它的行标记为 `route_unavailable`，其他路由继续。

## 自己拼消息

需要完全控制对话内容（多轮历史、自定义系统提示）时，在 prompt 里用 `input_mode: messages` 代替 `template`，并绑定 `inputs={"messages": "列名"}`。该列是 `[{role, content}, ...]`，`content` 是字符串或文本/图片片段的列表。

这种方式下平台原样发送消息，不加系统指令、不裁剪，也不支持 `schema_retries`；需要的输出要求请写进你自己的消息里。返回仍按 `response_schema` 校验。

## 让训练出的模型回答：`model=`

`map_prompt` 的 `model` 参数决定由谁回答。不传时，用提示词里 `model` 块声明的接口。传入 `fit(...).select(steps=[...])` 选出的模型时，由这个训练出的模型回答，提示词里可以不写 `model` 块。

```python
fitted = train.fit(recipe=recipe)
answers = holdout.map_prompt(
    "answer", config="prompts.yaml",
    inputs={"question": "question"}, output="answer",
    model=fitted.select(steps=[400, 800]), model_output="step",
    call_output="call", error_output="error", max_requests=10_000,
)
```

- 提示词的版本、输入绑定、返回校验、`error_output`、`call_output`、图片存储和恢复，都和调用接口模型时一样。训练随这个动作一起提交。
- 每一行由每个选中的步数各回答一次。`model_output="列名"` 写入回答这一行的模型步数，选了多个步数时必须给出。`max_requests` 对每个步数分别计数。
- 模型怎么加载、怎么回答一条请求，由训练配方里的 `ResponderSpec` 声明，见[在 Dataset 图中训练与评测](dataset-training.md)。
- 一个模型一次回答一条请求，`concurrency` 保持 1；不接受 `routes`、`service`、`request_policy`、`token_budget` 和私有缓存 `sqlite_journal`。节点资源取自 `ResponderSpec.native_options`，可用 `backend_options` 覆盖。

模型不读自然语言提示词时（分类器、打分器），提示词用 `input_mode: fields` 声明输入名，不写模板，绑定的输入按名字原样交给模型：

```yaml
prompts:
  score:
    version: score-v1
    input_mode: fields
    fields: [title, abstract]
    response_schema:
      type: object
      required: [score]
      properties:
        score: {type: number}
```

`fields` 方式的输入必须是 JSON 值，返回格式为 `json` 或 `text`，并且只由 `model=` 指定的模型回答。

## 使用本地模型服务

`service=VLLMService({...})` 是被动的模型服务声明。引擎在获准的宿主上分配资源、启动和回收服务；声明时不会启动进程。服务配置、模型协议、GPU 与部署能力必须匹配。它不等于把任意本地服务自动复制到 Ray 节点；远程宿主须有对应部署、模型与资源。需要让两段 GPU 工作分开执行并复用中间结果时，可以在中间 `materialize()`。

## 需要知道的限制

- 并发和队列限制的是行数。大图片、长上下文的内存占用要按“并发数 × 单个请求大小”自行估算。
- 实际并发受节点、worker、请求策略和已准入内存窗口共同限制，没有固定的“默认 7 个请求”保证。窗口满时等待，无法准入的单行或状态会明确失败。运行进度与公开报告见[流式执行](streaming-map.md#结果与进度)。
- `max_requests` 是这个节点的累计请求预算，跨 worker 共用，恢复后继续累计。

普通文本／JSON `map_prompt` 支持 Local 和 Ray Core；宿主仍须具备原模型访问权限、环境变量及部署能力。图片、CLI／离线及受管服务各自的来源、路径和宿主限制仍适用。私有 SQLite 缓存要求显式路径和有界配置，不自动保证跨主机共享或替代原运行的恢复凭据。

## 保留失败行并写表

成功、失败和跳过的行可能含有不同字段；写表时显式声明完整类型，不靠第一行猜测。以下示例保留每一行：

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

`prompt_error_for_table` 不修改原错误，返回 `category/type/detail/call_json`。`call_json` 用 JSON 无损保存完整的嵌套 `call`，用 `json.loads` 读取；所有成功行的错误值为 null。转换前按 `max_bytes` 检查大小（默认 1 MiB），超限明确失败。`prompt_error_type()` 给出统一 Arrow 类型，避免手写回执内部字段。图片错误字符串同样可以转换。此示例只投影所列业务列；需要其他列时一并声明并保留。已有表和按批提交仍须保持同一显式 schema。
