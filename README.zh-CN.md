<div align="center">

# DemiFlow

**AI 数据引擎与 AI-Native 管线研发平台**

*把模型调用做成原生算子，把 AI 写管线管进工程护栏*

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](#安装)
[![Platform: Forge](https://img.shields.io/badge/platform-Forge-6C47FF)](#forge-ai-native-管线研发平台)
[![Storage: Lance](https://img.shields.io/badge/storage-Lance-0A7EA4)](https://github.com/lancedb/lance)
[![Backends: Local | SSH | Ray](https://img.shields.io/badge/backends-Local%20%7C%20SSH%20%7C%20Ray-028CF0)](#流式调度与高效数据交换)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#许可证)

[English](README.md) · **简体中文**

</div>

---

DemiFlow 将 **AI 数据引擎** 与 **AI-Native 管线研发平台（Forge）** 融为一体。

**引擎**用一套统一的 Dataset API 跑通数据采集、标注、合成、多模态清洗、训练与评测——模型调用、Agent 与检索不再是黑盒 UDF，而是原生拥有预算、全局配额与断点续跑语义的算子。管线可以在单机上运行，也可以通过 SSH 或 Ray 在多台机器上运行。**Forge** 让 AI 在沙箱和真实接口契约下持续开发、修改与验证数据管线，每一次改动都必须凭静态检查、执行计划校验、测试回执与独立评审交付。可选的**工作台**则为人提供查看算子图、封存运行与数据对照的统一视图。

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-zh-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-zh-light.svg" />
    <img src="docs/assets/architecture-zh-light.svg" alt="DemiFlow 架构图：AI 与人通过 Forge 和可选工作台驱动 AI 数据引擎，对接模型与外部服务及 Lance 版本化数据表" width="100%" />
  </picture>
</p>

### 核心亮点

- **AI 原生算子**<br>
  一条管线可以先筛出待回复的客服工单，再为每张工单检索相关的产品文档，最后让大模型根据文档起草回复。
- **资源调度与并行执行**<br>
  图片解码可以分给多个 CPU 进程，模型推理交给有可用 GPU 的机器。两个阶段可以用不同的并行度。
- **流式调度与高效数据交换**<br>
  推理跟不上解码时，反压会让上游放慢速度，限制等待推理的图片数量和总大小。同机进程通过共享内存交换大块数据，跨机由 Worker 直接传输。
- **容错与断点续跑**<br>
  各算子在后台保存进度和结果。任务中断后，可以从已确认的进度继续执行，复用已保存的模型回答。
- **Forge：AI-Native 管线研发平台，让 AI 写管线也能放心交付**：内置面向 AI 的研发 Harness——真实 SDK 接口登记、OS 级沙箱隔离、零数据接触的执行计划校验、绑定代码版本的测试回执与独立只读评审，把 AI 编程从“盲写碰运气”变成可审计的工程闭环。
- **端到端的数据生产与评测**<br>
  用一条管线描述从数据采集、清洗、合成、去重到模型训练与评测的全过程。根据评测结果调整数据处理规则，重跑实验，在同一评测集上比较模型表现。

---

## 为什么是 DemiFlow？

大模型既参与**数据处理**，也参与**管线开发**。管线可以调用模型标注图片、合成样本、评估回答，开发者也可以让编程助手编写和修改这些管线。

从小样本试跑到批量处理，开发者还需要关注运行成本、资源占用和结果是否完整。

- **中断后重新调用模型可能再次计费。** 即使输入相同，模型也可能给出不同的回答，导致新结果与下游已经保存的数据不一致。
- **多个 Worker 可能共用一份请求额度。** 如果服务商按账号限流，即使每个 Worker 的并发量都不高，合计请求频率也可能超过账号上限。
- **等待推理的图片可能占满内存。** 图片解码后通常比原文件大得多。如果解码速度持续快于模型推理速度，图片就会在内存中积压。
- **管线运行成功，结果也可能不完整。** 例如，编程助手在修改错误处理逻辑时，如果直接跳过模型调用失败的样本，这些样本就不会计入评测结果。

DemiFlow 的**引擎**在后台保存进度和结果，续跑时复用已确认的模型回答。它还统一管理请求配额，并在下游处理变慢时限制上游读取速度。**Forge** 让编程助手查阅当前版本的 SDK 接口，检查代码和执行计划，并将测试结果与对应的代码版本一起保存，供评审时核对。

---

## 引擎

### 一套 Dataset API，跑通采集、标注、合成到训评

DemiFlow 提供一套惰性、声明式的 Dataset API。先声明数据变换与约束，再调用 `run()` 执行管线。调用 `take()`、迭代结果或物化数据集也会触发计算。同一份代码可以运行在单进程、单机多进程、SSH 多机或 Ray 集群上。

调用算子时，可以指定读写哪些列、如何保留失败样本、最多发出多少次请求。

**结果复用**有两种常见用法。多个分支需要同一份中间结果时，可以用 `materialize()` 保存它，供本次运行复用。如果 `map` 函数对相同输入总是返回相同结果，还可以指定缓存目录和版本，跨运行复用结果。

### 支持的算子与接口

#### AI 原生算子与检索

| Dataset 方法 | 功能 | 典型用途 |
|---|---|---|
| `map_prompt` | 逐行调用模型，支持多模态输入、文本和结构化输出 | 分类标注、数据合成、质量评分 |
| `map_prompt`（图片模式） | 在提示词配置中设置 `response_format: image`，将生成图片的引用写回行中 | 文生图、参考图编辑 |
| `map_agent` | 在一行内让模型多轮调用工具，返回最终结果 | 查阅文档、调用自定义工具后作答 |
| `map_embeddings` | 将文本或图片编码为向量 | 语义检索前的向量化、图文匹配 |
| `map_search_vectors` | 按查询向量检索近邻，返回候选列表 | 相似样本召回、检索增强生成 |
| `map_search_web` | 搜索网页，返回候选链接和摘要 | 搜集资料、发现来源 |
| `map_fetch` | 按 URL 或内容引用获取并校验原始内容 | 下载网页、文档和媒体文件 |
| `map_lookup` | 按键精确查询 Lance 表或键值存储，将匹配结果附到原行 | 补充商品属性、关联用户资料 |

#### 其他 Dataset 接口

用 `from demiflow import data` 导入数据接口。下表前三类函数通过 `data` 调用，例如 `ds = data.read_lance(uri)`。随后可在 `ds` 上串联算子。

| 类别 | 接口 | 用法 |
|---|---|---|
| 文件与表 | `read_lance` `read_parquet` `read_json` `read_csv` `read_text` `read_records` | 读取版本化表、文件或带来源和错误信息的记录 |
| 媒体与外部数据源 | `read_images` `read_binary_files` `read_sql` `read_datasource` | 读取图片、二进制文件、SQL 查询结果或自定义数据源 |
| 创建数据集 | `from_items` `from_iter` `from_arrow` `from_pandas` `from_numpy` `range` | 从内存数据、迭代器工厂或整数序列创建 |
| 行与批处理 | `map` `flat_map` `map_batches` `filter` | 逐行变换、展开为多行、批量计算或过滤 |
| 列与采样 | `select_columns` `drop_columns` `rename_columns` `random_sample` `limit` | 选择、删除或重命名列，按概率采样或限制行数 |
| 关联与合并 | `join` `exclude_keys` `union` | 按键关联、按键排除或纵向拼接。`join` 支持 `inner`、`left`、`semi`、`anti` |
| 分组与准入 | `reduce_by_key` `group_batches` `deduplicate` `admit_rows` | 按键归约或组批、持久化去重、按唯一性和配额标记准入结果 |
| 聚合统计 | `aggregate` `count` `sum` `min` `max` `mean` `std` | 声明单项或多项聚合。例如 `ds.aggregate(data.AbsMax("score"))` 计算最大绝对值 |
| 排序与分区 | `sort` `repartition` `random_shuffle` `randomize_block_order` | 全局排序、重新分区、全局打乱行或仅打乱数据块顺序 |
| [训练与评测](docs/dataset-training.md) | `fit` → `FitRef.select` → `map_prompt` | 声明训练任务，选择模型检查点，在留出集上推理 |
| 写表与文件 | `write_lance` `write_parquet` `write_json` `write_csv` | 声明表或文件写入。Lance 支持创建、追加、覆盖和合并 |
| 通用写入 | `write` `write_datasink` | 指定写入目标或自定义数据接收器，写入后可继续处理原行 |
| 执行与消费 | `run` `take` `take_all` `iter_rows` `iter_batches` | 执行或续跑、取前几行、在行数和字节上限内收集全部结果，或逐行、逐批迭代 |
| 物化与结构查询 | `materialize` `schema` | 物化结果供本次运行复用，或查询已知的表结构。查询结构不会触发计算 |

### 模型调用是原生算子

在多数引擎里，模型调用只是黑盒 UDF——引擎不知道它要花钱、不知道谁在限流、也不知道单行异常该如何隔离。在 DemiFlow 中，提示词、Agent、向量、网页搜索与内容获取全部是引擎深度理解的原生算子，契约直接写在调用处并由引擎强制执行：

```python
from demiflow import data


def answered(row) -> bool:
    return "label" in row


labeled = (
    data.read_lance(questions_uri, version=3)
    .map_prompt(
        "classify", config="prompts.yaml",          # 版本化提示词 + JSON Schema 强制校验
        inputs={"text": "question"}, output="label",
        error_output="label_error",                 # 失败行不丢失、不炸管线，连同原因保留
        concurrency=8, max_requests=10_000,         # 并发与跨重试总预算均为硬上限
    )
    .filter(answered)                               # 仅让有效作答进入下游
    .join(data.read_lance(reviews_uri, version=7), on="case_id", how="left")
    .write_lance(labeled_uri, mode="create")
)
labeled.run()
```

- **覆盖 AI 数据生产全链路**：决策模型低成本批量初筛（输出是非概率）、思考模型按 Schema 精细标注与合成、单行内多轮工具调用的 **Agent 算子（`map_agent`）**、图像生成与编辑、向量编码与检索、网页检索和内容获取，均可与关系算子自由组合；支持远程 API 与引擎托管的本地模型服务，支持按行动态路由。
- **请求预算**由所有 Worker 共享。`max_requests` 限制该节点的模型请求总数，重试也计入预算。指定 `error_output` 后，调用或校验失败的行会保留，错误原因写入指定列。
- **共享请求配额**可以按账号、网络出口或目标服务设置。例如，账号每分钟允许 600 次请求，同一次运行中使用该账号的 4 个 Worker 共用这 600 次。启用[自适应并发](docs/request-policies.md)后，引擎会根据响应时间和临时错误，在配额内调整并发请求数。

### 流式调度与高效数据交换

- **资源调度**会根据各阶段的 CPU、内存和 GPU 需求选择机器。资源暂时被占用时，任务可以等待。没有机器能满足要求时，引擎会报告原因。
- **并行度**可以按阶段设置。数据分区数、Worker 数、模型副本数和请求并发数可以不同。同一个 Worker 可以在多批数据间复用已加载的模型或客户端。
- **算子融合**可以减少中间数据传输。相邻的无状态算子满足分区、资源和执行条件时，引擎可以把它们放在同一个 Worker 中连续执行。
- **流式执行与反压**限制了算子之间积压的数据量。比如图片解码快于推理时，缓冲区一旦达到行数或字节数上限，解码就会等待推理释放空间。
- **数据交换**方式取决于算子所在的位置。同一进程内直接传递引用，同机跨进程通过只读共享内存传递大块数据，跨主机时由 Worker 直接传输数据。
- **内存和临时磁盘**各有使用上限。关联、排序等操作可以把部分中间数据写到临时磁盘。单条记录过大或临时空间不足时，操作仍可能因超出预算而失败。
- **运行进度**会在长任务中定期输出，包括当前阶段、耗时和已确认的输出行数。可以用 `ds.run(on_progress=...)` 接收进度，用 `demiflow.execution.report_run` 查看运行记录和累计用量。

### 容错与断点续跑

- **异步非对齐检查点**允许各算子独立保存进度、输出和内部状态。算子一边把结果交给下游，一边在后台记录已完成的范围，无需等待全体算子同时保存。
- **按需补发**会复用已保存的原始结果。如果上游已确认前 100 条模型回答，下游只确认消费了前 80 条，恢复时引擎只需补发第 81 至 100 条，无需再次调用模型。
- **写入确认**以目标表的版本和写入回执为准。Lance 支持整次提交或分批提交，合并写入只支持整次提交。恢复时引擎会跳过已确认的提交。外部调用结果无法确认时，可能需要人工核对。

独立运行时，Worker 断连且恢复检查通过后，引擎可自动续跑一次。如果调用进程退出，需要重启进程，用相同代码和输入重建管线。例如，首次运行用 `ds.run(directory=path)` 指定目录，中断后用 `ds.run(resume=path)` 继续，沿用原运行的剩余预算。

Forge 受管运行会封存代码、执行计划和输入表版本。可以通过工作台或以下命令启动和续跑。

```bash
demiflow forge run prepare ./project flows/label.py:run --params configs/label.json --json   # 封存，返回 RUN_ID 与 DIGEST
demiflow forge run start   ./project RUN_ID --expected DIGEST --wait
# 进程中断或机器重启后，从断点精准继续
demiflow forge run resume  ./project RUN_ID --expected DIGEST --wait
```

### 从一处数据改动到模型结论

多数数据引擎在写出结果表时就结束了，但团队真正关心的是：**这次数据改动到底值不值得留？**

DemiFlow 将版本化与训评闭环直接做进同一套引擎：每次写入 [Lance](https://github.com/lancedb/lance) 表都会原子提交新版本，并与封存的代码、配置和输入版本一一绑定。同一条 Flow 可登记多套配置（不同阈值、不同 Prompt 版本），在相同输入版本上产出互不覆盖的表版本并逐样本对照；随后直接衔接原生训练与评测算子（`fit → select → map_prompt`），在固定验证集上逐行打分。跨项目工作流重跑任意节点时，上游有效产物全部自动复用。

例如，用 `fitted = train.fit(recipe=recipe)` 声明训练任务后，可在留出集上调用 `map_prompt`，传入 `model=fitted.select(steps=[400, 800])`。选择多个检查点时须指定 `model_output`，例如 `model_output="step"` 会将每条回答对应的训练步数写入 `step` 列。

每一处数据改动都能端到端追溯：**改了哪条规则 → 变了哪些样本 → 模型效果提升多少。**

---

## Forge：AI-Native 管线研发平台

AI 写数据管线速度极快，但裸用极不可靠——它会凭训练记忆编造接口、重复实现已有算子、静默吞掉异常，甚至在没有跑过测试时宣布完成。靠堆砌 Prompt 无法根治，真正需要的是以 **Harness** 为核心的研发平台：决定 AI 看见什么事实、能在什么边界内动手、每次改动如何被强制核验。

Forge 就是面向数据管线的 AI-Native 研发平台。通过统一命令 `demiflow forge`（支持终端、CI 与主流 AI 编程助手接入），把 AI 写管线收拢成一个受管、可审计的工程闭环：

```mermaid
flowchart LR
    context["上下文<br/>真实接口 · 项目事实"] --> agent["AI<br/>在沙箱内修改"]
    agent --> checks["检查<br/>静态检查 · 执行计划校验"]
    checks --> tests["测试回执<br/>绑定代码版本"]
    tests --> review["独立评审<br/>只读审查"]
    review --> delivery["交付<br/>附带核验回执"]
    checks -. 阻断意见 .-> agent
    tests -. 阻断意见 .-> agent
    review -. 阻断意见 .-> agent
```

- **以事实取代记忆**：SDK 每个公开接口都登记了真实签名、文档与语义（读写范围、是否触网、流式/批式）。`forge context` 与 `forge context --api` 向 AI 返回当前已安装版本的真实定义与项目现有资产；算子带类型化字段与示例，后续接手的 AI 直接复用，不再重复造轮子。
- **OS 级沙箱与零数据执行计划校验**：写权限与网络边界由操作系统强制执行而非靠提示词口头约束——仅允许写入项目目录、屏蔽宿主机敏感路径、网络默认关闭。每次改动先经静态检查，再在只读沙箱中完整解析执行计划，**不读写任何数据即可在运行前拦截接线与配置错误**。
- **绑定代码版本的测试回执**：无论 AI 以何种方式运行测试，平台都在测试框架层自动记录并绑定至最终代码版本；跳过项连同原因一并披露，杜绝“口头通过”。
- **独立只读评审与自动返工**：由独立的只读模型会话（可切换不同模型或助手）对照需求与规范审查候选改动，意见精确到文件与行号；任何阻断项自动回传原会话精准修复直至核验通过（全程受返工预算约束），每次交付附带可审计的核验回执。
- **受管运行与跨项目工作流**：Forge 与引擎共用同一套运行封存与资源限额机制，支持取消、断点续跑以及跨项目依赖编排与局部重跑。
- **运行诊断与授权守护**支持只读查看节点进度、等待原因和写入结果。你可以授权本机守护进程在原预算内自动续跑，并指定有效期和最多续跑次数。外部操作结果无法确认时，需要人工核对。

### 工作台

工作台是同一个项目面向人的统一视图——直接打开 Forge 操作的项目目录，零双份状态同步成本。

<p align="center">
  <img src="docs/assets/workbench-demo.gif" alt="DemiFlow 工作台实机演示：真实 Python 生成的算子图、节点数据流与源码、封存运行与输出、版本化数据表、Notebook 与数据工具" width="100%" />
</p>

算子图直接从真实 Python 代码解析生成，每个节点可下钻查看读写字段、参数、源码与检查结果；AI 开发会话实时流式呈现，人可随时介入；每次运行连同算子图、源码、配置与表版本完整封存，支持直接对比；内置项目原生环境的 Jupyter Notebook、有界 SQL 查询以及版本化数据表与媒体浏览。服务默认仅监听本机并带令牌鉴权与只读保护，按需开启受管运行。

---

## 引擎与平台的协同设计

引擎与 Forge 不是拼凑在一起的两个工具，而是彼此成就的一体化架构：

- 因为引擎的每个接口都有机器可读登记，AI 的代码才能对照真实安装的 SDK 自动核验；
- 因为算子显式声明了输入、输出与请求预算，改动才能静态检查、出错成本才绝不突破预算；
- 因为执行计划无需触碰数据即可完整解析，每次代码修改在烧第一分钱前就能完成计划校验；
- 因为运行会被封存、输出天然版本化，AI 改完管线后的效果才能逐样本复现、对比并闭环验收。

这让数据团队第一次可以放心地把数据管线的长期开发与迭代交给 AI，人只需聚焦在关键的数据策略与效果决策上。

## 适合做什么

- **机器标注**：决策模型低成本初筛 → 思考模型按 JSON Schema 精细标注 → Agent 对照文档查证。
- **数据合成**：检索并获取素材 → 按模板生成文本或图片 → 质检与去重。
- **评测集与模型对比**：固定版本的题目表 → 多个模型或配置作答 → 逐样本评分与对比。
- **多模态数据清洗**：图片和文档的解码、过滤、向量化，在内存上限内流式完成。
- **数据配方消融**：同一条管线登记多套配置，结果版本化保存，并通过训练和评测验证。

---

## 快速开始

### 安装

支持 Linux x86_64（glibc 2.35+）与 Python 3.10+：

```bash
# 1. 安装 DemiFlow 适配的 Lance 版本
pip install "https://github.com/vincent9299/demiflow/releases/download/v0.3.0/pylance-12.0.0+demiflow.arrowfix1-cp310-abi3-manylinux_2_35_x86_64.whl"
# 2. 安装 DemiFlow
git clone https://github.com/vincent9299/demiflow.git
cd demiflow
pip install -e ".[llm]"          # 核心与大模型客户端；其他 extras 见 pyproject.toml
```

### 第一条管线

无需配置模型，在空目录中即可直接运行：

```python
from pathlib import Path

from demiflow import data


def normalize(text: str) -> str:
    """合并题面中连续的空白字符。"""
    return " ".join(text.split())


def is_selected(row) -> bool:
    """仅保留复核评分不低于 0.8 的题目。"""
    return row["score"] >= 0.8


questions = data.from_items([
    {"case_id": "c01", "question": "Which  bird is pictured?"},
    {"case_id": "c02", "question": "How many birds are there?"},
    {"case_id": "c03", "question": "What color is   the bird?"},
])
scores = data.from_items([
    {"case_id": "c01", "score": 0.92},
    {"case_id": "c02", "score": 0.71},
    {"case_id": "c03", "score": 0.85},
])
selected_uri = str(Path("selected.lance").absolute())

(
    questions
    .map(normalize, inputs={"text": "question"}, output="normalized")
    .join(scores, on="case_id")
    .filter(is_selected)
    .write_lance(selected_uri, mode="create")
    .run()
)

for row in data.read_lance(selected_uri).take_all(max_rows=10, max_bytes=1 << 20):
    print(row["case_id"], row["normalized"], row["score"])

# c01 Which bird is pictured? 0.92
# c03 What color is the bird? 0.85
```

### 加入模型调用

提示词文件定义模型、模板与强制返回格式，支持任意兼容 OpenAI 接口的服务（先设置 `MODEL_BASE_URL` 和 `MODEL_API_KEY`）：

```yaml
# prompts.yaml
schema_version: demiflow_prompt_pack_v2
prompts:
  classify:
    version: classify-v1
    model:
      name: gpt-4o-mini
      transport: openai_compatible
      base_url_env: MODEL_BASE_URL
      api_key_env: MODEL_API_KEY
    response_schema:
      type: object
      additionalProperties: false
      required: [topic]
      properties:
        topic: {type: string, enum: [species, count, color]}
    template: |
      What is this question about: species, count, or color?
      {{ text }}
```

```python
from pathlib import Path

from demiflow import data

selected_uri = str(Path("selected.lance").absolute())
labeled_uri = str(Path("labeled.lance").absolute())

(
    data.read_lance(selected_uri)
    .map_prompt(
        "classify", config="prompts.yaml",
        inputs={"text": "normalized"}, output="topic",
        concurrency=4, max_requests=100,
    )
    .write_lance(labeled_uri, mode="create")
    .run()
)

for row in data.read_lance(labeled_uri).take_all(max_rows=10, max_bytes=1 << 20):
    print(row["case_id"], row["topic"])
```

### 在工作台中查看管线

在仓库根目录运行以下命令，生成示例项目并打开本地工作台：

```bash
pip install -e ".[images]"
demo_dir="$(mktemp -d)/questions"
python examples/forge_workspace/make_demo.py "$demo_dir"
demiflow workbench view "$demo_dir"
```

打开终端输出的本机地址，选择 `flows/questions.py:select`。

### 将项目交给 AI 迭代

```bash
demiflow forge context --root "$demo_dir"                                      # 项目现有资产与规范
demiflow forge context --root "$demo_dir" --api demiflow.data:Dataset.filter   # 已安装 SDK 真实签名
demiflow forge check --root "$demo_dir"                                        # 静态检查与执行计划校验
```

从空目录到通过评审的完整开发流程，见 [Forge 与工作台](docs/forge-cli.md)。

---

## 文档

| 主题 | 指南 |
|---|---|
| 流式执行与并发 | [docs/streaming-map.md](docs/streaming-map.md) |
| 请求配额与自适应并发 | [docs/request-policies.md](docs/request-policies.md) |
| 关联、分组与排序 | [docs/relational.md](docs/relational.md) |
| 写入 Lance 表与部分列合并 | [docs/lance-write.md](docs/lance-write.md) |
| 调用大模型 | [docs/llm.md](docs/llm.md) |
| Agent 算子 | [docs/agents.md](docs/agents.md) |
| 图片生成 | [docs/image_generation.md](docs/image_generation.md) |
| 向量编码、建索引与检索 | [docs/vectors.md](docs/vectors.md) |
| 网页检索 | [docs/web-search.md](docs/web-search.md) |
| 内容获取与文档 | [docs/fetch.md](docs/fetch.md) |
| 训练与评测 | [docs/dataset-training.md](docs/dataset-training.md) |
| Forge 与工作台 | [docs/forge-cli.md](docs/forge-cli.md) |

## 当前进展与路线图

DemiFlow 专注以模型调用与多模态处理为核心的 AI 数据生产管线，目前处于高速迭代期：

- **已就绪**：单机多进程流式执行、自有零拷贝交换、异步非对齐检查点与断点续跑、全套 AI 原生算子与全局配额治理、Lance 版本化与训评闭环、Forge 完整开发闭环与本地工作台，以及 SSH / Ray Core 多机部署支持。
- **即将推出**：大规模多机基准测试与完整复现脚本，以及更多集群调度底座适配（如 Kubernetes / Slurm）。

## 参与贡献

欢迎提交 Issue 和 Pull Request。提交代码前，请先阅读[仓库规范](docs/repository-rules.md)。

## 许可证

DemiFlow 采用 [Apache License 2.0](LICENSE) 许可。工作台内置了少量前端库，各自采用宽松许可，声明文件与对应文件一起放在 `demiflow/workbench/web/`。
