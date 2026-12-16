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

**引擎**用一套统一的 Dataset API 跑通数据采集、标注、合成、多模态清洗、训练与评测——模型调用、Agent 与检索不再是黑盒 UDF，而是原生拥有预算、全局配额与断点续跑语义的算子；**无需 Ray 或外部对象存储**，单机即完整部署，按需平滑扩展至 SSH 多机或 Ray 集群。**Forge** 让 AI 在沙箱和真实接口契约下持续开发、修改与验证数据管线，每一次改动都必须凭静态检查、执行计划校验、测试回执与独立评审交付。可选的**工作台**则为人提供查看算子图、封存运行与数据对照的统一视图。

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-zh-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-zh-light.svg" />
    <img src="docs/assets/architecture-zh-light.svg" alt="DemiFlow 架构图：AI 与人通过 Forge 和可选工作台驱动 AI 数据引擎，对接模型与外部服务及 Lance 版本化数据表" width="100%" />
  </picture>
</p>

### 核心亮点

- **模型调用是原生算子，扩容绝不击穿限流**：提示词、多轮 Agent、向量检索、网页搜索与内容获取全部内置预算、Schema 校验与失败列保留；请求额度按账号、出口 IP 与目标服务全局统一计数，扩容 Worker 只提速、不超限。
- **长任务断点续跑，已付费调用绝不重复烧钱**：运行前封存代码、执行计划与输入版本，运行中算子级异步检查点不阻塞吞吐；中断恢复时精准补交缺口，Dataset 内部严格 exactly-once，已确认的模型答案直接复用。
- **不强绑 Ray，有界内存跑通百 GB 多模态**：自带跨进程只读共享内存与点对点网络交换，零外部集群运维单机起步，按需接 SSH 多机或 Ray Core；全链路背压与核外落盘（Out-of-Core）守住内存红线，告别 OOM。
- **Forge：AI-Native 管线研发平台，让 AI 写管线也能放心交付**：内置面向 AI 的研发 Harness——真实 SDK 接口登记、OS 级沙箱隔离、零数据接触的执行计划校验、绑定代码版本的测试回执与独立只读评审，把 AI 编程从“盲写碰运气”变成可审计的工程闭环。
- **追踪数据改动对模型得分的影响**时，可以固定 [Lance](https://github.com/lancedb/lance) 表版本，在同一条管线中用 `fit → select → map_prompt` 训练和评测，对照规则变更前后的样本和得分。

---

## 为什么是 DemiFlow？

大模型时代，数据管线同时发生了两场根本变化：**算什么变了，谁来写也变了。**

传统分析型数据引擎建立在三个早已失效的假设之上：模型调用只是普通 UDF、任务失败靠血缘重算即可、管线永远由熟悉框架的工程师手写。一旦放到真实的 AI 数据生产里，这四个坑立刻爆发：

- **重算 = 重复烧钱 + 答案飘移**：跑了 8 小时的标注与合成任务中途崩溃，按血缘重算意味着几千美金重新烧一遍，且重算出的新答案与下游已保存状态不再一致。
- **扩容 = 击穿限流配额**：外部 LLM API、搜索与抓取按账号和出口 IP 限流，只控算子局部并发时，Worker 一扩容外部请求就成倍放大，频繁触发 429 限流。
- **缓存 = 多模态 OOM**：图片与文档解码后体积暴涨，下游模型推理又比上游 CPU 慢几个数量级，缺乏端到端背压和核外落盘的引擎极易撑爆内存。
- **让 AI 裸写 = 埋雷**：AI 写管线极快，却频繁编造过时 API、重复造轮子、静默吞错并在没有验证证据时宣布完成。

**DemiFlow 从引擎底座到研发平台一次性填平这四个坑**：引擎原生理解预算、配额、异步检查点与有界流式执行；Forge 通过研发 Harness 为 AI 提供真实接口事实与强制核验闭环，让人把精力留在数据策略与效果判断上。

---

## 引擎

### 一套 Dataset API，跑通采集、标注、合成到训评

DemiFlow 的 Dataset API 采用惰性执行。先声明数据变换和资源约束，再用 `run()` 执行管线。调用 `take()`、迭代结果或物化数据集也会触发计算。同一份管线代码可运行在单进程、单机多进程、SSH 多机或 Ray 集群上。

调用算子时可以明确指定读写哪些列。例如，`map_prompt` 可通过 `max_requests` 限制模型请求次数，通过 `error_output` 指定错误列，保留失败行和失败原因。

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
- **预算与容错由引擎兜底**：提示词自带版本与结构化返回校验；请求预算是所有 Worker 与重试共享的全局硬上限，触顶即止；单行异常写入 `error_output`，绝不会让一条脏数据掀翻运行数小时的任务。
- **并发与外部请求配额彻底解耦**：并发只管算子同时处理多少条工作；配额则严格归属于真实限流对象——**账号（多 Key 归一）、出口 IP（多代理共享）、目标站点/服务及资源池**。每一次请求、重试与重定向全部计入真实归属；**增加 Worker 或机器只提升吞吐，绝不放大外部配额。**

### 流式调度与高效数据交换

AI 数据行宽且各阶段耗时悬殊：一张图片或一份 PDF 解码后体积成倍膨胀，而下游 GPU 推理或模型 API 比上游 CPU 慢几个数量级。

- **有界内存下的全链路流式执行**：引擎统一接管并发、缓冲、批大小、内存与临时磁盘预算，执行前即完成资源准入；算子间通过有界通道衔接，下游变慢时自动向上游反压限速；`join`、分组、排序与聚合在超出内存预算时自动溢写落盘（Out-of-Core），让大规模多模态任务在固定内存红线内稳定跑完，彻底告别 OOM。
- **解耦调度，杜绝木桶效应**：并行度不再是一个粗暴的全局数字——数据源切片、逻辑分区、执行进程、GPU 常驻模型副本与在途 API 调用各按自身约束独立决策。单个大文件不会卡死下游并行度，加载到 GPU 上的模型跨分区常驻复用，无需反复重载。
- **零集群依赖的自有数据交换**：数据按物理位置自动选择最低开销路径——同进程直接传引用；同机跨进程大块走只读共享内存，下游原地读取零拷贝、零反序列化；跨主机由 Worker 点对点直连传输，正文不经 Driver 中转。基础安装**不依赖 Ray，也不依赖外部对象存储**：单机多进程即构成完整生产部署，需要横向扩容时无缝接入 SSH 远端主机或 Ray Core。
- **零开销观测**：运行日志只记录恢复与计量必需的事实（进度、提交与已消耗请求数），细粒度耗时追踪按需异步采样，绝不抢占计算路径。

### 容错与断点续跑

面向动辄运行数小时、花费数千美金的标注与合成任务，DemiFlow 将断点续跑做成引擎原生能力，管线业务代码无需编写一行恢复逻辑：

- **运行前封存**：代码、执行计划与输入表版本在启动前即锁定，确保恢复后仍是严格一致的同一次运行。
- **异步非对齐检查点**：结果一经产出立即流向下游；各算子在后台按自身边界保存进度、输出与内部状态，**不暂停流水线、不等待全局对齐**，乱序完成时严守真实完成区间。
- **精准补交，绝不重复付费**：故障恢复时，引擎比对上下游已确认边界，只把缺口部分从已保存的输出补交给下游——**Dataset 内部（含多输入 `join` / `union`）严格 exactly-once；已确认的模型答案直接复用、绝不重新生成或重复付费；Lance 写入按版本核验、绝不重复提交。**

通过命令行或工作台即可完成封存、启动与断点续跑：

```bash
demiflow forge run prepare ./project flows/label.py:run --params configs/label.json --json   # 封存，返回 RUN_ID 与 DIGEST
demiflow forge run start   ./project RUN_ID --expected DIGEST --wait
# 进程中断或机器重启后，从断点精准继续
demiflow forge run resume  ./project RUN_ID --expected DIGEST --wait
```

### 从一处数据改动到模型结论

多数数据引擎在写出结果表时就结束了，但团队真正关心的是：**这次数据改动到底值不值得留？**

每次向 [Lance](https://github.com/lancedb/lance) 表提交写入都会生成新版本，并关联封存的代码、配置和输入版本。可以为同一条 Flow 登记多套配置，在相同的输入版本上分别运行，逐样本对照不同阈值或提示词的效果。

用 `fitted = train.fit(recipe=recipe)` 声明训练任务。要比较第 400 步和第 800 步的模型，在留出集上调用 `map_prompt`，传入 `model=fitted.select(steps=[400, 800])`。选择多个检查点时，必须同时指定 `model_output`，例如 `model_output="step"` 会把每条回答对应的训练步数写入 `step` 列。随后可用 `map` 或 `map_batches` 自定义评分。

跨项目工作流重跑节点时，可复用上游仍然有效的产物。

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
