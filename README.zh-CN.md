<div align="center">

# DemiFlow

**让 AI 编程助手写出可靠的 AI 数据管线。**

从采集、标注、合成到训练评测，一套 Dataset API、一个项目。<br>
助手来写，平台来管，人来核对。

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](#安装)
[![Status: beta](https://img.shields.io/badge/status-beta-orange)](#项目状态)
[![AI-native: Forge](https://img.shields.io/badge/AI--native-Forge-6C47FF)](#一面向-ai-编程助手的研发体系改到第三十轮也不走样)
[![Storage: Lance](https://img.shields.io/badge/storage-Lance-0A7EA4)](https://github.com/lancedb/lance)
[![Backends: Local | Ray](https://img.shields.io/badge/backends-Local%20%7C%20Ray-028CF0)](#三有限资源下的流式调度与高效传输内存有上限数据照样流得快)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#许可证)

[English](README.md) · **简体中文**

</div>

<p align="center">
  <img src="docs/assets/workbench-demo.gif" alt="DemiFlow 工作台实机演示：真实 Python 生成的算子 DAG、节点接口与源码、并排代码阅读、封存运行与输出表、项目 Notebook 与语义化数据工具" width="100%" />
  <br />
  <sub>工作台实机录制（<a href="examples/forge_workspace/README.md"><code>examples/forge_workspace</code></a>）：真实代码生成算子图 → 节点数据流与源码 → 封存运行与版本化输出 → 项目 Notebook 与 <code>data_tools</code>。</sub>
</p>

> 新执行引擎正在合入 main，本文按新引擎编写；旧版接口见 [main-20261206-1 的 README](https://github.com/vincent9299/demiflow/blob/main-20261206-1/README.zh-CN.md) 和下文的[迁移对照](#从旧接口迁移)。

## 为什么是 DemiFlow

训练数据和评测数据的管线，越来越多由 AI 编程助手来写。难的不是第一版，而是之后：

- **助手要长期维护管线。** 改到第三十轮、换过几个助手，还得查到真实的接口、复用已有的实现。在 2025 年的公开评测 ELT-Bench 里，编程助手从零搭 ELT 管线，最好的组合也只做对 [3.9% 的数据模型](https://arxiv.org/abs/2504.04808)。
- **模型调用又贵又不确定。** 按次计费、受配额限制；中断后重算要再付一次钱，模型重答还可能和已保存的结果对不上。
- **资源很容易失控。** 图片和文档解码后体积膨胀，下游一慢内存就堆积，扩容又把外部请求成倍放大。

DemiFlow 把这些问题做进了平台本身：

- **助手查得到真实接口，改完能被核对。** `forge context --api` 返回当前版本的签名和语义；每一轮改动都要经过检查、独立评审，以及绑定代码版本的测试回执。
- **模型调用是一等公民。** 预算、失败列和提示词版本由引擎负责：失败的行留下来并写明原因，超出预算明确报错，不会被悄悄吞掉。
- **中断不重算，不重复付费。** 检查点在后台异步保存；恢复时只补缺口，已确认的结果直接复用。同一次运行连续中断五次，输出与不中断时完全一致。
- **扩容不超额。** 外部请求按账号、出口 IP、目标服务全局计数，加 worker、加机器都不会复制额度。
- **内存有上限，数据照样流得快。** 执行前准入，到上限就背压；同机跨进程用只读共享内存直接读取，跨机按块直传，不经过驱动进程。
- **从样本到结论。** 同一条管线里比较数据配方、训练、在留出集上逐样本打分；每次运行都封存源码、配置和数据版本。

## 它是怎么工作的

```mermaid
flowchart LR
    A["编程助手"] -->|查接口 · 改代码| F["Forge<br/>检查 · 评审 · 测试回执"]
    H["人"] -->|看图 · 看样本 · 对比运行| W["工作台"]
    F --> P["项目<br/>Flow · 算子 · 提示词 · 配置"]
    W --> P
    P --> E["执行引擎<br/>准入 · 背压 · 数据交换 · 检查点"]
    E --> M["模型与外部服务<br/>按真实归属计算额度"]
    E --> T["版本化数据表<br/>Lance"]
```

助手和人打开的是同一个项目目录。助手通过 Forge 查接口、写代码，接受检查和评审；人通过工作台看算子图、样本和运行记录。管线交给执行引擎运行，资源、额度、数据交换和恢复都由引擎负责。

## 与通用数据引擎的区别

| | 通用数据引擎通常 | DemiFlow |
|---|---|---|
| **模型调用** | 作为用户函数调用，预算和恢复由使用者自己处理 | 引擎理解的算子：预算、失败列、提示词版本，恢复时区分已确认的调用 |
| **中断恢复** | 多数从头或按血缘重算；断点续跑通常只覆盖部分算子 | 包括 `join`、`union` 在内的多输入图也只补缺口，已确认的结果不重算、不重发 |
| **外部配额** | 并发按算子或 worker 设置，扩容后总请求量随之放大 | 按账号、出口 IP、目标服务全局计数，不随扩容复制 |
| **谁来写管线** | 熟悉框架的工程师 | 编程助手来写，Forge 约束，人来核对 |
| **数据写完之后** | 流程结束 | 同一条管线里训练、评测、对比数据配方 |

## 适合做什么

- **机器标注：** 决策模型低成本粗筛 → 思考模型按 JSON Schema 细标 → Agent 对照文档查证。
- **数据合成：** 检索、获取素材 → 按模板生成文本或图片 → 质检与去重。
- **评测集与模型对比：** 固定版本的题目表 → 多个模型或配置作答 → 逐样本评分、对比。
- **多模态数据清洗：** 图片和文档的解码、过滤、向量化，在内存上限内流式完成。
- **数据配方消融：** 同一条管线登记多套配置，结果版本化保存，再用训练和评测验证效果。

## 一、面向 AI 编程助手的研发体系：改到第三十轮也不走样

### 1. 一套显式、可查询的 API

所有步骤都用同一套 Dataset API 声明：关联、模型调用、Agent、向量检索、网页检索、内容获取、训练和写入。读哪一列、写到哪一列、失败写到哪里、最多发多少次请求，都写在调用处。

```python
from demiflow.lance import LanceWriteSpec

labeled = (
    questions
    .map_prompt(
        "classify", config="prompts.yaml",          # 带版本的提示词和返回格式
        inputs={"text": "question"}, output="label",
        error_output="label_error",                 # 失败的行保留下来，写明原因
        concurrency=8, max_requests=1_000,          # 并发和请求预算都是硬上限
    )
    .join(reviews, on="case_id", how="left")
    .write(LanceWriteSpec(out_uri, mode="create"), mode="create")   # 写入是声明，不立即执行
)
result = labeled.run()                              # 到这里才执行，返回运行身份和写入回执
```

- **学一个，会全部。** `inputs`、`output`、`error_output`、`concurrency`、`max_requests` 在模型、Agent、向量、检索和获取算子上含义相同。
- **行为都写在明处。** 平台不会悄悄重试、截断输入或更换模型；变换、聚合和写入都是声明，`run()`、`take_all()`、`iter_rows()` 这些执行动作才运行管线；写入只自动新增兼容字段，不会隐式删列或改类型。
- **接口可以查询。** 每个公开接口都登记了签名、说明和语义：读写哪些数据、是否访问网络、惰性还是流式。助手查的是当前安装的版本，不是训练数据里的旧印象。

### 2. Forge：约束编程助手的工程工具

Forge 是一组命令行工具，人和助手共用，可以单独在终端或 CI 中使用。

| 助手需要知道 | Forge 提供 |
|---|---|
| 项目里已经有什么？ | `forge context`：已登记的入口、配置、目录和编码规则 |
| SDK 实际提供什么？ | `forge context --api <符号>`：当前版本的真实签名、说明和语义 |
| 平台最近有什么变化？ | `forge context --topic changes`：影响开发方式的平台变化说明，接手项目的助手都能看到 |
| 新代码放在哪里？ | `forge add`：Flow、算子、提示词、配置各有固定位置 |
| 改对了吗？ | `forge check`：先静态核对接线、参数和目录，不执行业务代码；再在只读沙箱里解析一次执行计划，不读写数据 |
| 还有什么没想到？ | `forge review`：另起一个模型会话做只读评审，意见带文件和行号 |
| 怎么收尾？ | `forge develop`：在受限沙箱里让助手修改项目，检查和评审意见交回原助手返工 |

检查保证接线合规、执行计划能解析；业务行为由项目自己的测试验证。在工作台的开发会话里，平台在 pytest 层为每次测试运行记录回执，并绑定当时的代码版本：凡是改了代码的一轮，最后一次改动之后必须有一次完整的测试运行，这一轮才算完成。

### 3. 算子自带说明

算子用类型声明字段，在函数说明里写清业务含义、参数和一个最小的输入输出例子：

```python
class ScoredRow(TypedDict):
    case_id: str
    score: float


def above_threshold(row: ScoredRow, *, minimum: float) -> bool:
    """Keep a question only when its review score reaches the threshold.

    Args:
        minimum: lowest score that still passes, between 0 and 1

    Example:
        Input: {"case_id": "c02", "score": 0.84}
        Output: True
    """
    return row["score"] >= minimum
```

这份说明有三个读者：下一位助手靠它找到并复用已有算子；`forge check` 核对它是否齐全；工作台把它显示在算子图的节点上。

### 4. 工作台：给人核对用的界面

工作台是浏览器界面（见开头的动图），打开的是和 Forge 同一个项目目录，没有第二份状态。

- **算子图来自真实代码。** 点开节点，可以看到读写的字段、实际参数、对应的源码，以及检查发现的问题。
- **运行与追踪。** 选配置、检查、提交、看日志，需要时取消或从中断处恢复。每次运行封存当时的图、源码、配置、输入版本和输出版本，两次运行可以直接对比。
- **看数据。** 按版本浏览表、取样、看图；内置 Notebook，内核运行在项目的沙箱和权限范围内；常用的看图、质检、标注代码可以沉淀为项目的 `data_tools/`。
- **开发助手。** 在界面里用对话让编程助手修改项目。每一轮改动之后，平台自动做 Forge 检查和独立评审，并核对测试回执。
- **安全默认值。** 服务只监听本机，访问需要令牌；默认只读，运行需要在登记项目和启动服务时分别开启。

## 二、AI 场景的一等公民能力：预算、失败、版本都由引擎负责

在 DemiFlow 里，模型调用、Agent、检索和获取是引擎理解的算子，不是包在 `map` 里的黑盒。引擎因此能对它们限流、计数、记录失败，并在恢复时区分哪些调用已经确认。

### 1. AI 算子

| 类别 | 接口 | 用途 |
|---|---|---|
| **大模型 · 决策模型（System 1）** | `map_prompt`，模型声明 `transport: systemone` | 对文本或图片提出是非问题，得到 0–1 的概率；一次请求可以带多个问题。适合大批量筛选和打分 |
| **大模型 · 思考模型（System 2）** | `map_prompt` | 带版本的提示词，返回按 JSON Schema 校验，不合格可重试；支持远程接口和受管本地模型，可按行路由到不同模型；也可以生成和编辑图片 |
| **Agent** | `map_agent` | 在一行之内多轮调用模型和工具：读文档、查向量、调用项目自己的函数；轮数、调用次数和上下文都有预算 |
| **向量** | `map_embeddings` · `map_search_vectors` | 文本、图片、文档片段编码；返回近邻候选、距离和来源 |
| **按键补充** | `map_lookup` | 按键补充已有信息，保留原行并附加有界的匹配结果；未命中和失败分开记录 |
| **检索** | `map_search_web` | 发现网页和图片链接、摘要和来源；内置二十多个来源，也可以接入自己的来源；只发现，不下载正文 |
| **获取** | `map_fetch` | 按 URL 或内容引用获取内容；默认返回内容引用，需要时显式读取有界字节；校验大小和摘要 |
| **共享名额** | `admit_rows`（高级） | 按去重条件和总名额决定是否接纳一行；名额全局共享，不随 worker 数量复制 |
| **训练与评测** | `fit` → `select` → `map_batches` | 在固定版本的数据上声明训练，选择 checkpoint，用选中的模型对留出集预测并逐样本打分 |

每个标注或生成步骤都带提示词版本、返回格式校验、请求预算和失败列。一批机标或合成数据由哪一版提示词、哪个模型产出，哪些行失败、为什么失败，事后都查得到。

检索 → 获取 → 处理 → 写出直接写成一条普通管线；排队、背压和必要的持久交接由运行时负责，不需要业务自己编排任务队列。

### 2. 数据配方消融与训练评测闭环

一般的数据引擎把表写完就结束了。做数据的团队还要回答：这一处改动单独拿出来，到底起了什么作用？

- **只变一处。** 同一条管线可以登记多套配置（例如阈值 0.80 和 0.90），其余部分是同一份代码、同一个固定版本的输入。
- **两次结果都保留。** 每次运行写出自己的 [Lance](https://github.com/lancedb/lance) 表版本，互不覆盖；运行时的源码、配置和输入版本一起封存。`demiflow workbench run compare` 可以对比两次运行的记录。
- **逐样本对比。** 按版本读回两次结果，直接看哪些样本被留下、哪些被丢掉、哪些的标注变了。
- **接着验证效果。** 用两份数据各自训练，在同一份留出集上预测并逐样本打分。
- **只重做变了的部分。** 多条管线接成的实验里，改了哪个节点就从哪个节点重跑，上游符合条件的结果直接复用。

| 问题 | 在 DemiFlow 里怎么回答 |
|---|---|
| 改了哪条规则？ | 管线是普通 Python；算子、提示词、参数各有固定位置，每次运行封存当时的源码和配置 |
| 哪些样本因此改变？ | 两次运行各有表版本号，可以逐条对比 |
| 值不值得保留？ | 在同一条管线里训练、选 checkpoint、在留出集上逐样本打分，得到对照结果 |

## 三、有限资源下的流式调度与高效传输：内存有上限，数据照样流得快

DemiFlow 把资源管理当作引擎的职责：先准入再执行，到了上限就等待或明确失败，而不是撑爆机器。

- **执行前准入。** 并发、缓冲、批大小、内存和临时磁盘都有明确上限，开始执行之前就做检查。执行方式、实例上限和资源预算在作业启动前用 `ExecutionConfig` 一次声明，作业总预算不随实例数复制。
- **流式执行与背压。** 算子之间用有界通道衔接，下游变慢时上游暂停投递；关联、分组、排序和聚合在数据超过内存时落盘执行。
- **调度概念分开计算。** 数据源切片、逻辑分区、可调度的工作、实际执行的进程、模型驻留份数和在途调用数各自计算：一个切片不会锁死下游的并行度；原生的提示词和向量模型实例可以连续处理多份工作，不随分区反复初始化。
- **按实际位置选择数据交换方式。** 数据块的描述、传递、背压和释放由引擎自己的协议负责，不依赖 Ray 的对象存储：

  | 上下游的位置 | 交换方式 |
  |---|---|
  | 同进程，可以直接衔接 | 直接传递引用，不序列化、不复制 |
  | 同进程，需要各自推进 | 有界内存通道，同时限制条目数和数据大小 |
  | 同机跨进程，大数据块 | 只读共享内存，下游直接读取数组和列数据；默认从 1 MiB 起尝试，可以配置 |
  | 同机跨进程，小消息 | 复用 socket 连接，收发缓冲有上限 |
  | 跨机器 | 复用连接，按接收方分块直接传输，数据不经过驱动进程转发 |

- **算子并发与外部请求额度分开管理。** 算子并发在算子上用 `concurrency`、`node_concurrency` 配置，多个算子可以通过 `concurrency_group` 共享上限。外部请求的额度在 `ExecutionConfig` 里按真实归属声明，归属可以是账号、出口 IP、目标服务、服务副本或副本池，算子用 `request_policy` 引用；增加 worker 或机器不会复制额度，重试和重定向逐次计入。
- **观测不拖慢运行。** 运行记录只保存恢复所必需的信息；细粒度的耗时诊断默认关闭，开启后按采样比例异步收集，缓冲满时丢弃样本，不阻塞计算。
- **部署更轻。** 基础安装不包含 Ray 和 DataFusion，单机多进程直接运行。多机可以经 SSH 直接管理远端主机，也可以选用 Ray Core 作为 worker 宿主。

性能优化和多机验证正在进行，基准数据完成标定后公布。

## 四、大模型长任务的容错与断点续跑：中断不重算，不重复付费

一条合成或标注管线可能连续调用模型几个小时。按血缘重算的恢复方式在这里有两个问题：已经付过费的调用要再付一次；模型重答可能给出不同的结果，和下游已经保存的状态对不上。DemiFlow 把恢复做成引擎自身的能力。

```python
from demiflow import data
from demiflow.execution import RunContext
from demiflow.lance import LanceWriteSpec


def summarize():                                   # 管线在运行上下文里声明
    return (
        data.read_lance(news_uri, version=3)
        .map_prompt("summarize", config="prompts.yaml",
                    inputs={"text": "body"}, output="summary",
                    error_output="summary_error", max_requests=5_000)
        .write(LanceWriteSpec(out_uri, mode="create"), mode="create")
    )


with RunContext.start("runs/newsletter") as run:
    run_ref = run.ref                              # 保存下来：RunRef(directory, run_id)
    summarize().run()

# 进程被杀之后，在新进程里用原来的 run_ref 恢复：
with RunContext.resume(run_ref):
    summarize().run()
```

- **执行前封存。** 固定源码、计划和数据源版本，之后任何时候都能说清这次运行用的是什么；恢复时核对它们没有变。
- **检查点不阻塞计算。** 算子产出合法结果后立即交给下游；检查点在后台保存同一处理边界上的输入进度、输出和内部状态，不要求所有算子同时对齐。
- **按真实完成范围记录。** 并发乱序完成时只记录真正完成的部分：第 82 条完成而第 81 条没有完成时，不会记成“连续完成到 82”。
- **只补交缺口。** 上游保存到第 100 条、下游保存到第 80 条时，恢复后把第 81–100 条交给下游，不重算第 1–80 条，也不把模型重答的新结果拼进已保存的下游状态。

| 范围 | 恢复保证 |
|---|---|
| Dataset 内部结果，包括 `join`、`union` 等多输入的图 | exactly-once：同一次逻辑处理只计入一次；业务本身合法的重复行保留 |
| 检查点之外、仍在途的模型调用 | at-least-once：可能重新调用、重复付费；请求预算跨恢复累计，不因恢复重置 |
| 外部写入 | 按目标的实际能力：能核实原提交时（例如 Lance 的新建、追加、覆盖），恢复不会重复写入；无法确认是否写成时，报告“写入结果未知”，不当作成功或失败 |

新引擎已通过中断恢复测试：同一次运行连续中断五次，恢复后的输出与不中断时完全一致，顺序和合法的重复行都保留；冷启动恢复和 Ray 宿主上的恢复也已验证。

## 安装

需要 Python 3.10 及以上。本版本支持 **Linux x86_64（glibc 2.35 及以上）**。

```bash
# 1. 带两个上游 Arrow 修复的 Lance（原因见下方说明）
pip install "https://github.com/vincent9299/demiflow/releases/download/v0.3.0/pylance-12.0.0+demiflow.arrowfix1-cp310-abi3-manylinux_2_35_x86_64.whl"
# 2. DemiFlow
git clone https://github.com/vincent9299/demiflow.git
cd demiflow
pip install -e ".[llm]"          # 核心 + 大模型客户端
# 可选 extras：ray、embeddings、search、fetch、images、pdf、notebook、workbench-sql 等，见 pyproject.toml
```

> **为什么要单独装一个 Lance？** 官方 `pylance` 直到 14.0.3，写入切片过或可空的嵌套 struct 时会崩溃。上面的 wheel 是 Lance 12.0.0 加上两个已合入 Apache Arrow 上游的修复（[#10835](https://github.com/apache/arrow-rs/pull/10835)、[#10709](https://github.com/apache/arrow-rs/pull/10709)）。补丁和构建步骤见 [patches/lance-12.0.0](patches/lance-12.0.0/README.md)。

## 快速上手

### 改一条评分，两个版本都留着

在一个空目录里运行。假设人工复核把 `c02` 的评分从 0.7 改成 0.9：只提交这一列，再按两次写入各自的版本号读回同一道题。

```python
from pathlib import Path
from demiflow import data
from demiflow.lance import LanceWriteSpec


def committed_version(result):
    (receipt,) = result.write_receipts.values()       # 这次运行只有一个写入
    return receipt["data"]["committed_version"]


uri = str(Path("scores.lance").resolve())
first = data.from_items([
    {"case_id": "c02", "question": "Which bird is pictured?", "score": 0.7}
]).write(LanceWriteSpec(uri, mode="create"), mode="create").run()

target = LanceWriteSpec(uri, mode="merge", on="case_id", update_columns=["score"],
                        expected_version=committed_version(first))
reviewed = data.from_items([{"case_id": "c02", "score": 0.9}]).write(
    target, mode="merge", on="case_id").run()

for version in (committed_version(first), committed_version(reviewed)):
    (row,) = data.read_lance(uri, version=version).take_all(max_rows=10, max_bytes=1 << 20)
    print(version, row["case_id"], row["score"])

# 1 c02 0.7
# 2 c02 0.9
```

`run()` 返回的写入回执里有这次提交的版本号；`expected_version` 防止这次更新盖掉别人刚提交的修改；`take_all` 必须给出行数和字节上限，超限时报错而不是截断。实验报告里写上版本号，以后重看仍能读到当时的数据。详见[写入 Lance 表](docs/lance-write.md)。

### 在浏览器里看一条真实的管线

在仓库根目录运行。它会创建一个独立的题目筛选项目和样例表，然后启动工作台：

```bash
pip install -e ".[images]"
demo_dir="$(mktemp -d)/questions"
python examples/forge_workspace/make_demo.py "$demo_dir"
demiflow workbench view "$demo_dir"
```

打开终端打印的本机地址，进入管道列表，选 `flows/questions.py:select`。工作台从这段 Python 代码生成的算子图如下：

```mermaid
flowchart LR
    C["读取题目表<br/>candidates · 固定版本"] --> N["normalize_question<br/>规范化题面"]
    S["读取评分表<br/>scores · 固定版本"] --> J
    N --> J["join<br/>按 case_id 关联"]
    J --> T["above_threshold<br/>minimum = 0.80 或 0.90"]
    T --> K["keep_selected<br/>只保留达标的行"]
    K --> W["写入结果表<br/>新版本"]
```

示例用同一份输入比较 0.80 和 0.90 两个阈值：前者保留 `c01`、`c02`，后者只保留 `c01`。被筛掉的是哪道题、评分是多少，打开两个输出版本就能看到。说明见[示例项目](examples/forge_workspace/README.md)。

### 让编程助手接手同一个项目

```bash
demiflow forge context --root "$demo_dir"                                      # 项目概况：已登记的入口、配置、目录
demiflow forge context --root "$demo_dir" --api demiflow.data:Dataset.filter   # 查某个接口的真实签名和语义
```

助手接手项目时先看这两份输出：项目里已经有什么，SDK 实际提供什么。改完之后用 `demiflow forge check` 检查；配置评审模型后，`demiflow forge review` 会另起一个只读会话评审改动。从空目录新建项目的完整流程见 [Forge 与工作台](docs/forge-cli.md)。

## 更多例子

### 在一条管线里训练和评测

```python
fitted = train.fit(recipe=recipe, monitors={"validation": validation})   # 声明训练，返回 FitRef
scores = (
    holdout.map_batches(fitted.select(steps=[400, 800]))                   # 用两个 checkpoint 预测
    .map(score_sample)
    .write(LanceWriteSpec(scores_uri, mode="create"), mode="create")
)
scores.run()                                                               # 训练在这里随下游一起提交
```

训练配方（训练器、预测器、保存步数）和评分规则由项目提供。训练作为管线的一部分被封存，所选模型的身份和训练依赖一路保留到评分结果。详见[训练与评测](docs/dataset-training.md)。

### 把多条管线接起来

生成项目发布一张表，评测项目用两套配置跑同一条评分管线，再逐样本比较：

```mermaid
flowchart LR
    G["生成项目 · 生成样本"] -->|固定版本的题目表| A["评测项目 · 基线评分"]
    G -->|同一版本| B["评测项目 · 候选评分"]
    A --> C["逐样本比较"]
    B --> C
```

项目在 `workflows/*.json` 里声明这张图，用 `$from` 引用上游实际发布的表或模型产物。只想重做候选评分时：

```bash
demiflow forge workflow resume --root ./my_project RUN_ID --from-node eval_candidate
```

它重跑这个节点及其下游，其余符合条件的成功结果直接复用。

### 一个完整、可复核的对照实验

仓库里的多模态对照实验研究的问题是：**同一道题，有参考图时模型表现会更好吗？** 它从三张固定版本的表读取概念、图片和关联，从同一题面生成有图、无图两组答案，两路评分读取同一张作答图；从原运行恢复后，数据相同，模型请求数和表版本号都没有增加。示例用本地服务返回预设回复，不需要密钥；它验证的是管线行为，评价模型质量需要换成真实模型。

[管线源码](examples/refgen_reference_case/flows/reference.py) · [运行说明](examples/refgen_reference_case/README.md) · [恢复测试](tests/test_refgen_reference_case.py)

## 能力一览

| 领域 | 接口 |
|---|---|
| **读取** | `from_items` `from_arrow` `from_numpy` `from_pandas` `from_iter` `range` `read_lance` `read_parquet` `read_json` `read_csv` `read_text` `read_records` `read_binary_files` `read_images` `read_sql` `read_datasource` |
| **按行处理** | `map` `flat_map` `filter` `select_columns` `drop_columns` `rename_columns` `random_sample` |
| **AI、检索与获取** | `map_prompt` `map_agent` `map_embeddings` `map_search_vectors` `map_search_web` `map_fetch` `map_lookup` |
| **按批与按键** | `map_batches` `join` `exclude_keys` `reduce_by_key` `group_batches` `deduplicate` `admit_rows` |
| **全局与分区** | `union` `sort` `limit` `aggregate` `count` `sum` `min` `max` `mean` `std` `repartition` `random_shuffle` `randomize_block_order` |
| **写入** | `write(target, mode=...)`：Lance（新建 / 追加 / 覆盖 / 按键合并）、文件目标、自定义 Datasink |
| **执行与消费** | `run` `take` `take_all` `iter_rows` `iter_batches` `materialize` `schema` |
| **训练** | `fit` → `select` → `map` / `map_batches` |
| **运行管理** | `RunContext.start` / `RunContext.resume` · `RunContext.report()` · `ExecutionConfig` |
| **Forge** | `demiflow forge init` · `context` · `add` · `check` · `review` · `develop` · `workflow` |
| **工作台** | `demiflow workbench console` · `view` · `run` · `table` |

### 从旧接口迁移

| 旧接口 | 新写法 |
|---|---|
| `map_async`、`map_cached`、`batch_map` | `map` 或 `map_batches`；同步还是异步由处理函数决定，缓存是执行配置 |
| `map_prompt_async` | `map_prompt` |
| `agentmap_async` | `map_agent` |
| `fetch`、`read_object` | `map_fetch` |
| `search_web`、`search_vectors` / `vector_search_lance`、`lookup_lance` | `map_search_web`、`map_search_vectors`、`map_lookup` |
| `write_lance`、`write_parquet` 等立即执行的写出 | `write(target, mode=...)` 声明，再由 `run()` 等执行动作触发 |
| 立即返回值的 `count`、`aggregate`、`sum` 等 | 返回 Dataset 的声明，可以继续计算或写入 |
| `checkpoints.select(...).predict(...)` | `map_batches(fitted.select(steps=...))`；预测器声明一对一输出时，单个 checkpoint 也可以用 `map` |
| `enqueue`、`read_queue`、`ack_queue` | 移除；检索 → 获取 → 处理 → 写出直接写成普通管线 |
| `decode_document`、`read_documents`、`encode_image` | 不再是 Dataset 方法；在 `map` 里调用对应的工具函数 |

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
| 平台与引擎架构 | [DemiFlow 架构规约](docs/demiflow-architecture.md) |

## 项目状态

DemiFlow 处于 beta 阶段。

| 范围 | 状态 |
|---|---|
| 新执行引擎：调度与数据交换、请求额度、异步检查点、收敛后的接口 | 正在合入 main；功能和中断恢复已验证，性能优化进行中 |
| Forge、工作台与开发助手（含测试回执和独立评审） | 可用 |
| 单机多进程、单机 Ray | 已验证 |
| 多台物理机（经 SSH 或 Ray） | 尚未验证 |
| 付费的第三方训练服务 | 尚未验证 |
| 公开接口：`demiflow.data`、prompt pack、`RunContext`、`demiflow` 命令行 | 以本文和 `forge context --api` 的输出为准 |
| `demiflow.execution`、`demiflow.planning` 下的内部模块 | 可能随时调整 |

## 参与贡献

欢迎提 Issue 和 Pull Request。提交代码前请先阅读：

- [仓库规范](docs/repository-rules.md)：分支、评审门禁和发版流程；
- [有限资源约束](AGENTS.md)：所有改动都要守住内存、批大小和落盘上限；
- [DemiFlow 架构规约](docs/demiflow-architecture.md)：平台边界与引擎模块职责。

## 许可证

DemiFlow 采用 [Apache License 2.0](LICENSE) 许可。工作台内置了少量前端库，它们各自采用宽松许可，声明文件与对应文件一起放在 `demiflow/workbench/web/`。
