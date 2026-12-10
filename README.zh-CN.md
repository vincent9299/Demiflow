<div align="center">

# DemiFlow

**AI 数据引擎 + 面向编程助手的管线开发 Harness**

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](#安装)
[![Harness: Forge](https://img.shields.io/badge/harness-Forge-6C47FF)](#forge-管线开发-harness)
[![Storage: Lance](https://img.shields.io/badge/storage-Lance-0A7EA4)](https://github.com/lancedb/lance)
[![Backends: Local | Ray](https://img.shields.io/badge/backends-Local%20%7C%20Ray-028CF0)](#有限资源下的流式调度与高效传输)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#许可证)

[English](README.md) · **简体中文**

</div>

DemiFlow 是一个 AI 数据引擎，也是一套面向 AI 编程助手的管线开发 Harness。

**引擎**将数据采集、标注、合成、训练和评测作为同一条 Dataset 管线运行；在这条管线中，模型调用是原生算子，拥有独立的预算、额度和恢复语义。**Forge** 是 Harness，编程助手在其中开发管线：依据真实的接口，在沙箱内修改，每一次改动都须通过核验才被接受。可选的**工作台**供人查看代码、运行记录和数据。

```mermaid
flowchart TB
    agents["编程助手"]
    people["人"]
    subgraph demiflow["DemiFlow"]
        workbench["工作台（可选）<br/>算子图 · 开发会话 · 运行 · Notebook 与数据"]
        forge["Forge · 管线开发 Harness<br/>接口登记 · 沙箱隔离 · 静态检查与执行计划校验 · 测试回执 · 独立评审 · 受管运行"]
        engine["引擎 · AI 数据引擎<br/>Dataset API · AI 算子与请求额度 · 流式执行 · 容错恢复 · 版本化数据"]
    end
    services["模型与外部服务"]
    storage["版本化数据表（Lance）"]
    agents --> forge
    people --> workbench
    workbench --> forge
    workbench --> engine
    forge --> engine
    engine --> services
    engine --> storage
```

了解[**引擎**](#引擎)：

- [**一套 Dataset API**](#一套-api-覆盖整条管线) 覆盖整条管线：读取、变换、关系运算、模型调用、训练、评测和版本化写入。
- [**AI 原生算子**](#模型调用是原生算子)：提示词、Agent、向量、检索和获取都是引擎可理解的算子，预算与失败处理在调用处声明，请求额度跨 worker、跨机器统一生效。
- [**有限资源下的流式执行**](#有限资源下的流式调度与高效传输)：执行前准入，全链路背压，各调度量独立确定，数据交换方式随拓扑选择。
- [**可恢复的长任务**](#大模型长任务的容错与断点续跑)：运行前封存，算子级异步检查点，恢复时仅补交缺口；中断的任务无需重算，已确认的模型调用也不会重复付费。
- [**版本化的数据与实验**](#从一处数据改动到结论)：输出提交为新的表版本，并与产生它的代码和输入相对应；改动可逐样本对比，并通过训练和评测验证。

了解 [**Forge**](#forge-管线开发-harness)，管线开发 Harness：

- **接口登记**：助手查询的是已安装 SDK 的真实签名和项目的实际内容，而非依赖记忆。
- **沙箱隔离与执行计划校验**：修改在操作系统强制的边界内进行；每次改动的执行计划都会被解析校验，全程不读写数据。
- **测试回执**：测试运行由平台记录，并与所运行的代码版本绑定。
- **独立评审**：由另一个只读的模型会话评审每个候选改动，意见标明文件和行号。
- **受管运行与工作流**：可封存、可恢复的运行，以及跨项目的工作流；助手与人使用同一组命令。

了解[**工作台**](#工作台)：由真实代码生成的算子图、实时的开发会话、封存且可对比的运行、Notebook 与版本化数据。

DemiFlow 可在单机上以多进程运行，也可通过 SSH 使用远端主机，或以 Ray Core 作为 worker 宿主。安装方式见[快速开始](#快速开始)。

## 为什么是 DemiFlow？

大模型同时改变了两件事：数据管线计算什么，以及管线由谁编写。

*计算什么。* 管线的核心算子变成了模型调用：按次计费，受服务方限流，结果不确定；所处理的图片和文档，解码后体积成倍增长。

*由谁编写。* 越来越多的管线由编程助手编写和维护。助手速度很快，但会使用训练数据中的过时接口，重复实现项目中已有的代码，并在未经验证时就报告完成。

面向分析型负载设计的数据引擎建立在三个假设之上，而这两个变化使它们不再成立：模型调用只是普通的用户函数；丢失的工作重算即可；管线由熟悉框架的工程师编写。在这些假设下，引擎无从得知一次调用的成本和限流方；恢复时要为相同的答案重复付费，还可能得到不同的答案；助手编写的代码也无人核验。

DemiFlow 为每个假设提供了对应的机制。模型调用是声明了预算和额度的算子。恢复时仅补交缺失的部分，不重算已完成的部分。开发过程本身也是系统的一部分：Harness 让助手依据真实接口工作，并核验每一次改动。在此之下，流式运行时使大规模的多模态数据始终处于单机内存上限之内。

## 引擎

### 一套 API 覆盖整条管线

引擎是一个完整的数据引擎，对外提供一套惰性、声明式的 Dataset API。一条管线由一系列算子组成，直到 `run()` 等执行动作被调用时才真正运行。同一份代码可以在单进程、多进程或多台主机上运行。

| 领域 | 接口 |
|---|---|
| 读取 | `read_lance` `read_parquet` `read_json` `read_csv` `read_text` `read_images` `read_binary_files` `read_sql` `read_records` `read_datasource` `from_items` `from_arrow` `from_pandas` `from_numpy` `from_iter` `range` |
| 变换 | `map` `flat_map` `map_batches` `filter` `select_columns` `drop_columns` `rename_columns` `random_sample` `limit` |
| 关系运算 | `join` `exclude_keys` `reduce_by_key` `group_batches` `deduplicate` `admit_rows` `union` `sort` `aggregate` `count` `sum` `min` `max` `mean` `std` `repartition` `random_shuffle` |
| AI 与检索 | `map_prompt` `map_agent` `map_embeddings` `map_search_vectors` `map_search_web` `map_fetch` `map_lookup` |
| 训练与评测 | `fit` → `select` → `map_batches` |
| 写入 | `write_lance` `write_parquet` `write_json` `write_csv` `write_datasink` |
| 执行与消费 | `run` `take` `take_all` `iter_rows` `iter_batches` `materialize` `schema` |

所有行为都是显式的。算子读取和写入哪些列、失败记录到哪里、最多发出多少次请求，都在调用处声明。引擎不会隐式重试、截断输入或更换模型；写入操作也不会自行删除列或更改类型。

### 模型调用是原生算子

在多数引擎中，模型调用被封装在用户函数内部。引擎不知道它会产生费用，不知道它受服务方限流，也不知道它可能在某一行失败、在下一行成功。在 DemiFlow 中，提示词、Agent、向量编码与检索、网页检索和内容获取都是引擎可理解的算子，每次调用的行为边界在调用处声明：

```python
from demiflow import data


def answered(row) -> bool:
    return "label" in row


labeled = (
    data.read_lance(questions_uri, version=3)
    .map_prompt(
        "classify", config="prompts.yaml",          # 带版本的提示词及其返回格式
        inputs={"text": "question"}, output="label",
        error_output="label_error",                 # 失败的行予以保留，并记录原因
        concurrency=8, max_requests=10_000,         # 并发数与请求总数均为硬上限
    )
    .filter(answered)                               # 仅让模型已作答的行进入后续步骤
    .join(data.read_lance(reviews_uri, version=7), on="case_id", how="left")
    .write_lance(labeled_uri, mode="create")
)
labeled.run()
```

这些声明是由引擎强制执行的契约。提示词带有版本和返回格式，每个回复都按该格式校验。请求预算是所有 worker 和重试共享的上限：预算耗尽后不再发出任何请求。调用失败的行连同原因保留在数据集中，因此单次异常回复既不会中止已运行数小时的任务，也不会从结果中丢失。

这些算子覆盖了 AI 管线使用模型的各种方式：快速的决策模型对是非问题给出概率，适用于大批量、低成本的筛选；思考模型返回结构化结果；Agent 在单行之内多轮调用模型和工具；此外还有向量编码与检索、网页检索和内容获取。它们与关联、过滤、写入一样，可以自由组合。模型可以是远程接口，也可以是由引擎启动和管理的本地模型服务；支持按行路由到不同的模型；同一个提示词算子还可以生成和编辑图片。

额度与并发分开建模。并发描述一个算子同时处理多少工作；额度则归属于服务方实际施加限制的对象：账号、出口 IP、服务，或由它们组成的资源池。算子引用预先声明的请求策略，引擎在整个运行范围内，将每一次请求、重试和重定向计入其真实归属。增加 worker 或机器只影响处理速度，额度不会因此被放大。

### 有限资源下的流式调度与高效传输

AI 数据的行很宽，各阶段的处理速度差异悬殊。单行数据可能包含一张图片或一份文档，解码后体积成倍增长；GPU 或 API 阶段的处理速度，可能比上游的 CPU 阶段低几个数量级。如果引擎把来不及处理的数据全部缓存，内存终将耗尽；如果每两个阶段之间都进行序列化，大量时间将耗费在数据复制上。

DemiFlow 将资源管理作为引擎自身的职责。并发、缓冲、批大小、内存和临时磁盘均有声明的上限，工作在开始之前先按这些上限准入；达到上限时，引擎等待或明确报错，而不会耗尽机器资源。算子之间通过有界通道连接，较慢的阶段会使其上游暂停；关联、分组、排序和聚合在数据超出内存时落盘执行。

并行度并非单一的数值。下列各个量受不同的约束决定，因此由引擎分别确定：

| 调度量 | 决定因素 |
|---|---|
| 数据源切片 | 输入数据的存储方式 |
| 分区 | 数据的划分要求：按键、按顺序、按状态 |
| 执行进程 | 可用的 CPU 和内存 |
| 模型驻留副本数 | GPU 显存，或模型服务的容量 |
| 在途调用数 | 预算和额度 |

因此，单个大文件不会限制下游的并行度；加载到 GPU 上的模型可以连续服务多个分区，无需为每个分区重新加载。

数据按其所在位置，选择开销最小的传输路径。同一进程内的算子直接传递引用。同一主机的进程之间，大数据块通过只读共享内存传递，下游原地读取，无需复制或反序列化。跨主机时，worker 将数据直接发送给目标 worker，不经驱动进程中转。交换协议由引擎自行实现，因此基础安装既不依赖 Ray，也不依赖外部对象存储：单机多进程即构成完整的部署，需要时可接入通过 SSH 管理的远端主机或 Ray 集群作为 worker 宿主。

观测遵循同样的原则。运行日志仅记录恢复和计量所需的内容，例如进度、提交和已消耗的请求数；细粒度的耗时诊断默认关闭，开启后异步采样，缓冲不足时丢弃样本，不阻塞计算。

### 大模型长任务的容错与断点续跑

一个标注或合成任务可能连续调用模型数小时。数据引擎的经典恢复方式是按血缘重算丢失的工作，这在此处存在两个根本问题：已付费的调用需要再次付费；对同一问题再次请求模型，可能得到不同的答案，与下游算子已保存的结果不一致。

DemiFlow 将恢复作为引擎自身的能力，管线代码中无需编写任何恢复逻辑。运行开始之前，程序、执行计划和输入版本先行封存，因此恢复后仍是同一次运行。运行期间，结果一经产生即交付下游；每个算子在后台、在各自的边界上保存自身的进度、输出和状态，既不暂停管线，也不要求其他算子对齐。调用乱序完成时，仅记录真正完成的部分。恢复时，引擎比对每个算子已确认的范围，仅将缺口部分从已保存的输出中补交给下游：已确认的答案直接复用，不会重新生成。

各个范围的保证程度均有明确说明：

| 范围 | 保证 |
|---|---|
| Dataset 内部的结果，包括 `join`、`union` 等多输入的图 | exactly-once：同一次逻辑处理只计入一次，业务上合法的重复行予以保留 |
| 最后一个检查点之后仍在途的模型调用 | at-least-once：可能被重新发出；请求预算跨恢复累计，不因恢复而重置 |
| 外部写入 | 取决于目标的能力：Lance 的新建、追加和覆盖可以核实，不会重复写入；无法确认是否写入成功时，如实报告"结果未知"，不作推测 |

受管运行可通过命令行或工作台封存、启动和恢复：

```bash
demiflow forge run prepare ./project flows/label.py:run --params configs/label.json --json   # 封存，返回 RUN_ID 与 DIGEST
demiflow forge run start   ./project RUN_ID --expected DIGEST --wait
# 进程崩溃或机器重启后，从中断处继续
demiflow forge run resume  ./project RUN_ID --expected DIGEST --wait
```

### 从一处数据改动到结论

多数数据引擎在数据表写出后即告结束。数据团队仍需回答：这张表背后的改动是否值得。

每次写入 [Lance](https://github.com/lancedb/lance) 表都会提交一个新版本，每次受管运行都会封存其使用的代码、配置和输入版本。同一个 Flow 可以登记多套配置，例如两个阈值或两版提示词，并在同一份固定版本的输入上分别运行；输出是互不覆盖的版本，可以读回并逐样本对比。训练和评测同样是算子：管线可以用各版本的数据分别训练模型、选择 checkpoint，并在留出集上逐行评分。多条管线组成一个实验时，修改某个节点后，只需重跑该节点及依赖它的部分，其余结果直接复用。

由此，每一处改动都可以全程追溯：修改了哪条规则，哪些样本因此改变，模型效果是否提升。

## Forge 管线开发 Harness

编程助手能力很强，但并不可靠。它编写代码的速度很快，却也会调用已不存在的接口，重复实现项目中已有的算子，并在缺乏证据时宣布完成。仅靠改进提示词无法解决这一问题，需要的是 Harness：由它决定助手能看到什么、可以在哪里操作、每次改动如何核验，以及核验未通过时如何处理。

Forge 就是面向数据管线的 Harness。它是一组由助手和人共用的命令 `demiflow forge`，可在终端或 CI 中使用；这些命令组合起来，构成一个受管的开发闭环：

```mermaid
flowchart LR
    context["上下文<br/>真实接口 · 项目事实"] --> agent["编程助手<br/>在沙箱内修改"]
    agent --> checks["检查<br/>静态检查 · 执行计划校验"]
    checks --> tests["测试回执<br/>绑定代码版本"]
    tests --> review["独立评审<br/>只读"]
    review --> delivery["交付<br/>附带回执"]
    checks -. 意见 .-> agent
    tests -. 意见 .-> agent
    review -. 意见 .-> agent
```

**以事实取代记忆。** SDK 的每个公开接口都登记了签名、文档和语义：读写哪些数据、是否访问网络、惰性还是流式。`forge context` 向助手说明项目中已有的内容，`forge context --api` 返回某个接口在已安装版本中的真实定义。Flow、算子、提示词、配置和依赖各有固定的位置和唯一的声明，算子带有类型化的字段和文档化的示例，因此后续的助手能够找到并复用已有的实现，而不是重复编写。

**沙箱隔离与执行计划校验。** 助手的工作边界由操作系统强制，而非依靠指令约束：只能写入项目目录，宿主机的敏感路径被屏蔽，网络默认关闭，须经授权才能开放。越界操作在发生时即被拦截。随后，每次改动先经过静态检查，核对接线、参数、导入和目录结构；再在只读沙箱中解析执行计划，其构建方式与真实运行完全一致，但不读写任何数据。

**测试回执。** 管线的行为是否正确，由项目自身的测试验证。无论助手以何种方式启动测试，平台都在测试框架层记录每一次运行，并将结果与所运行的代码版本绑定。修改了代码的一轮，须在代码的最终版本上完成一次完整的测试运行才算结束；被跳过的测试会连同原因一并报告，因为跳过的测试不构成任何验证。

**独立评审。** 由另一个模型会话（可使用与作者不同的助手或模型）在只读沙箱中，对照需求和评审指南，评审已固定的候选改动。评审意见标明文件和行号。评审是静态的：不运行代码，只有真实运行才能确认的事项单独列出；评审期间执行的命令随评审一并保存，以备核查。

任一环节给出的阻断意见，都会连同具体内容交回同一个助手会话，直至改动通过或返工预算耗尽；每次交付都附带回执，列明已核验的内容。各类编程助手通过统一的适配层接入，因此无论由哪个助手编写，闭环都保持一致。

**受管运行与工作流。** Forge 同时负责运行它所参与构建的管线。受管运行会封存起始时的代码、配置和输入版本，执行资源限额，并支持取消和恢复。工作流将多个项目的 Flow 串联起来，下游引用的是上游节点实际发布的表和模型；从任意节点重跑时，上游仍然有效的结果全部复用。

### 工作台

工作台是同一个项目面向人的视图。它打开的就是 Forge 所操作的目录，不保存第二份状态。

<p align="center">
  <img src="docs/assets/workbench-demo.gif" alt="DemiFlow 工作台实机演示：真实 Python 生成的算子图、节点数据流与源码、封存运行与输出、版本化数据表、Notebook 与数据工具" width="100%" />
</p>

算子图由真实代码生成，每个节点都可查看其读写的字段、参数、源码以及检查发现的问题。开发会话实时呈现，人可以随时介入。每次运行都连同当时的算子图、源码、配置和数据版本一并封存，两次运行可以直接对比。数据通过原生 Jupyter Notebook 探索，内核运行在项目自身的环境中；同时提供有界的 SQL 查询，以及版本化数据表和媒体文件的目录。服务仅监听本机，访问需要令牌；默认只读，运行功能须显式开启。

## 引擎与 Harness 的协同设计

引擎与 Harness 是为彼此设计的。每个接口都有登记，因此助手的代码可以对照其实际运行所用的 SDK 进行检查。算子声明了输入、输出和预算，因此改动可以静态核验，出错的代价也不会超出预算。执行计划无需接触数据即可解析，因此每次修改在运行之前都能完成一次执行计划校验。运行被封存、输出有版本，因此一处改动的效果可以复现，并逐样本对比。

正因如此，将数据管线的长期维护交给编程助手才是可行的，人只需在关键之处做出判断。

## 适合做什么

- **机器标注**：决策模型低成本初筛 → 思考模型按 JSON Schema 精细标注 → Agent 对照文档查证。
- **数据合成**：检索并获取素材 → 按模板生成文本或图片 → 质检与去重。
- **评测集与模型对比**：固定版本的题目表 → 多个模型或配置作答 → 逐样本评分与对比。
- **多模态数据清洗**：图片和文档的解码、过滤、向量化，在内存上限内流式完成。
- **数据配方消融**：同一条管线登记多套配置，结果版本化保存，并通过训练和评测验证。

## 快速开始

### 安装

需要 Python 3.10 及以上，目前支持 Linux x86_64（glibc 2.35 及以上）。

```bash
# 1. DemiFlow 使用的 Lance 版本
pip install "https://github.com/vincent9299/demiflow/releases/download/v0.3.0/pylance-12.0.0+demiflow.arrowfix1-cp310-abi3-manylinux_2_35_x86_64.whl"
# 2. DemiFlow
git clone https://github.com/vincent9299/demiflow.git
cd demiflow
pip install -e ".[llm]"          # 核心与大模型客户端；其他 extras 见 pyproject.toml
```

### 第一条管线

这条管线不需要模型，在空目录中运行即可：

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

提示词文件定义模型、提示词以及每个回复必须满足的格式。任何兼容 OpenAI 接口的服务均可使用；请先设置 `MODEL_BASE_URL` 和 `MODEL_API_KEY`。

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

在仓库根目录运行以下命令，创建一个小型的题目筛选项目并打开：

```bash
pip install -e ".[images]"
demo_dir="$(mktemp -d)/questions"
python examples/forge_workspace/make_demo.py "$demo_dir"
demiflow workbench view "$demo_dir"
```

打开终端输出的本机地址，选择 `flows/questions.py:select`。

### 将项目交给编程助手

```bash
demiflow forge context --root "$demo_dir"                                      # 项目中已有的内容
demiflow forge context --root "$demo_dir" --api demiflow.data:Dataset.filter   # 已安装 SDK 的真实签名
demiflow forge check --root "$demo_dir"                                        # 静态检查与执行计划校验
```

从空目录到通过评审的完整开发流程，见 [Forge 与工作台](docs/forge-cli.md)。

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

## 适用范围与项目状态

DemiFlow 面向这样一类管线：成本和风险主要来自模型调用和多模态数据，并且由编程助手参与编写。它不是分析引擎的替代品：对于纯关系型的结构化数据负载，向量化查询引擎的性能更好。

项目处于积极开发阶段，接口仍可能调整。目前支持 Linux x86_64（glibc 2.35 及以上）和 Python 3.10 及以上。单机执行是验证最充分的形态；多机部署已可使用，但尚未进行规模化评测。目前不公布性能数据；基准测试将与复现脚本一并发布。

## 参与贡献

欢迎提交 Issue 和 Pull Request。提交代码前，请先阅读[仓库规范](docs/repository-rules.md)。

## 许可证

DemiFlow 采用 [Apache License 2.0](LICENSE) 许可。工作台内置了少量前端库，它们各自采用宽松许可，声明文件与对应文件一起放在 `demiflow/workbench/web/`。
