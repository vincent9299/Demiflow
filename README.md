<div align="center">

# DemiFlow

**AI Data Engine & Agentic Pipeline Platform**

*First-class model operators under bounded memory — with an engineering harness built for AI-authored pipelines.*

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](#installation)
[![Platform: Forge](https://img.shields.io/badge/platform-Forge-6C47FF)](#forge)
[![Storage: Lance](https://img.shields.io/badge/storage-Lance-0A7EA4)](https://github.com/lancedb/lance)
[![Backends: Local | SSH | Ray](https://img.shields.io/badge/backends-Local%20%7C%20SSH%20%7C%20Ray-028CF0)](#distributed-execution-and-cpugpu-scheduling)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#license)

**English** · [简体中文](README.zh-CN.md)

</div>

---

DemiFlow brings an **AI data engine** and an **agentic pipeline platform (Forge)** into one cohesive system.

The **engine** runs data collection, labeling, synthesis, multimodal cleaning, training, and evaluation through a single Dataset API—where model calls, multi-turn agents, and retrieval are first-class operators with built-in budgets, global request quotas, and durable recovery. Pipelines can run on one machine or across multiple hosts using SSH or Ray. **Forge** gives AI coding agents real interface ground truth, OS-enforced sandboxes, plan validation, test receipts, and independent review so every pipeline change ships with proof. An optional **Workbench** gives people one place to inspect operator graphs, sealed runs, and versioned data.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-en-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-en-light.svg" />
    <img src="docs/assets/architecture-en-light.svg" alt="DemiFlow Architecture: AI and people drive the AI data engine through Forge and the optional Workbench, connecting to models, external services, and versioned Lance tables" width="100%" />
  </picture>
</p>

### Highlights

| Highlight | Key capabilities |
|---|---|
| **[Native AI operators](#native-ai-operators)** | LLM calls, agents, multimodal generation, vector search, web search, and content retrieval |
| **[Distributed execution and CPU/GPU scheduling](#distributed-execution-and-cpugpu-scheduling)** | Multi-node execution, independent parallelism for each stage, and reuse of loaded models |
| **[Streaming execution and efficient data exchange](#streaming-execution-and-efficient-data-exchange)** | Backpressure, shared memory, cross-node transfers, operator fusion, and out-of-core processing |
| **[Request quotas and cost control](#request-quotas-and-cost-control)** | Shared rate limits, request budgets that include retries, and adaptive concurrency |
| **[Fault tolerance and recovery](#fault-tolerance-and-recovery)** | Asynchronous checkpoints per operator, replay of saved outputs, state recovery, and reliable writes |
| **[End-to-end data preparation and model evaluation](#end-to-end-data-preparation-and-model-evaluation)** | Data collection, cleaning, synthesis, deduplication, training, evaluation, and experiment comparison |
| **[Pipeline development and operations for AI agents](#pipeline-development-and-operations-for-ai-agents)** | Forge development rules, validation, independent review, run diagnostics, and supervision with explicit authorization |

---

## Why DemiFlow?

Large language models play a role in both **data processing** and **pipeline development**. Pipelines call models to label images, generate training examples, and evaluate answers. Developers also use coding assistants to write and maintain those pipelines.

As a pipeline moves from a small trial to a full dataset, developers need to track costs, manage resources, and check that the results are complete.

- **Repeating a model call after an interruption can incur another charge.** Even with the same input, the model may return a different answer that conflicts with results already saved downstream.
- **Several workers may share one request quota.** If a provider limits requests by account, the combined rate can exceed the limit even when each worker handles only a few requests at a time.
- **Images waiting for inference can fill up memory.** Decoded images typically take up much more space than the original files. If decoding consistently outpaces inference, those images accumulate in memory.
- **A successful run can still leave out data.** For example, a coding assistant changing the error handling might filter out samples when model calls fail. Those samples would then be missing from the evaluation.

DemiFlow’s **engine** saves progress and results in the background and reuses confirmed model responses on resume. It also manages shared request quotas and slows upstream work when downstream processing falls behind. **Forge** gives coding assistants the current SDK interfaces, checks code and execution plans, and records test results alongside the code version for review.

---

## The Engine

### One Dataset API from ingestion to evaluation

DemiFlow exposes a single lazy, declarative Dataset API. Pipelines describe transformations and resource requirements. Calling `run()` or `take()`, iterating over results, or materializing a Dataset triggers execution.

When you declare an operator, you can specify which columns it reads and writes, how to keep failed rows, and how many requests it can make.

**Result reuse** works at two levels. Use `materialize()` to share intermediate results across branches in the same run. For deterministic `map` functions, you can also set a cache directory and version to reuse results across runs.

### Supported operators and APIs

#### Native AI and retrieval operators

| Dataset method | What it does | Example uses |
|---|---|---|
| `map_prompt` | Calls a model per row with multimodal inputs and text or structured output | Label data, synthesize examples, score quality |
| `map_prompt` (image mode) | Set `response_format: image` in the prompt pack to store a reference to the generated image in each row | Generate images from text or edit reference images |
| `map_agent` | Lets a model call tools over multiple turns within one row and return a final result | Consult documents or call custom tools before answering |
| `map_embeddings` | Encodes text or images as vectors | Prepare data for semantic indexing or match images to text |
| `map_search_vectors` | Finds nearest neighbors for each query vector and returns a list of candidates | Retrieve similar examples or ground model answers |
| `map_search_web` | Searches the web and returns candidate links and snippets | Research a topic or discover sources |
| `map_fetch` | Retrieves and verifies raw content from a URL or content reference | Download web pages, documents, or media |
| `map_lookup` | Attaches exact key matches from a Lance table or key-value store to each row | Add product attributes or user profiles |

#### Other Dataset APIs

Import the data API with `from demiflow import data`. Call the functions in the first three rows through `data`, as in `ds = data.read_lance(uri)`. Then chain operators on `ds`.

| Category | Interfaces | Usage |
|---|---|---|
| Files and tables | `read_lance` `read_parquet` `read_json` `read_csv` `read_text` `read_records` | Read versioned tables, files, or records with source and error information |
| Media and external sources | `read_images` `read_binary_files` `read_sql` `read_datasource` | Load images, binary files, SQL query results, or a custom data source |
| Dataset creation | `from_items` `from_iter` `from_arrow` `from_pandas` `from_numpy` `range` | Start from in-memory data, an iterator factory, or an integer range |
| Rows and batches | `map` `flat_map` `map_batches` `filter` | Transform rows, expand a row into multiple rows, process batches, or filter rows |
| Columns and sampling | `select_columns` `drop_columns` `rename_columns` `random_sample` `limit` | Select, drop, or rename columns, sample rows by probability, or cap the row count |
| Joins and unions | `join` `exclude_keys` `union` | Join on keys, exclude matching keys, or concatenate datasets. The `join` method supports `inner`, `left`, `semi`, and `anti` |
| Grouping and admission | `reduce_by_key` `group_batches` `deduplicate` `admit_rows` | Reduce or batch by key, persist deduplication decisions, or mark rows by uniqueness and quota rules |
| Aggregation | `aggregate` `count` `sum` `min` `max` `mean` `std` | Compute one or more statistics. For example, `ds.aggregate(data.AbsMax("score"))` computes the maximum absolute score |
| Ordering and partitioning | `sort` `repartition` `random_shuffle` `randomize_block_order` | Sort globally, repartition, shuffle all rows, or shuffle blocks while preserving row order within each block |
| [Training and evaluation](docs/en/dataset-training.md) | `fit` → `FitRef.select` → `map_prompt` | Declare a training job, select model checkpoints, and run inference on a holdout set |
| Table and file writes | `write_lance` `write_parquet` `write_json` `write_csv` | Declare a table or file write. Lance supports create, append, overwrite, and merge |
| General writes | `write` `write_datasink` | Write to a target or custom sink and continue processing the original rows |
| Execution and consumption | `run` `take` `take_all` `iter_rows` `iter_batches` | Run or resume, take the first rows, collect all rows within row and byte limits, or iterate over rows or batches |
| Materialization and schema | `materialize` `schema` | Cache results for reuse within the run or inspect the known schema without executing the pipeline |

### Native AI operators

To draft a reply to a support ticket, use `map_embeddings` to encode the question, `map_search_vectors` to find relevant product documentation, and `map_prompt` to draft a reply based on those documents. For web sources, use `map_search_web` to find pages and `map_fetch` to retrieve their content.

`map_prompt` also supports structured extraction and image generation. Use `map_agent` when a model needs to call tools over multiple turns. You can call a remote API, let the engine start a local model service, or route different rows to different models.

This pipeline classifies questions, joins them with review records on `case_id`, and writes the results to a table.

```python
from demiflow import data


def answered(row) -> bool:
    return "label" in row


labeled = (
    data.read_lance(questions_uri, version=3)
    .map_prompt(
        "classify", config="prompts.yaml",          # versioned prompt + enforced JSON Schema
        inputs={"text": "question"}, output="label",
        error_output="label_error",                 # failed rows stay in-band with their reason
        concurrency=8, max_requests=10_000,         # hard caps on concurrency and total requests
    )
    .filter(answered)                               # only valid answers continue downstream
    .join(data.read_lance(reviews_uri, version=7), on="case_id", how="left")
    .write_lance(labeled_uri, mode="create")
)
labeled.run()
```

If a model call or validation fails, `map_prompt` records the reason in the configured `label_error` column. Here, `filter(answered)` passes only rows with a `label` field to the join.

### Distributed execution and CPU/GPU scheduling

The same pipeline can run in one process, across local processes, or on multiple hosts using SSH or Ray. The engine matches each stage to a host with the required CPU, memory, and GPU capacity. Work can wait for busy resources. If no host meets the requirements, the engine reports why.

For example, several CPU processes can decode images while model replicas run inference on available GPUs. You can set parallelism separately for each stage. Each inference worker can reuse a loaded model across batches.

**Progress and usage** reports show the current stage, elapsed time, and confirmed output row count during long runs. Use `ds.run(on_progress=...)` for live updates or `demiflow.execution.report_run` to inspect run history and cumulative usage.

### Streaming execution and efficient data exchange

- **Backpressure** limits the data queued between operators. When decoding outpaces inference, the decoder waits for space as soon as the buffer reaches its row or byte limit.
- **Data exchange** depends on where operators run. Operators in the same process pass references. Processes on the same host exchange large blocks through read-only shared memory. Workers on different hosts transfer data directly.
- **Operator fusion** reduces intermediate transfers. Adjacent stateless operators can run in sequence on one worker when their partitioning and resource requirements allow it.
- **Out-of-core processing** lets joins and sorts spill intermediate data to temporary storage. A single oversized record or insufficient disk space can still cause an operation to exceed its budget.

### Request quotas and cost control

- **Request budgets** cap the total number of calls. In the classification example, all workers for the model operator share the `max_requests=10_000` budget. Retries count toward it, and a resumed run uses the remaining balance.
- **Shared rate limits** cap requests per time period. If an account allows 600 requests per minute, four workers using it in the same run share those 600 requests. You can also set quotas by network egress or target service.
- **[Adaptive concurrency](docs/en/request-policies.md)** adjusts the number of concurrent requests based on latency and transient errors while respecting the configured quotas.

### Fault tolerance and recovery

- **Asynchronous, unaligned checkpoints** let operators pass results downstream while saving progress, outputs, and state in the background. Each operator records its own completed ranges without waiting for a pipeline-wide checkpoint.
- **Selective replay** reuses saved outputs. If the upstream operator has confirmed the first 100 model responses and the downstream operator has confirmed consuming the first 80, the engine replays responses 81–100 without calling the model again.
- **Write confirmation** uses the table version and write receipts to skip confirmed commits on resume. Lance writes can commit all at once or in batches. Merges require a single commit. If the outcome of an external call is unknown, you may need to verify it manually.

In a standalone run, the engine can resume automatically once after a worker disconnects if recovery checks pass. If the calling process exits, restart it and rebuild the pipeline with the same code and inputs. For example, if you started with `ds.run(directory=path)`, call `ds.run(resume=path)` to continue with the remaining budget.

Forge seals the code, execution plan, and input table versions for managed runs. Use the Workbench or these commands to start and resume them.

```bash
demiflow forge run prepare ./project flows/label.py:run --params configs/label.json --json   # seal; returns RUN_ID and DIGEST
demiflow forge run start   ./project RUN_ID --expected DIGEST --wait
# after a crash or reboot, continue right where it stopped
demiflow forge run resume  ./project RUN_ID --expected DIGEST --wait
```

### End-to-end data preparation and model evaluation

A single pipeline can collect, clean, synthesize, and deduplicate data, then train and evaluate a model. To test a new deduplication rule, apply both the old and new rules to the same input. Inspect which samples changed, then compare the models using the same training settings and evaluation set.

After declaring training with `fitted = train.fit(recipe=recipe)`, pass `model=fitted.select(steps=[400, 800])` to `map_prompt` on the evaluation set to compare checkpoints at steps 400 and 800. When selecting multiple checkpoints, set `model_output`. For example, `model_output="step"` records the training step for each answer in the `step` column.

Each write to a [Lance](https://github.com/lancedb/lance) table creates a new version. Together with the code, configuration, and input versions that Forge records, this lets you trace each experiment back to its training data.

---

## Forge

### Pipeline development and operations for AI agents

Coding agents can use `demiflow forge` to look up project operators and installed SDK interfaces, edit code in a sandbox, validate the execution plan, run tests, and submit changes for independent review. Starting or resuming production runs requires separate authorization.

```mermaid
flowchart LR
    context["Context<br/>real APIs · project facts"] --> agent["AI<br/>edits in sandbox"]
    agent --> checks["Checks<br/>static · plan validation"]
    checks --> tests["Test receipts<br/>bound to code version"]
    tests --> review["Independent review<br/>read-only"]
    review --> delivery["Delivery<br/>with audit receipt"]
    checks -. blocking findings .-> agent
    tests -. blocking findings .-> agent
    review -. blocking findings .-> agent
```

- **Development and validation** start with the project and API details from `forge context`. Forge restricts file writes and network access and checks code and execution plans before reading production data.
- **Independent review** uses test results and skip reasons tied to the code version under review. A read-only reviewer can send blocking issues back to the coding agent for a limited number of revisions.
- **Managed runs** support cancellation, resume, and cross-project workflows. Rerunning part of a workflow can reuse valid upstream results.
- **Run diagnostics** are read-only by default. You can inspect node progress, wait reasons, and write results. You can authorize a local supervisor to resume work within the original budget, with an expiration time and a maximum number of resumes. Unverified external effects require manual review.

### Workbench

The Workbench is the human view of the exact same project—opening the directory Forge operates on directly, with zero duplicated state.

<p align="center">
  <img src="docs/assets/workbench-demo.gif" alt="DemiFlow Workbench walkthrough: operator graph from real Python, node dataflow and source, sealed run and outputs, versioned tables, Notebook, and data tools" width="100%" />
</p>

Operator graphs are generated directly from live Python code with per-node schemas, parameters, source, and check findings. AI development sessions stream live so people can step in anytime. Every run is sealed with its graph, source, config, and data versions for side-by-side comparison, alongside project-native Jupyter notebooks, bounded SQL queries, and versioned table and media browsers. The server binds locally with token authentication and read-only protection by default, enabling managed runs on demand.

---

## How the Engine and Platform Work Together

The engine and Forge are co-designed as one system:

- Because every engine interface is machine-registered, AI-written code is verified against the exact SDK it will run on.
- Because operators declare inputs, outputs, and request budgets explicitly, edits are statically checkable and mistakes stay strictly within budget.
- Because execution plans resolve without touching data, every edit is plan-validated before spending a cent on model calls.
- Because runs are sealed and outputs are versioned, every change is reproducible, sample-comparable, and validated through training and evaluation.

That makes it practical to hand day-to-day pipeline development and maintenance to AI, while people stay focused on data strategy and final judgment.

## What You Can Build

- **Machine annotation**: cheap decision-model screening → JSON Schema thinking-model labeling → agent verification against source documents.
- **Data synthesis**: search and fetch source material → template-driven text or image generation → quality filtering and deduplication.
- **Evaluation sets & model comparison**: pinned question tables → multi-model or multi-config inference → per-sample scoring and diffs.
- **Multimodal data cleaning**: decode, filter, and embed images and documents streaming within a strict memory cap.
- **Data-recipe ablation**: register multiple configs on one pipeline, commit versioned outputs, and validate with native training and evaluation.

---

## Quick Start

### Installation

Supports Linux x86_64 (glibc 2.35+) and Python 3.10+:

```bash
# 1. Install the Lance build used by DemiFlow
pip install "https://github.com/vincent9299/demiflow/releases/download/v0.3.0/pylance-12.0.0+demiflow.arrowfix1-cp310-abi3-manylinux_2_35_x86_64.whl"
# 2. Install DemiFlow
git clone https://github.com/vincent9299/demiflow.git
cd demiflow
pip install -e ".[llm]"          # core + LLM clients; see pyproject.toml for other extras
```

### Your first pipeline

No model required—run directly in an empty directory:

```python
from pathlib import Path

from demiflow import data


def normalize(text: str) -> str:
    """Collapse consecutive whitespace in a question."""
    return " ".join(text.split())


def is_selected(row) -> bool:
    """Keep only questions with review score >= 0.8."""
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

### Add a model call

A prompt pack defines the model, template, and enforced output schema. Works with any OpenAI-compatible endpoint (set `MODEL_BASE_URL` and `MODEL_API_KEY` first):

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

### Inspect in the Workbench

From the repository root, create a sample project and open the local Workbench:

```bash
pip install -e ".[images]"
demo_dir="$(mktemp -d)/questions"
python examples/forge_workspace/make_demo.py "$demo_dir"
demiflow workbench view "$demo_dir"
```

Open the local URL printed in your terminal and select `flows/questions.py:select`.

### Hand a project to AI

```bash
demiflow forge context --root "$demo_dir"                                      # existing project assets & rules
demiflow forge context --root "$demo_dir" --api demiflow.data:Dataset.filter   # live SDK signature
demiflow forge check --root "$demo_dir"                                        # static checks & plan validation
```

For the full workflow from empty directory to reviewed delivery, see [Forge and Workbench](docs/forge-cli.md).

---

## Documentation

| Topic | Guide |
|---|---|
| Streaming execution & concurrency | [docs/streaming-map.md](docs/streaming-map.md) |
| Request quotas and adaptive concurrency | [docs/en/request-policies.md](docs/en/request-policies.md) |
| Joins, grouping & sorting | [docs/relational.md](docs/relational.md) |
| Lance writes & partial-column merges | [docs/lance-write.md](docs/lance-write.md) |
| Calling LLMs | [docs/llm.md](docs/llm.md) |
| Agent operators | [docs/agents.md](docs/agents.md) |
| Image generation | [docs/image_generation.md](docs/image_generation.md) |
| Embeddings, vector indexing & search | [docs/vectors.md](docs/vectors.md) |
| Web search | [docs/web-search.md](docs/web-search.md) |
| Content fetching & documents | [docs/fetch.md](docs/fetch.md) |
| Training & evaluation | [docs/dataset-training.md](docs/dataset-training.md) |
| Forge & Workbench | [docs/forge-cli.md](docs/forge-cli.md) |

## Status & Roadmap

DemiFlow is purpose-built for AI data production and multimodal pipelines, and is under active development:

- **Ready today**: Single-machine multi-process streaming, zero-copy native exchange, asynchronous unaligned checkpoints and durable resume, full AI-native operators with global quota governance, Lance versioning with native training/evaluation, the complete Forge development harness, local Workbench, and SSH / Ray Core multi-node execution.
- **Coming next**: Large-scale multi-node benchmarks with reproducible scripts, plus additional cluster scheduler backends (such as Kubernetes and Slurm).

## Contributing

Issues and Pull Requests are welcome. Please read the [repository rules](docs/repository-rules.md) before submitting changes.

## License

DemiFlow is licensed under the [Apache License 2.0](LICENSE). The Workbench bundles a small set of permissively licensed frontend libraries whose notices live alongside them in `demiflow/workbench/web/`.
