<div align="center">

# DemiFlow

**AI Data Engine & Agentic Pipeline Platform**

*First-class model operators under bounded memory — with an engineering harness built for AI-authored pipelines.*

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](#installation)
[![Platform: Forge](https://img.shields.io/badge/platform-Forge-6C47FF)](#forge-the-agentic-pipeline-platform)
[![Storage: Lance](https://img.shields.io/badge/storage-Lance-0A7EA4)](https://github.com/lancedb/lance)
[![Backends: Local | SSH | Ray](https://img.shields.io/badge/backends-Local%20%7C%20SSH%20%7C%20Ray-028CF0)](#streaming-execution-and-high-efficiency-data-exchange)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#license)

**English** · [简体中文](README.zh-CN.md)

</div>

---

DemiFlow brings an **AI data engine** and an **agentic pipeline platform (Forge)** into one cohesive system.

The **engine** runs data collection, labeling, synthesis, multimodal cleaning, training, and evaluation through a single Dataset API—where model calls, multi-turn agents, and retrieval are first-class operators with built-in budgets, global request quotas, and durable recovery. With **zero Ray or external object-store requirement**, a single machine is a complete deployment, scaling out seamlessly to SSH hosts or Ray Core when needed. **Forge** gives AI coding agents real interface ground truth, OS-enforced sandboxes, plan validation, test receipts, and independent review so every pipeline change ships with proof. An optional **Workbench** gives people one place to inspect operator graphs, sealed runs, and versioned data.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-en-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-en-light.svg" />
    <img src="docs/assets/architecture-en-light.svg" alt="DemiFlow Architecture: AI and people drive the AI data engine through Forge and the optional Workbench, connecting to models, external services, and versioned Lance tables" width="100%" />
  </picture>
</p>

### Highlights

- **First-class AI operators with global quota governance**: Prompts, multi-turn agents, embeddings, vector search, web search, and content fetching declare budgets, response schemas, and error columns right at the call site. Request quotas track real accounts, egress IPs, and target services globally—scaling workers speeds up throughput without blowing past rate limits.
- **Durable recovery that never pays twice**: Runs seal code, execution plans, and input versions up front; asynchronous, unaligned operator checkpoints persist progress in the background without pausing the pipeline. Resume replays only the gap—strictly exactly-once inside a Dataset, reusing every confirmed model response.
- **No Ray lock-in, bounded-memory streaming at scale**: Built-in shared-memory zero-copy and direct worker-to-worker network exchange mean zero cluster ops to start, with optional SSH or Ray Core scale-out. End-to-end backpressure and out-of-core spilling keep massive multimodal workloads inside a strict memory ceiling.
- **Forge: the agentic pipeline platform for AI-authored pipelines**: Built around an engineering harness—ground-truth API registry, OS-enforced sandboxing, data-free execution plan validation, code-bound test receipts, and independent read-only review—turning AI pipeline editing from guesswork into an auditable delivery loop.
- **Trace data changes to model scores** by pinning [Lance](https://github.com/lancedb/lance) table versions and running `fit → select → map_prompt` in one pipeline. Compare samples and scores before and after a rule change.

---

## Why DemiFlow?

Large models changed two fundamentals of data engineering at once: **what pipelines compute, and who writes them.**

Traditional analytical engines were built on assumptions that break down in AI data production—treating model calls as opaque UDFs, recovering by recomputing lineage, and assuming every pipeline is hand-written by a framework expert. In production, four failure modes show up immediately:

- **Recomputing means paying twice and drifting answers**: When an 8-hour labeling or synthesis job crashes, lineage recomputation burns thousands of dollars again—and non-deterministic model outputs no longer match downstream state.
- **Scaling workers means tripping rate limits**: External LLM APIs, search providers, and web targets throttle by account and egress IP. Operator-local concurrency alone multiplies external traffic the moment you add workers.
- **Unbounded buffering means multimodal OOM**: Decoded images and documents explode in memory while downstream GPU or API stages run orders of magnitude slower than upstream CPU stages.
- **Unchecked AI edits mean silent regressions**: AI writes pipeline code fast, but hallucinates outdated APIs, duplicates existing operators, swallows row errors, and declares victory without verification.

**DemiFlow solves all four across the engine and the platform together**: the engine natively governs budgets, quotas, async checkpoints, and bounded streaming; Forge enforces real interfaces and harness verification gates so teams focus on data quality and model outcomes.

---

## The Engine

### One Dataset API from ingestion to evaluation

DemiFlow uses a lazy Dataset API. Declare transformations and resource limits, then call `run()` to execute the pipeline. Calling `take()`, iterating over results, and materializing a Dataset also trigger computation. The same pipeline can run in one process, across local processes, on SSH hosts, or on a Ray cluster.

Operator calls specify which columns to read and write. For example, `map_prompt` lets you cap model requests with `max_requests` and keep failed rows with an explanation in the `error_output` column.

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

### Model calls are first-class operators

In most engines, model calls hide inside user functions—leaving the engine blind to cost, external rate limits, and per-row failures. In DemiFlow, prompts, agents, embeddings, vector search, web search, and content fetching are native operators with engine-enforced contracts:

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

- **Full-spectrum AI operators**: Fast decision models for cheap yes/no probability screening, thinking models for structured labeling and synthesis, **multi-turn tool-using agents (`map_agent`)**, image generation and editing, vector encoding and search, web search, and content fetching—all composable with relational operators. Works with remote APIs or engine-managed local model servers, with per-row routing.
- **Engine-enforced budgets and row-level isolation**: Versioned prompts validate every output against its schema; `max_requests` caps total calls across every worker and retry; failed rows are preserved in `error_output` so one bad response never kills an hours-long job.
- **Concurrency and external quotas modeled separately**: Concurrency governs how many items an operator processes in parallel; quotas bind to the real external limit—**accounts (across multiple keys), egress IPs (across proxies), target services, and pools**. Every attempt, retry, and redirect is accounted globally, so **adding workers or machines increases throughput without multiplying external rate limits.**

### Streaming Execution and High-Efficiency Data Exchange

AI rows are wide and stage latencies vary by orders of magnitude: decoded images and documents expand rapidly in memory, while GPU inference or external APIs run far slower than upstream CPU stages.

- **Bounded-memory streaming with out-of-core spill**: The engine owns concurrency, buffering, batching, memory, and scratch-disk budgets with pre-execution admission control. Operators connect through bounded channels that apply end-to-end backpressure whenever downstream slows down, while `join`, grouping, sorting, and aggregation spill cleanly out-of-core—letting massive multimodal jobs finish reliably inside a fixed memory ceiling with zero OOMs.
- **Decoupled scheduling**: Parallelism is never a single blunt knob—source splits, logical partitions, worker processes, resident GPU model replicas, and in-flight API calls are each sized independently. One huge input file never bottlenecks downstream parallelism, and GPU-resident models serve partition after partition without reloading.
- **Zero-cluster-ops native exchange**: Data always takes the fastest physical path—in-process reference passing, read-only shared memory for zero-copy cross-process transfers on the same host, and direct worker-to-worker network streaming across hosts without relaying payloads through the driver. The base install **needs neither Ray nor an external object store**: single-machine multi-process is a complete deployment, scaling out to SSH hosts or Ray Core when needed.
- **Zero-overhead observability**: The run journal records only what recovery and accounting require (progress, commits, and request counts), while fine-grained timing traces sample asynchronously on demand without competing with compute.

### Fault Tolerance and Durable Resume

For labeling and synthesis jobs that run for hours and cost thousands of dollars, DemiFlow builds durable recovery directly into the engine—requiring zero recovery code in your pipeline:

- **Sealed runs**: Code, execution plan, and input table versions are sealed before launch so every resume is deterministically the exact same run.
- **Asynchronous, unaligned checkpoints**: Results flow downstream immediately while each operator persists its own progress, outputs, and state in the background at its own boundaries—**never pausing the pipeline or waiting for global barriers**, and recording only truly completed intervals under out-of-order completion.
- **Gap-only replay without paying twice**: On resume, the engine diffs confirmed boundaries and re-delivers only the gap from saved outputs—**strictly exactly-once inside a Dataset (including multi-input `join` and `union`), reusing every confirmed model response without regeneration or double billing, and verifying Lance commits so writes are never applied twice.**

Seal, start, and resume managed runs from the CLI or Workbench:

```bash
demiflow forge run prepare ./project flows/label.py:run --params configs/label.json --json   # seal; returns RUN_ID and DIGEST
demiflow forge run start   ./project RUN_ID --expected DIGEST --wait
# after a crash or reboot, continue right where it stopped
demiflow forge run resume  ./project RUN_ID --expected DIGEST --wait
```

### From a data change to evidence

Most data engines stop once the output table is written. Teams still need to answer the question that matters: **did this data change actually improve the model?**

Each committed write to a [Lance](https://github.com/lancedb/lance) table creates a version tied to its sealed code, configuration, and inputs. Run the same Flow with different thresholds or prompts on pinned inputs, then compare the resulting table versions sample by sample.

Declare training with `fitted = train.fit(recipe=recipe)`. To compare checkpoints from steps 400 and 800, call `map_prompt` on the holdout set with `model=fitted.select(steps=[400, 800])`. Selecting multiple checkpoints requires `model_output`. For example, `model_output="step"` records the training step for each answer in the `step` column. Then apply your own scoring function with `map` or `map_batches`.

When rerunning a node in a multi-project workflow, you can reuse valid upstream outputs.

Every data change is traced end to end: **which rule changed → which samples changed → how much the model improved.**

---

## Forge: The Agentic Pipeline Platform

AI writes pipeline code quickly, but left unchecked it calls nonexistent APIs, duplicates existing operators, swallows errors, and claims completion without proof. Prompt engineering alone cannot fix this—you need an engineering platform built around a **harness** that controls what ground truth AI sees, enforces where it may act, and gates every change with real verification.

Forge is that agentic pipeline platform. Built around a unified `demiflow forge` CLI (usable from terminals, CI, and coding-agent adapters), it turns AI-authored pipeline development into a managed, auditable loop:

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

- **Ground truth instead of memory**: Every public SDK interface is registered with its live signature, docs, and semantics (reads/writes, network effects, streaming/batch). `forge context` and `forge context --api` return real definitions from the installed version along with existing project operators, so AI reuses what exists instead of hallucinating.
- **OS-enforced sandbox & data-free plan validation**: Write boundaries and network isolation are enforced by the OS, not polite instructions—writes stay inside the project, sensitive host paths are hidden, and network is off by default. Every edit runs through static analysis and full execution-plan resolution in a read-only sandbox, **catching wiring and config bugs before touching a single row of data.**
- **Code-bound test receipts**: However AI invokes tests, the platform records results at the test-framework level and binds them to the final code version; skipped tests are surfaced with reasons so nothing slips through.
- **Independent read-only review & managed rework**: A separate read-only model session (optionally a different model or agent) reviews the frozen candidate against requirements with file-and-line citations. Blocking findings return automatically to the author session until verified (within a strict rework budget), and every delivery carries an auditable receipt.
- **Managed runs & cross-project workflows**: Forge shares the engine's sealing, resource limits, cancellation, resume, and partial-rerun workflow orchestration.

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
