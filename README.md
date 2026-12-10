<div align="center">

# DemiFlow

**AI data engine + pipeline development harness for coding agents**

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](#installation)
[![Harness: Forge](https://img.shields.io/badge/harness-Forge-6C47FF)](#forge-the-pipeline-harness)
[![Storage: Lance](https://img.shields.io/badge/storage-Lance-0A7EA4)](https://github.com/lancedb/lance)
[![Backends: Local | Ray](https://img.shields.io/badge/backends-Local%20%7C%20Ray-028CF0)](#streaming-execution-under-limited-resources)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#license)

**English** · [简体中文](README.zh-CN.md)

</div>

DemiFlow is an AI data engine and a pipeline development harness for AI coding agents.

The **engine** runs data collection, annotation, synthesis, training, and evaluation as one Dataset pipeline, in which model calls are first-class operators with budgets, quotas, and recovery semantics of their own. **Forge**, the harness, is where coding agents develop those pipelines: against the real interfaces, inside a sandbox, with every change verified before it is accepted. An optional **Workbench** lets people review the code, the runs, and the data.

```mermaid
flowchart TB
    agents["Coding agents"]
    people["People"]
    subgraph demiflow["DemiFlow"]
        workbench["Workbench (optional)<br/>operator graphs · development sessions · runs · notebooks and data"]
        forge["Forge · pipeline development harness<br/>interface registry · sandbox · static checks and plan validation · test receipts · independent review · managed runs"]
        engine["Engine · AI data engine<br/>Dataset API · AI operators and request quotas · streaming execution · recovery · versioned data"]
    end
    services["Models and external services"]
    storage["Versioned tables (Lance)"]
    agents --> forge
    people --> workbench
    workbench --> forge
    workbench --> engine
    forge --> engine
    engine --> services
    engine --> storage
```

Learn more about the [**engine**](#the-engine):

- [**One Dataset API**](#one-api-for-the-whole-pipeline) for the whole pipeline: reading, transforming, relational operations, model calls, training, evaluation, and versioned writes.
- [**AI-native operators**](#model-calls-are-first-class-operators): prompts, agents, embeddings, search, and fetching are operators the engine understands, with declared budgets and failure handling, and request quotas that hold across workers and machines.
- [**Streaming under limited resources**](#streaming-execution-under-limited-resources): admission before execution, end-to-end backpressure, independently sized scheduling quantities, and data exchange that follows the topology.
- [**Durable recovery**](#recovery-for-long-running-paid-computation): sealed runs, asynchronous operator-level checkpoints, and gap-only re-delivery, so an interrupted job neither recomputes nor pays again for confirmed model calls.
- [**Versioned data and experiments**](#from-a-data-change-to-evidence): outputs are committed as new table versions tied to the code and inputs that produced them, so changes can be compared sample by sample and validated by training and evaluation.

Learn more about [**Forge**](#forge-the-pipeline-harness), the harness:

- **Interface registry**: agents query the installed SDK's real signatures and the project's actual contents instead of recalling them.
- **Sandboxing and plan validation**: edits happen inside OS-enforced boundaries, and every change's execution plan is resolved and validated without touching data.
- **Test receipts**: test runs are recorded by the platform and bound to the code version they ran on.
- **Independent review**: a separate, read-only model session reviews each candidate and cites files and lines.
- **Managed runs and workflows**: sealed, resumable runs and cross-project workflows, driven by the same commands for agents and people.

And about the [**Workbench**](#workbench): operator graphs built from the real code, live development sessions, sealed and comparable runs, notebooks and versioned data.

DemiFlow runs on a single machine with multiple processes, and can use remote hosts over SSH or Ray Core as the worker host. To install it, see [Quick start](#quick-start).

## Why DemiFlow?

Large language models have changed both what a data pipeline computes and who writes it.

*What it computes.* The central operators of a pipeline are now model calls. They are billed per request, rate-limited by the provider, and nondeterministic, and they run over images and documents that grow many times larger once decoded.

*Who writes it.* More and more pipelines are written and maintained by coding agents. Agents work fast, but they reach for interfaces remembered from training data, re-implement code the project already has, and report success before anything has been verified.

Data engines built for analytics rest on three assumptions that these changes break: that a model call is just another user-defined function, that lost work can simply be recomputed, and that pipelines are written by engineers who know the framework. Under those assumptions the engine cannot see what a call costs or who rate-limits it, recovery pays twice for the same answers and may get different ones, and nothing checks what an agent writes.

DemiFlow replaces each assumption with a mechanism. Model calls are operators with declared budgets and quotas. Recovery re-delivers only what is missing instead of recomputing what is done. And the development process is part of the system: a harness grounds the agent in real interfaces and verifies every change. Underneath, a streaming runtime keeps large multimodal data within the memory of the machine it runs on.

## The engine

### One API for the whole pipeline

The engine is a complete data engine behind one lazy, declarative Dataset API. A pipeline is a chain of operators; nothing runs until an action such as `run()`, and the same code runs on one process, on many, or across hosts.

| Area | API |
|---|---|
| Read | `read_lance` `read_parquet` `read_json` `read_csv` `read_text` `read_images` `read_binary_files` `read_sql` `read_records` `read_datasource` `from_items` `from_arrow` `from_pandas` `from_numpy` `from_iter` `range` |
| Transform | `map` `flat_map` `map_batches` `filter` `select_columns` `drop_columns` `rename_columns` `random_sample` `limit` |
| Relational | `join` `exclude_keys` `reduce_by_key` `group_batches` `deduplicate` `admit_rows` `union` `sort` `aggregate` `count` `sum` `min` `max` `mean` `std` `repartition` `random_shuffle` |
| AI and retrieval | `map_prompt` `map_agent` `map_embeddings` `map_search_vectors` `map_search_web` `map_fetch` `map_lookup` |
| Train and evaluate | `fit` → `select` → `map_batches` |
| Write | `write_lance` `write_parquet` `write_json` `write_csv` `write_datasink` |
| Execute and consume | `run` `take` `take_all` `iter_rows` `iter_batches` `materialize` `schema` |

Behavior is explicit throughout. Which columns an operator reads and writes, where its failures go, and how many requests it may send are stated at the call site. The engine does not silently retry, truncate input, or switch models, and a write never drops a column or changes a type on its own.

### Model calls are first-class operators

In most engines a model call hides inside a user function. The engine cannot tell that it costs money, that a provider limits it, or that it can fail for one row and succeed for the next. In DemiFlow, prompts, agents, embeddings, vector search, web search, and fetching are operators the engine understands, and what each call may do is declared where it is made:

```python
from demiflow import data


def answered(row) -> bool:
    return "label" in row


labeled = (
    data.read_lance(questions_uri, version=3)
    .map_prompt(
        "classify", config="prompts.yaml",          # a versioned prompt and its response schema
        inputs={"text": "question"}, output="label",
        error_output="label_error",                 # a failed row is kept, with the reason
        concurrency=8, max_requests=10_000,         # hard limits on parallelism and total requests
    )
    .filter(answered)                               # continue with the rows the model answered
    .join(data.read_lance(reviews_uri, version=7), on="case_id", how="left")
    .write_lance(labeled_uri, mode="create")
)
labeled.run()
```

These declarations are contracts the engine enforces. A prompt carries a version and a response schema, and every reply is validated against it. The request budget is a ceiling shared by all workers and retries: once it is spent, no further request is sent. A row whose call fails stays in the dataset with the reason recorded, so one bad response neither ends a run that has been going for hours nor disappears from the result.

The operators cover the ways AI pipelines use models: fast decision models that answer yes-or-no questions with a probability, for cheap screening at volume; thinking models that return structured output; agents that take several turns with tools inside a single row; embeddings and vector search; web search and content fetching. All of them compose with joins, filters, and writes like any other operator. Models can be remote APIs or local model services that the engine starts and manages, rows can be routed to different models, and the same prompt operator also generates and edits images.

Quotas are modeled separately from concurrency. Concurrency says how much work an operator does at once; a quota belongs to whoever the provider actually limits: an account, an egress IP, a service, or a pool of them. Operators refer to a declared request policy, and the engine counts every request, retry, and redirect against its real owner across the whole run. Adding workers or machines changes how fast the work proceeds, never how much quota it consumes.

### Streaming execution under limited resources

AI data is wide and uneven. A single row may hold an image or a document that grows many times larger when decoded, and a GPU or API stage can be orders of magnitude slower than the CPU stage that feeds it. An engine that buffers whatever it cannot process yet will exhaust memory; one that serializes data between every pair of stages will spend its time copying bytes.

DemiFlow makes resources the engine's responsibility. Concurrency, buffers, batch sizes, memory, and scratch disk all have declared limits, and work is admitted against them before it starts; at a limit the engine waits or fails with a clear error instead of overrunning the machine. Operators are connected by bounded channels, so a slow stage pauses the stages upstream of it, and joins, grouping, sorting, and aggregation spill to disk when their data outgrows memory.

Parallelism is not one number. The engine sizes each of the following on its own, because each is set by a different constraint:

| Quantity | Set by |
|---|---|
| Source splits | how the input is stored |
| Partitions | how the data has to be divided: by key, by order, by state |
| Worker processes | the CPU and memory available |
| Resident model replicas | GPU memory, or the capacity of a model service |
| In-flight calls | budgets and quotas |

So one large input file does not cap downstream parallelism, and a model loaded onto a GPU serves partition after partition instead of being reloaded for each.

Data then moves the cheapest way its position allows. Operators in the same process pass references. Between processes on the same host, large blocks travel through read-only shared memory and are read in place, without being copied or deserialized. Across hosts, workers send data directly to the worker that needs it; nothing is relayed through the driver. The exchange protocol is the engine's own, which is why the base install needs neither Ray nor an external object store: one machine with several processes is a complete deployment, and remote hosts over SSH or a Ray cluster can be added as worker hosts.

Observation follows the same rule. The run journal records what recovery and accounting need, such as progress, commits, and requests consumed; fine-grained timing diagnostics are off by default and, when enabled, are sampled asynchronously and dropped rather than allowed to slow the computation.

### Recovery for long-running, paid computation

A labeling or synthesis job may call models for hours. The classic way for a data engine to recover, recomputing lost work from lineage, fails here twice: calls that were already paid for are paid for again, and a model asked the same question a second time may give a different answer, one that no longer matches what downstream operators have saved.

DemiFlow makes recovery a property of the engine, and pipeline code contains no recovery logic. Before a run starts, its program, plan, and input versions are sealed, so a resumed run is the same run. While it executes, results flow downstream as soon as they are produced; each operator checkpoints its own progress, outputs, and state in the background, at its own boundaries, without pausing the pipeline or waiting for other operators to align. When calls complete out of order, only what has truly completed is recorded. On resume, the engine compares what each operator has confirmed and re-delivers only the gap from saved outputs: confirmed answers are reused, never regenerated.

What is guaranteed is stated per scope:

| Scope | Guarantee |
|---|---|
| Results inside a Dataset, including multi-input graphs such as `join` and `union` | Exactly once: each logical step counts once, and legitimate duplicate rows are preserved |
| Model calls in flight beyond the last checkpoint | At least once: they may be sent again; request budgets carry over and are not reset by recovery |
| External writes | As strong as the target allows: a Lance create, append, or overwrite is verified and never applied twice; when an outcome cannot be confirmed, it is reported as unknown rather than guessed |

A managed run is sealed, started, and resumed from the command line or the Workbench:

```bash
demiflow forge run prepare ./project flows/label.py:run --params configs/label.json --json   # seal; returns RUN_ID and DIGEST
demiflow forge run start   ./project RUN_ID --expected DIGEST --wait
# after a crash or a reboot, continue from where it stopped
demiflow forge run resume  ./project RUN_ID --expected DIGEST --wait
```

### From a data change to evidence

Most data engines are finished when the table is written. A data team still has to answer whether the change behind that table was worth making.

Every write to a [Lance](https://github.com/lancedb/lance) table commits a new version, and every managed run seals the code, configuration, and input versions it used. One flow can be registered with several configurations, such as two thresholds or two prompts, and run on the same pinned inputs; the outputs are separate versions that can be read back and compared sample by sample. Training and evaluation are operators too: a pipeline can fit a model on each variant, select checkpoints, and score a held-out set row by row. When several pipelines are chained into an experiment, changing one node reruns that node and what depends on it, and reuses the rest.

Each change can then be traced end to end: which rule changed, which samples changed because of it, and whether the model got better.

## Forge, the pipeline harness

A coding agent is a capable but unreliable author. It writes quickly; it also calls interfaces that no longer exist, rewrites operators the project already has, and announces success without evidence. Better prompts do not fix this. A harness does: it decides what the agent sees, where it may act, how each change is verified, and what happens when verification fails.

Forge is that harness for data pipelines. It is a set of commands, `demiflow forge`, shared by agents and people and usable from a terminal or CI, and a managed development loop built from them:

```mermaid
flowchart LR
    context["Context<br/>real interfaces · project facts"] --> agent["Coding agent<br/>edits in a sandbox"]
    agent --> checks["Checks<br/>static analysis · plan validation"]
    checks --> tests["Test receipts<br/>bound to the code version"]
    tests --> review["Independent review<br/>read-only"]
    review --> delivery["Delivery<br/>with a receipt"]
    checks -. findings .-> agent
    tests -. findings .-> agent
    review -. findings .-> agent
```

**Ground truth instead of memory.** Every public interface of the SDK is registered with its signature, its documentation, and its semantics: what it reads and writes, whether it touches the network, whether it is lazy or streaming. `forge context` tells an agent what the project already contains, and `forge context --api` returns the real definition of an interface in the installed version. Flows, operators, prompts, configurations, and dependencies each have a fixed place and a single declaration, and operators carry typed fields and a documented example, so the next agent finds and reuses what exists instead of writing it again.

**Sandboxing and plan validation.** The agent works inside boundaries enforced by the operating system, not by instructions: it can write only inside the project, sensitive host paths are hidden, and network access is off unless granted. Operations that cross a boundary are stopped as they happen. Each change is then checked statically, for wiring, parameters, imports, and layout, and its execution plan is resolved in a read-only sandbox exactly as a real run would build it, without reading or writing any data.

**Test receipts.** Whether a pipeline behaves correctly is verified by the project's own tests. The platform records every test run at the test-framework level, however the agent chose to invoke it, and binds the result to the code version it ran on. A turn that changes code is complete only after a full test run on the final version of that code, and skipped tests are reported with their reasons, because a skipped test verifies nothing.

**Independent review.** A separate model session, which can use a different agent or model from the author's, reviews the frozen candidate in a read-only sandbox against the requirements and the review guide. Its findings cite files and lines. The review is static: it runs no code, lists what only a real run can confirm, and the commands it executed are kept with the review so that this can be checked.

Blocking findings from any stage go back to the same agent session, with the specifics, until the change passes or the rework budget is spent, and every delivery carries a receipt of what was checked. Coding agents connect through one adapter layer, so the loop is the same whichever agent does the writing.

**Managed runs and workflows.** Forge also runs what it helped build. A managed run seals the code, configuration, and input versions it starts from, enforces resource limits, and can be cancelled and resumed. A workflow chains flows across projects by referring to the tables and models that upstream nodes actually published, and rerunning it from any node reuses every upstream result that is still valid.

### Workbench

The Workbench is the same project, seen by a person. It opens the directory Forge works on and keeps no second copy of its state.

<p align="center">
  <img src="docs/assets/workbench-demo.gif" alt="DemiFlow Workbench walkthrough: operator graph from real Python, node dataflow and source, sealed run and outputs, versioned tables, Notebook, and data tools" width="100%" />
</p>

The operator graph is built from the real code, and each node shows the fields it reads and writes, its parameters, its source, and anything the checks found. Development sessions stream live, and a person can step in at any point. Every run is sealed with its graph, source, configuration, and data versions, so two runs can be compared directly. Data is explored in native Jupyter notebooks whose kernels run in the project's own environment, with bounded SQL queries and a catalog of versioned tables and media. The server listens on the local machine, requires a token, and is read-only unless running is explicitly enabled.

## How the engine and Forge work together

The engine and the harness are designed for each other. Because every interface is registered, an agent's code can be checked against the SDK it will actually run on. Because operators declare their inputs, outputs, and budgets, a change can be verified statically, and a mistake can cost no more than its budget. Because a plan can be resolved without touching data, every edit has its execution plan validated before anything runs. Because runs are sealed and outputs are versioned, the effect of a change can be reproduced and compared sample by sample.

That is what makes it reasonable to hand the long-term maintenance of a data pipeline to an agent, and to keep people for the judgments that matter.

## What you can build

- **Machine annotation**: a decision model screens cheaply → a thinking model labels to a JSON Schema → an agent verifies against documents.
- **Data synthesis**: search and fetch source material → generate text or images from templates → check quality and deduplicate.
- **Evaluation sets and model comparison**: a pinned table of questions → several models or configurations answer → per-sample scoring and comparison.
- **Multimodal data cleaning**: decode, filter, and embed images and documents, streaming within a memory limit.
- **Data-recipe ablation**: one pipeline registered with several configurations, versioned results, validated by training and evaluation.

## Quick start

### Installation

DemiFlow requires Python 3.10+ and currently supports Linux x86_64 (glibc 2.35+).

```bash
# 1. The Lance build used by DemiFlow
pip install "https://github.com/vincent9299/demiflow/releases/download/v0.3.0/pylance-12.0.0+demiflow.arrowfix1-cp310-abi3-manylinux_2_35_x86_64.whl"
# 2. DemiFlow
git clone https://github.com/vincent9299/demiflow.git
cd demiflow
pip install -e ".[llm]"          # core and LLM clients; other extras are listed in pyproject.toml
```

### A first pipeline

This pipeline needs no model. Run it in an empty directory:

```python
from pathlib import Path

from demiflow import data


def normalize(text: str) -> str:
    """Collapse runs of whitespace in a question."""
    return " ".join(text.split())


def is_selected(row) -> bool:
    """Keep questions whose review score reaches 0.8."""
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

A prompt file defines the model, the prompt, and the schema every reply must satisfy. Any OpenAI-compatible endpoint works; set `MODEL_BASE_URL` and `MODEL_API_KEY` first.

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

### Explore a pipeline in the Workbench

From the repository root, create a small question-selection project and open it:

```bash
pip install -e ".[images]"
demo_dir="$(mktemp -d)/questions"
python examples/forge_workspace/make_demo.py "$demo_dir"
demiflow workbench view "$demo_dir"
```

Open the printed local address and select `flows/questions.py:select`.

### Hand the project to a coding agent

```bash
demiflow forge context --root "$demo_dir"                                      # what the project already contains
demiflow forge context --root "$demo_dir" --api demiflow.data:Dataset.filter   # the installed SDK's real signature
demiflow forge check --root "$demo_dir"                                        # static checks and execution-plan resolution
```

See [Forge and the Workbench](docs/en/forge-cli.md) for the full development loop, from an empty directory to a reviewed delivery.

## Documentation

| Topic | Guide |
|---|---|
| Streaming execution and concurrency | [docs/en/streaming-map.md](docs/en/streaming-map.md) |
| Joins, grouping, and sorting | [docs/en/relational.md](docs/en/relational.md) |
| Writing Lance tables and partial-column merges | [docs/en/lance-write.md](docs/en/lance-write.md) |
| Calling LLMs | [docs/en/llm.md](docs/en/llm.md) |
| Agent operators | [docs/en/agents.md](docs/en/agents.md) |
| Image generation | [docs/en/image_generation.md](docs/en/image_generation.md) |
| Embeddings, indexing, and vector search | [docs/en/vectors.md](docs/en/vectors.md) |
| Web search | [docs/en/web-search.md](docs/en/web-search.md) |
| Fetching content and documents | [docs/en/fetch.md](docs/en/fetch.md) |
| Training and evaluation | [docs/en/dataset-training.md](docs/en/dataset-training.md) |
| Forge and the Workbench | [docs/en/forge-cli.md](docs/en/forge-cli.md) |

## Scope and status

DemiFlow is built for pipelines whose cost and risk are dominated by model calls and multimodal data, and for teams whose pipelines are written with coding agents. It is not a replacement for an analytics engine: for purely relational workloads over structured data, a vectorized query engine will be faster.

The project is under active development and its interfaces may still change. It currently supports Linux x86_64 (glibc 2.35+) and Python 3.10+. Single-host execution is the most exercised configuration; multi-host deployment is available but has not yet been evaluated at scale. No performance numbers are published yet; benchmarks will be released together with the scripts to reproduce them.

## Contributing

Issues and pull requests are welcome. Please read the [repository rules](docs/repository-rules.md) before submitting code.

## License

DemiFlow is licensed under the [Apache License 2.0](LICENSE). The Workbench bundles a few front-end libraries under their own permissive licenses; their notices are kept alongside the files in `demiflow/workbench/web/`.
