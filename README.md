<div align="center">

# DemiFlow

**Reliable AI data pipelines, written by coding agents.**

Collection, labeling, synthesis, training and evaluation in one Dataset API and one project.<br>
Agents write the code, the platform keeps it in bounds, people verify the results.

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](#installation)
[![Status: beta](https://img.shields.io/badge/status-beta-orange)](#project-status)
[![AI-native: Forge](https://img.shields.io/badge/AI--native-Forge-6C47FF)](#1-a-development-system-for-ai-coding-assistants-still-on-track-at-round-thirty)
[![Storage: Lance](https://img.shields.io/badge/storage-Lance-0A7EA4)](https://github.com/lancedb/lance)
[![Backends: Local | Ray](https://img.shields.io/badge/backends-Local%20%7C%20Ray-028CF0)](#3-streaming-scheduling-and-efficient-transfer-under-bounded-resources-memory-stays-bounded-data-keeps-moving)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#license)

**English** · [简体中文](README.zh-CN.md)

</div>

<p align="center">
  <img src="docs/assets/workbench-demo.gif" alt="DemiFlow Workbench walkthrough: operator DAG from real Python, node dataflow & source inspection, sealed run & outputs, versioned Data tables, Notebook, and semantic data tools" width="100%" />
  <br />
  <sub>The Workbench, recorded live on <a href="examples/forge_workspace/README.md"><code>examples/forge_workspace</code></a>: operator graph from real code → node dataflow and source → sealed run and versioned outputs → project Notebook and <code>data_tools</code>.</sub>
</p>

> The new execution engine is being merged into main, and this README describes it. For the previous API, see the [README at main-20261206-1](https://github.com/vincent9299/demiflow/blob/main-20261206-1/README.md) and the [migration table](#migrating-from-the-previous-api) below.

## Why DemiFlow

More and more pipelines for training and evaluation data are written by AI coding assistants. The first version is not the hard part. What comes after is:

- **Assistants have to maintain pipelines for the long run.** After thirty rounds and several assistants, they still need the real interfaces and the existing implementations. In the 2025 ELT-Bench benchmark, the best agent and model combination building ELT pipelines from scratch produced only [3.9% of the data models correctly](https://arxiv.org/abs/2504.04808).
- **Model calls are expensive and nondeterministic.** They are billed per request and limited by quotas; recomputing after an interruption pays again, and a model asked again may no longer agree with the results already saved.
- **Resources get out of hand easily.** Images and documents grow after decoding, slow consumers pile up memory, and scaling out multiplies external requests.

DemiFlow builds the answers into the platform:

- **Agents find the real interfaces, and every change gets verified.** `forge context --api` returns the signature and semantics of the installed version; every round of changes goes through checks, an independent review and test receipts bound to the code version.
- **Model calls are first-class.** The engine owns budgets, failure columns and prompt versions: failed rows stay with their reason, an exceeded budget is a clear error, and nothing is swallowed silently.
- **No recomputation, no repeat payments.** Checkpoints are saved asynchronously in the background; recovery fills only the gap and reuses confirmed results. After five consecutive interruptions of one run, the output matched an uninterrupted run exactly.
- **Scaling out never multiplies a quota.** External requests are counted globally per account, egress IP and target service; adding workers or machines does not duplicate a quota.
- **Bounded memory, fast data movement.** Admission comes before execution and limits trigger backpressure; across processes on one machine, data is read in place from read-only shared memory, and across machines it moves in blocks directly, never through the driver.
- **From samples to conclusions.** Compare data recipes, train, and score every holdout sample in the same pipeline; every run seals its source, configuration and data versions.

## How it works

```mermaid
flowchart LR
    A["Coding agent"] -->|look up APIs · edit code| F["Forge<br/>checks · review · test receipts"]
    H["People"] -->|graphs · samples · run comparisons| W["Workbench"]
    F --> P["Project<br/>flows · operators · prompts · configs"]
    W --> P
    P --> E["Execution engine<br/>admission · backpressure · exchange · checkpoints"]
    E --> M["Models and external services<br/>quotas by real owner"]
    E --> T["Versioned tables<br/>Lance"]
```

Agents and people open the same project directory. Agents look up interfaces and write code through Forge, and their changes are checked and reviewed; people inspect operator graphs, samples and run records in the Workbench. The execution engine runs the pipelines and owns resources, quotas, data exchange and recovery.

## How DemiFlow differs from general-purpose data engines

| | General-purpose data engines usually | DemiFlow |
|---|---|---|
| **Model calls** | Called as user functions; budgets and recovery are left to the user | Operators the engine understands: budgets, failure columns, prompt versions, and recovery that knows which calls were confirmed |
| **Recovery after interruption** | Mostly recompute from the start or from lineage; resumable checkpoints usually cover only some operators | Fills only the gap, including graphs with several inputs such as `join` and `union`; confirmed results are neither recomputed nor resent |
| **External quotas** | Concurrency is set per operator or worker, so total requests grow with scale | Counted globally per account, egress IP and target service, never multiplied by scaling out |
| **Who writes the pipelines** | Engineers who know the framework | Coding agents write, Forge keeps them in bounds, people verify |
| **After the data is written** | The job is done | Training, evaluation and recipe comparison continue in the same pipeline |

## What it is for

- **Machine labeling:** a decision model filters cheaply → a reasoning model labels against a JSON Schema → an agent checks against documents.
- **Data synthesis:** search and fetch material → generate text or images from templates → quality checks and deduplication.
- **Evaluation sets and model comparison:** a fixed-version question table → several models or configurations answer → per-sample scoring and comparison.
- **Multimodal data cleaning:** decode, filter and embed images and documents as a stream, within a memory limit.
- **Recipe ablations:** register several configurations of one pipeline, keep every result as a version, then confirm the effect with training and evaluation.

## 1. A development system for AI coding assistants: still on track at round thirty

### 1.1 One explicit, queryable API

Every step is declared with the same Dataset API: joins, model calls, agents, vector search, web search, content fetching, training and writing. Which column a step reads, where its result goes, where failures go and how many requests it may send are all stated at the call site.

```python
from demiflow.lance import LanceWriteSpec

labeled = (
    questions
    .map_prompt(
        "classify", config="prompts.yaml",          # versioned prompt and reply format
        inputs={"text": "question"}, output="label",
        error_output="label_error",                 # failed rows stay, with their reason
        concurrency=8, max_requests=1_000,          # concurrency and request budget are hard limits
    )
    .join(reviews, on="case_id", how="left")
    .write(LanceWriteSpec(out_uri, mode="create"), mode="create")   # a write is a declaration; nothing runs yet
)
result = labeled.run()                              # runs here and returns the run identity and write receipts
```

- **Learn one, know them all.** `inputs`, `output`, `error_output`, `concurrency` and `max_requests` mean the same on model, agent, vector, search and fetch operators.
- **Behaviour is stated in the open.** The platform never retries, truncates input or switches models silently. Transforms, aggregations and writes are declarations; actions such as `run()`, `take_all()` and `iter_rows()` execute the pipeline. A write only adds compatible new fields and never drops columns or changes types implicitly.
- **A queryable interface.** Every public interface is registered with its signature, description and semantics: what data it reads and writes, whether it uses the network, whether it is lazy or streaming. Assistants query the installed version, not what their training data remembers.

### 1.2 Forge: engineering tools that keep assistants on track

Forge is a set of command-line tools shared by people and assistants, usable on its own in a terminal or in CI.

| What the assistant needs to know | What Forge provides |
|---|---|
| What does the project already have? | `forge context`: registered entry points, configurations, directories and coding rules |
| What does the SDK really provide? | `forge context --api <symbol>`: the real signature, description and semantics of the installed version |
| What has changed in the platform? | `forge context --topic changes`: platform changes that affect how projects are developed, visible to every assistant that takes over a project |
| Where does new code go? | `forge add`: flows, operators, prompts and configurations each have a fixed place |
| Is the change right? | `forge check`: a static check of wiring, parameters and directories that does not run business code, then one execution-plan resolution in a read-only sandbox that reads and writes no data |
| What was missed? | `forge review`: a separate model session reviews the change read-only, with findings tied to files and lines |
| How does a round finish? | `forge develop`: the assistant changes the project inside a restricted sandbox, and check and review findings go back to it for rework |

Checks guarantee valid wiring and a plan that resolves; the project's own tests verify behaviour. In Workbench development sessions, the platform records a receipt for every test run at the pytest layer and binds it to the code version of that moment: a round that changed code is complete only when a full test run follows the last change.

### 1.3 Operators that document themselves

Each operator declares its fields with types, and its docstring states the business meaning, the parameters and one minimal input/output example:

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

This docstring has three readers: the next assistant uses it to find and reuse the operator; `forge check` verifies that it is complete; the Workbench shows it on the operator's node in the graph.

### 1.4 The Workbench: an interface for people to verify

The Workbench (the recording at the top) is a browser interface that opens the same project directory as Forge; there is no second copy of state.

- **The operator graph comes from real code.** Open a node to see the fields it reads and writes, its actual parameters, its source and any problems the check found.
- **Runs and tracking.** Choose a configuration, check, submit and follow the logs; cancel, or resume from an interruption, when needed. Every run seals the graph, source, configuration, input versions and output versions of that moment, so two runs can be compared directly.
- **Data.** Browse tables by version, sample them and look at images; use the built-in Notebook, whose kernel runs inside the project's sandbox and permissions; keep recurring viewing, quality-check and labeling code as the project's `data_tools/`.
- **Development assistant.** Ask a coding assistant to change the project in conversation. After every round of changes, the platform runs the Forge check and an independent review, and checks the test receipts.
- **Safe defaults.** The service listens on the local machine only and requires a token. It is read-only by default; runs must be enabled both when a project is registered and when the service starts.

## 2. First-class AI capabilities: the engine owns budgets, failures and versions

In DemiFlow, model calls, agents, search and fetching are operators the engine understands, not opaque functions wrapped in `map`. The engine can therefore rate-limit them, count them, record their failures and, during recovery, tell which calls were already confirmed.

### 2.1 AI operators

| Category | Interface | Purpose |
|---|---|---|
| **LLM · decision model (System 1)** | `map_prompt` with a model declared as `transport: systemone` | Ask yes/no questions about text or images and get probabilities from 0 to 1; one request can carry several questions. Suited to large-scale filtering and scoring |
| **LLM · reasoning model (System 2)** | `map_prompt` | Versioned prompts; replies validated against a JSON Schema and retried when invalid; remote endpoints and managed local models, with per-row routing to different models; image generation and editing |
| **Agent** | `map_agent` | Multi-turn model and tool use within one row: read documents, query vectors, call the project's own functions; turns, calls and context all have budgets |
| **Vectors** | `map_embeddings` · `map_search_vectors` | Encode text, images and document chunks; return nearest candidates with distances and sources |
| **Keyed lookup** | `map_lookup` | Add existing information by key, keeping the row and attaching bounded matches; misses and failures are recorded separately |
| **Search** | `map_search_web` | Discover web and image links, snippets and sources from more than twenty built-in sources, plus your own; it discovers and does not download bodies |
| **Fetching** | `map_fetch` | Fetch content by URL or content reference; returns a content reference by default and reads bounded bytes on request; verifies size and digest |
| **Shared quotas** | `admit_rows` (advanced) | Decide whether to admit a row under deduplication rules and a total quota; the quota is shared globally, not copied per worker |
| **Training and evaluation** | `fit` → `select` → `map_batches` | Declare training on fixed data versions, select checkpoints, predict on a holdout set with the selected models and score each sample |

Every labeling or generation step carries a prompt version, reply-format validation, a request budget and a failure column. For any batch of machine labels or synthetic data you can find out afterwards which prompt version and which model produced it, which rows failed and why.

Search → fetch → process → write is an ordinary pipeline: the runtime handles queuing, backpressure and any necessary durable hand-off, so the project does not orchestrate task queues itself.

### 2.2 Recipe ablations, training and evaluation in one loop

A general data engine stops once the table is written. Teams that build data also need to know what a single change, isolated from the rest, actually did.

- **Change one thing.** Register several configurations for the same pipeline (for example thresholds 0.80 and 0.90); everything else is the same code and the same fixed input version.
- **Keep both results.** Every run writes its own [Lance](https://github.com/lancedb/lance) table version, so runs never overwrite each other, and each run seals its source, configuration and input versions. `demiflow workbench run compare` compares the records of two runs.
- **Compare sample by sample.** Read both results back by version and see which samples were kept, which were dropped and whose labels changed.
- **Then verify the effect.** Train on each dataset, predict on the same holdout set and score each sample.
- **Redo only what changed.** In an experiment built from several pipelines, rerun from the node that changed; eligible upstream results are reused.

| Question | How DemiFlow answers it |
|---|---|
| Which rule changed? | Pipelines are plain Python with fixed places for operators, prompts and parameters, and every run seals its source and configuration |
| Which samples changed because of it? | Each run has its own table version, so results can be compared row by row |
| Is it worth keeping? | Train, select checkpoints and score each holdout sample in the same pipeline to get a controlled comparison |

## 3. Streaming scheduling and efficient transfer under bounded resources: memory stays bounded, data keeps moving

DemiFlow treats resource management as the engine's job: admit before executing, and at a limit either wait or fail clearly instead of exhausting the machine.

- **Admission before execution.** Concurrency, buffers, batch sizes, memory and temporary disk all have explicit limits, checked before execution starts. The execution mode, instance limit and resource budget are declared once in an `ExecutionConfig` before the job starts, and the job's total budget is not multiplied by the number of instances.
- **Streaming with backpressure.** Operators are connected by bounded channels; when a consumer slows down, its producers pause. Joins, grouping, sorting and aggregation spill to disk when the data exceeds memory.
- **Scheduling quantities counted separately.** Source splits, logical partitions, schedulable units of work, actual worker processes, resident model copies and in-flight calls are each counted on their own: one split does not lock in downstream parallelism, and native prompt and embedding model instances can process several units of work in a row instead of being initialized again for every partition.
- **Data exchange chosen by actual location.** The engine's own protocol describes, delivers, backpressures and releases data blocks, independent of Ray's object store:

  | Where producer and consumer are | How data moves |
  |---|---|
  | Same process, can hand over directly | The reference is passed on; no serialization, no copy |
  | Same process, must advance independently | A bounded in-memory channel that limits both entry count and data size |
  | Same machine, different processes, large blocks | Read-only shared memory; the consumer reads arrays and columns in place. Attempted from 1 MiB by default, configurable |
  | Same machine, different processes, small messages | Reused socket connections with bounded send and receive buffers |
  | Different machines | Reused connections carry blocks grouped by receiver directly; data is never relayed through the driver |

- **Operator concurrency and external request quotas managed apart.** Operator concurrency is set on the operator with `concurrency` and `node_concurrency`, and several operators can share a limit through `concurrency_group`. External request quotas are declared in the `ExecutionConfig` by their real owner, which can be an account, an egress IP, a target service, a service replica or a replica pool, and operators refer to them with `request_policy`. Adding workers or machines does not duplicate a quota, and every retry and redirect counts.
- **Observation that does not slow the run.** Run records keep only what recovery needs. Fine-grained timing diagnostics are off by default; when enabled they are sampled and collected asynchronously, and a full buffer drops samples instead of blocking computation.
- **Lighter deployment.** The base installation includes neither Ray nor DataFusion, and multi-process execution on one machine runs directly. Multi-machine runs can manage remote hosts directly over SSH, or use Ray Core as the worker host.

Performance tuning and multi-machine validation are in progress; benchmark figures will be published once they are calibrated.

## 4. Fault tolerance and resume for long LLM jobs: no recomputation, no repeat payments

A synthesis or labeling pipeline may call models for hours. Lineage-based recovery has two problems here: calls that were already paid for are paid for again, and a model asked again may answer differently, so its result no longer matches downstream state that was already saved. DemiFlow makes recovery a capability of the engine itself.

```python
from demiflow import data
from demiflow.execution import RunContext
from demiflow.lance import LanceWriteSpec


def summarize():                                   # the pipeline is declared inside the run context
    return (
        data.read_lance(news_uri, version=3)
        .map_prompt("summarize", config="prompts.yaml",
                    inputs={"text": "body"}, output="summary",
                    error_output="summary_error", max_requests=5_000)
        .write(LanceWriteSpec(out_uri, mode="create"), mode="create")
    )


with RunContext.start("runs/newsletter") as run:
    run_ref = run.ref                              # keep this: RunRef(directory, run_id)
    summarize().run()

# After the process was killed, resume in a new process with the original run_ref:
with RunContext.resume(run_ref):
    summarize().run()
```

- **Sealed before execution.** Source, plan and data source versions are fixed, so it is always possible to say what a run used, and resuming verifies that they have not changed.
- **Checkpoints do not block computation.** An operator hands valid output downstream immediately; checkpoints save input progress, output and internal state at the same processing boundary in the background, without requiring all operators to align at once.
- **Only truly completed ranges are recorded.** When work completes out of order, only what actually finished counts: if item 82 is done and item 81 is not, progress is not recorded as complete through 82.
- **Only the gap is redelivered.** If the upstream operator saved through item 100 and the downstream one through item 80, recovery hands items 81–100 downstream. Items 1–80 are not recomputed, and new model answers are never spliced into downstream state that was already saved.

| Scope | Recovery guarantee |
|---|---|
| Results inside a Dataset, including graphs with several inputs such as `join` and `union` | Exactly-once: each logical piece of processing counts once; duplicate rows that are legitimate in the business data are kept |
| Model calls in flight outside a checkpoint | At-least-once: they may be called again and paid for again; request budgets accumulate across recovery and are not reset by it |
| External writes | As strong as the target allows: when the original commit can be verified (for example Lance create, append and overwrite), recovery does not write twice; when it cannot be determined whether a write took effect, the outcome is reported as unknown rather than as success or failure |

The new engine has passed interruption-recovery tests: after five consecutive interruptions of one run, the recovered output matched an uninterrupted run exactly, including order and legitimate duplicate rows; cold-start recovery and recovery on a Ray host have also been verified.

## Installation

Python 3.10 or later is required. This release supports **Linux x86_64 (glibc 2.35 or later)**.

```bash
# 1. Lance with two upstream Arrow fixes (see the note below)
pip install "https://github.com/vincent9299/demiflow/releases/download/v0.3.0/pylance-12.0.0+demiflow.arrowfix1-cp310-abi3-manylinux_2_35_x86_64.whl"
# 2. DemiFlow
git clone https://github.com/vincent9299/demiflow.git
cd demiflow
pip install -e ".[llm]"          # core + LLM clients
# Optional extras: ray, embeddings, search, fetch, images, pdf, notebook, workbench-sql and more; see pyproject.toml
```

> **Why a separate Lance build?** Official `pylance` up to 14.0.3 crashes when writing sliced or nullable nested structs. The wheel above is Lance 12.0.0 plus two fixes already merged into Apache Arrow upstream ([#10835](https://github.com/apache/arrow-rs/pull/10835), [#10709](https://github.com/apache/arrow-rs/pull/10709)). Patches and build steps are in [patches/lance-12.0.0](patches/lance-12.0.0/README.md).

## Quick start

### Change one score and keep both versions

Run this in an empty directory. Suppose a human review changes the score of `c02` from 0.7 to 0.9: commit only that column, then read the same question back at the version of each write.

```python
from pathlib import Path
from demiflow import data
from demiflow.lance import LanceWriteSpec


def committed_version(result):
    (receipt,) = result.write_receipts.values()       # one write in this run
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

The write receipt returned by `run()` carries the committed version; `expected_version` keeps this update from overwriting a change someone else has just committed; `take_all` requires row and byte limits and fails rather than truncating when they are exceeded. Put the version numbers into your experiment report and the data of that moment stays readable later. See [Writing Lance tables](docs/en/lance-write.md).

### Look at a real pipeline in the browser

Run this from the repository root. It creates a standalone question-selection project with sample tables, then starts the Workbench:

```bash
pip install -e ".[images]"
demo_dir="$(mktemp -d)/questions"
python examples/forge_workspace/make_demo.py "$demo_dir"
demiflow workbench view "$demo_dir"
```

Open the local address printed in the terminal, go to the pipeline list and choose `flows/questions.py:select`. This is the operator graph the Workbench generates from that Python code:

```mermaid
flowchart LR
    C["Read questions<br/>candidates · fixed version"] --> N["normalize_question<br/>normalize the text"]
    S["Read scores<br/>scores · fixed version"] --> J
    N --> J["join<br/>on case_id"]
    J --> T["above_threshold<br/>minimum = 0.80 or 0.90"]
    T --> K["keep_selected<br/>keep passing rows"]
    K --> W["Write result table<br/>new version"]
```

The example compares thresholds 0.80 and 0.90 on the same input: the first keeps `c01` and `c02`, the second keeps only `c01`. Open the two output versions to see which question was dropped and what its score was. See the [example project](examples/forge_workspace/README.md).

### Let a coding assistant take over the same project

```bash
demiflow forge context --root "$demo_dir"                                      # project overview: entry points, configurations, directories
demiflow forge context --root "$demo_dir" --api demiflow.data:Dataset.filter   # the real signature and semantics of one interface
```

These two outputs are what an assistant reads first when it takes over a project: what the project already has, and what the SDK really provides. After a change, run `demiflow forge check`; with a review model configured, `demiflow forge review` starts a separate read-only session that reviews the change. The whole flow, starting from an empty directory, is in [Forge and the Workbench](docs/en/forge-cli.md).

## More examples

### Train and evaluate in one pipeline

```python
fitted = train.fit(recipe=recipe, monitors={"validation": validation})   # declares training, returns a FitRef
scores = (
    holdout.map_batches(fitted.select(steps=[400, 800]))                   # predict with two checkpoints
    .map(score_sample)
    .write(LanceWriteSpec(scores_uri, mode="create"), mode="create")
)
scores.run()                                                               # training is submitted with the downstream action
```

The training recipe (trainer, predictor, save steps) and the scoring rule come from the project. Training is sealed as part of the pipeline, and the identity of the selected model and its training dependency are kept all the way to the scores. See [Training and evaluation](docs/en/dataset-training.md).

### Connect several pipelines

A generation project publishes a table; an evaluation project runs the same scoring pipeline with two configurations; the results are compared sample by sample:

```mermaid
flowchart LR
    G["Generation project · generate samples"] -->|question table, fixed version| A["Evaluation project · baseline scoring"]
    G -->|same version| B["Evaluation project · candidate scoring"]
    A --> C["Per-sample comparison"]
    B --> C
```

The project declares this graph in `workflows/*.json` and uses `$from` to reference the tables or model artifacts that an upstream project actually published. To redo only the candidate scoring:

```bash
demiflow forge workflow resume --root ./my_project RUN_ID --from-node eval_candidate
```

This reruns the node and everything downstream of it; other eligible successful results are reused.

### A complete, reproducible controlled experiment

The repository's multimodal controlled experiment asks: **for the same question, does the model do better when it has a reference image?** It reads concepts, images and their links from three fixed-version tables, generates answers with and without the image from the same question text, and has two scorers read the same answer image. Resuming from the original run yields the same data, with no extra model requests and no new table versions. The example uses a local service that returns preset replies and needs no API keys; it verifies pipeline behaviour, and judging model quality requires real models.

[Pipeline source](examples/refgen_reference_case/flows/reference.py) · [How to run it](examples/refgen_reference_case/README.md) · [Recovery test](tests/test_refgen_reference_case.py)

## Capabilities at a glance

| Area | Interfaces |
|---|---|
| **Reading** | `from_items` `from_arrow` `from_numpy` `from_pandas` `from_iter` `range` `read_lance` `read_parquet` `read_json` `read_csv` `read_text` `read_records` `read_binary_files` `read_images` `read_sql` `read_datasource` |
| **Row transforms** | `map` `flat_map` `filter` `select_columns` `drop_columns` `rename_columns` `random_sample` |
| **AI, search and fetching** | `map_prompt` `map_agent` `map_embeddings` `map_search_vectors` `map_search_web` `map_fetch` `map_lookup` |
| **Batches and keys** | `map_batches` `join` `exclude_keys` `reduce_by_key` `group_batches` `deduplicate` `admit_rows` |
| **Global and partitioning** | `union` `sort` `limit` `aggregate` `count` `sum` `min` `max` `mean` `std` `repartition` `random_shuffle` `randomize_block_order` |
| **Writing** | `write(target, mode=...)`: Lance (create / append / overwrite / keyed merge), file targets, custom Datasinks |
| **Execution and consumption** | `run` `take` `take_all` `iter_rows` `iter_batches` `materialize` `schema` |
| **Training** | `fit` → `select` → `map` / `map_batches` |
| **Run management** | `RunContext.start` / `RunContext.resume` · `RunContext.report()` · `ExecutionConfig` |
| **Forge** | `demiflow forge init` · `context` · `add` · `check` · `review` · `develop` · `workflow` |
| **Workbench** | `demiflow workbench console` · `view` · `run` · `table` |

### Migrating from the previous API

| Previous API | New form |
|---|---|
| `map_async`, `map_cached`, `batch_map` | `map` or `map_batches`; whether work is synchronous or asynchronous follows from the function, and caching is an execution setting |
| `map_prompt_async` | `map_prompt` |
| `agentmap_async` | `map_agent` |
| `fetch`, `read_object` | `map_fetch` |
| `search_web`, `search_vectors` / `vector_search_lance`, `lookup_lance` | `map_search_web`, `map_search_vectors`, `map_lookup` |
| `write_lance`, `write_parquet` and other writers that ran immediately | A `write(target, mode=...)` declaration, executed by an action such as `run()` |
| `count`, `aggregate`, `sum` and similar that returned values immediately | Declarations that return a Dataset and can be computed further or written |
| `checkpoints.select(...).predict(...)` | `map_batches(fitted.select(steps=...))`; when the predictor declares one-to-one output, a single checkpoint also works with `map` |
| `enqueue`, `read_queue`, `ack_queue` | Removed; search → fetch → process → write is an ordinary pipeline |
| `decode_document`, `read_documents`, `encode_image` | No longer Dataset methods; call the corresponding tool functions inside `map` |

## Documentation

| Topic | Guide |
|---|---|
| Streaming execution and concurrency | [docs/en/streaming-map.md](docs/en/streaming-map.md) |
| Joins, grouping and sorting | [docs/en/relational.md](docs/en/relational.md) |
| Writing Lance tables and partial-column merge | [docs/en/lance-write.md](docs/en/lance-write.md) |
| Calling LLMs | [docs/en/llm.md](docs/en/llm.md) |
| Agent operators | [docs/en/agents.md](docs/en/agents.md) |
| Image generation | [docs/en/image_generation.md](docs/en/image_generation.md) |
| Embeddings, vector index and vector search | [docs/en/vectors.md](docs/en/vectors.md) |
| Web search | [docs/en/web-search.md](docs/en/web-search.md) |
| Content fetching and documents | [docs/en/fetch.md](docs/en/fetch.md) |
| Training and evaluation | [docs/en/dataset-training.md](docs/en/dataset-training.md) |
| Forge and the Workbench | [docs/en/forge-cli.md](docs/en/forge-cli.md) |
| Platform and engine architecture (in Chinese) | [DemiFlow architecture specification](docs/demiflow-architecture.md) |

> Every guide has a Chinese version under [docs/](docs/) with the same file name.

## Project status

DemiFlow is in beta.

| Scope | Status |
|---|---|
| New execution engine: scheduling and data exchange, request quotas, asynchronous checkpoints, the converged API | Being merged into main; functionality and interruption recovery verified, performance tuning in progress |
| Forge, the Workbench and the development assistant (including test receipts and independent review) | Available |
| Multi-process on one machine, single-machine Ray | Validated |
| Multiple physical machines (over SSH or Ray) | Not yet validated |
| Paid third-party training services | Not yet validated |
| Public interfaces: `demiflow.data`, prompt packs, `RunContext`, the `demiflow` command line | As described here and reported by `forge context --api` |
| Internal modules under `demiflow.execution` and `demiflow.planning` | May change at any time |

## Contributing

Issues and pull requests are welcome. Before you submit code, please read:

- [Repository rules](docs/repository-rules.md): branches, review gates and release flow (in Chinese);
- [Bounded-resource rules](AGENTS.md): every change must respect the limits on memory, batch size and spilling;
- [DemiFlow architecture specification](docs/demiflow-architecture.md): platform boundaries and engine module responsibilities (in Chinese).

## License

DemiFlow is licensed under the [Apache License 2.0](LICENSE). The Workbench bundles a few front-end libraries under their own permissive licenses; their notices sit next to the corresponding files in `demiflow/workbench/web/`.
