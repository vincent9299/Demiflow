# Forge and the Workbench

When you use a separate Python environment or controlled source packages, see [Project dependencies](../forge-project-dependencies.md) (Chinese).

- **Forge** is the command-line tool: inside a project directory it creates standard files, answers questions about the current SDK, runs static checks and registers runnable entries. People and coding agents use the same commands.
- **The Workbench** is the browser interface: it opens the same project directory, shows the graph of a Flow, tables and run records, and runs Flows when authorized.

Both read the same project declaration, `workspace.json`; there is no second copy of the state.

## Quick start: from an empty directory to a registered Flow

```bash
demiflow forge init --root ./experiment
demiflow forge add flow counts --root ./experiment
demiflow forge add operator is_even --root ./experiment
```

`init` writes the project declaration and a snapshot of the SDK; `add` creates standard files with placeholder content. Then fill in the business logic:

```python
# operators/is_even.py
def is_even(row):
    return row["value"] % 2 == 0


__demiflow_operators__ = ["is_even"]
```

```python
# flows/counts.py
import pyarrow as pa
from demiflow import data

from operators.is_even import is_even


def run(*, output: str, limit: int = 10):
    """Keep even values and write them to a Lance table."""
    rows = data.from_items([{"value": value} for value in range(limit)])
    rows.filter(is_even).write_lance(output, mode="create",
                                     schema=pa.schema([("value", pa.int64())])).run()
```

The parameters of a Flow live in a configuration file:

```json
// configs/counts.json
{"output": "/abs/path/experiment/data/evens.lance", "limit": 10}
```

Check, and register once it passes:

```bash
demiflow forge check --root ./experiment --entry flows/counts.py:run --params configs/counts.json
demiflow forge add flow --root ./experiment --register --entry flows/counts.py:run --params configs/counts.json
```

After a successful registration the entry appears in the pipeline list of the Workbench.

## Project directory

| Path | Content |
|---|---|
| `workspace.json` | Project declaration: identity, registered entries and configurations, data locations |
| `flows/` | Flows: entry functions that wire operators together with the Dataset API |
| `operators/` | Operators: plain functions or classes |
| `prompts/` | Prompt definitions |
| `configs/` | Flow parameters and business configuration |
| `data_tools/`, `notebooks/` | Data tools and notebooks of the Workbench data page; Forge exempts them from the directory check, and Flow and operator code may not import their code |
| `data/` | Tables and run outputs |
| `logs/` | Run logs |

Directories are created when needed. Initialize a directory that already has code with `demiflow forge init --root DIR --existing`; existing files are kept.

## Forge commands

| Command | What it does |
|---|---|
| `forge init --root DIR` | Creates the project declaration, the SDK snapshot and `pyproject.toml` (its pytest configuration roots tests at the project) |
| `forge context --root DIR` | Shows coding rules, SDK signatures and facts about this project |
| `forge context --root DIR --api demiflow.data:Dataset.filter` | Looks up the signature and origin of one interface |
| `forge context --root DIR --topic prompt` | Shows the rules of one topic |
| `forge context --root DIR --topic changes` | Shows the platform changes that affect how projects are developed; `--topic skill` shows the full Forge skill |
| `forge add flow NAME --root DIR` | Creates a Flow file |
| `forge add operator NAME --root DIR` | Creates an operator; `--actor` creates a stateful one |
| `forge add prompt NAME --root DIR --from FILE` | Creates a prompt definition; `-` as `FILE` reads standard input |
| `forge check --root DIR [--entry F:FN] [--params configs/X.json]` | Static check; does not run business code |
| `forge add flow --root DIR --register --entry F:FN [--params ...]` | Registers an entry that passed the check |
| `forge review --root DIR --entry F:FN --goal "..."` | Starts an independent, read-only review |

`context`, `check` and `review` support `--json` and then print one JSON document.

Exit codes:

| Code | `check`, `add` and others | `review` |
|---|---|---|
| 0 | Done, or the check is explicitly not applicable | Review completed without problems that affect delivery |
| 1 | A known violation or content conflict | Problems that affect delivery were found |
| 2 | Invocation error | Invalid invocation |
| 3 | Insufficient evidence, uncovered scope or exhausted budget | The review did not complete |

### What a check tells you

`forge check` first reads sources and declarations and verifies them statically: the entry exists, the parameters are complete, the SDK interfaces used are supported, the directory layout follows the convention, and none of the known mistakes listed under DF-08 in the development guide appears (a `data/` prefix check on a table `uri`, code that reads a parameter file, data paths built from `__file__` or the current directory). This step neither imports nor runs your business code.

When the static checks pass, it resolves the execution plan the way a run and the Workbench's "resolve execution plan" do: each registered entry's parameter file is bound into the arguments `run()` receives (output tables become absolute paths and so on; see DF-08 in the development guide), and `run()` executes once in a read-only sandbox under the project's own Python. Nothing is read or written; a failure is reported as DF-08 with the same message the Workbench shows. With `--path` only the static checks run.

A passed check therefore says the wiring is compliant and the plan resolves, not that the business result is right. Business behaviour is verified by the project's own tests; record the two kinds of results separately. When a test calls a Flow, take its arguments from `demiflow.forge.testing.bind`, which returns what the platform passes to `run()` (DF-08; only project tests may import it).

- To check only what a change affects: `--path RELATIVE_PATH`, repeatable.
- A Flow with parameters needs `--params`; check and registration must use the same configuration.

### Independent review

`forge review` has another model session review the current change read-only: whether business choices sit in the right place and whether the delivery evidence is sufficient.

```bash
demiflow forge review --root ./experiment --entry flows/counts.py:run --goal "Count the records that pass the filter"
```

- Before running it, point the environment variable `DEMIFLOW_FORGE_REVIEW_CONFIG` at the configuration file (JSON) of the review model.
- By default it reviews the project's actual changes relative to HEAD; `--base REF` names a baseline to compare with.
- `--evidence RELATIVE_PATH` attaches test or small-sample results, repeatable.
- The default time limit is 180 seconds; adjust it with `--timeout`.

## Opening a project in the Workbench

The Workbench manages several projects through one registry file:

```bash
# Create a project, or register an existing one (absolute paths on the server)
demiflow workbench console --registry /abs/console.json create /abs/new-project --name my-project
demiflow workbench console --registry /abs/console.json add /abs/experiment
demiflow workbench console --registry /abs/console.json list

# Start the interface
demiflow workbench console --registry /abs/console.json serve --port 59865
```

- The service listens on the loopback address only. When you reach the server through SSH, forward the port: `ssh -N -L 59865:127.0.0.1:59865 user@server`, then open the address printed by the command in your local browser.
- Registration records only the directory and the permission ceiling; it neither copies nor changes your code and data. `remove` only cancels the registration; the directory and its history stay.
- **Running is off by default.** To run from the interface, register with `--allow-runs` and start the service with `--enable-runs`; both are required. Every run is still checked on its own.
- One registry file holds at most 128 projects.

In the interface every project has views for an overview, tables, Flows and checks, and run records. The Flow view shows the wiring graph, the fields and parameters of every node, diagnostic locations and the source.

## Tables

Attach a pinned version of a Lance table to a project and then browse and sample it by name:

```bash
demiflow workbench location ./experiment corpus /abs/read-only-root
demiflow workbench table attach ./experiment candidates --location-id corpus \
    --uri candidates.lance --version 3 \
    --dataset-id questions --schema-name questions --schema-version 1
demiflow workbench table list ./experiment --json
demiflow workbench table sample ./experiment candidates --column case_id --column question --limit 20 --json
```

- A table name is only an alias; the real identity is the location, the table address and the pinned version. Later reads do not follow new versions automatically.
- External locations are read-only by default; add `--writable` when declaring a location that has to be written.

## Running from the command line

A registered entry can also run without the interface, in two steps: prepare (which pins source, configuration and data versions), then start.

```bash
demiflow workbench run prepare ./experiment flows/counts.py:run --params configs/counts.json --json
demiflow workbench run start ./experiment RUN_ID --expected DIGEST --wait
demiflow workbench run show ./experiment RUN_ID
```

`RUN_ID` and `DIGEST` come from the output of `prepare`. Other subcommands: `list`, `logs`, `cancel`, `resume`.

Managed runs put extra requirements on a Flow; when they are not met, `prepare` refuses and says why. For example, the target, write mode and version condition must match the authorized output. The example creates a new table with an explicit schema; overwriting requires overwrite permission and a fixed expected_version. The project must lie inside the allowed run partition.

## Running workflows

A multi-pipeline workflow declared in `workflows/*.json` runs with Forge alone; the Workbench is not needed. A workflow names another project by its path: an absolute path, or a path relative to this project's root.

```bash
demiflow forge workflow validate --root ./my_project --path workflows/eval.json
demiflow forge workflow run --root ./my_project --path workflows/eval.json --inputs '{"scale": 2}'
demiflow forge workflow status --root ./my_project WF_RUN_ID
demiflow forge workflow resume --root ./my_project WF_RUN_ID --from-node eval_candidate
```

`validate` resolves every project path and reports whether the workflow can run. Other subcommands: `list`, `runs`, `logs`, `cancel`, `reconcile`; the `workflow.*` operations an Agent may call are listed by `demiflow forge workflow tools`. When a project declares dependencies, give its Python with `--python ALIAS=PATH` (`self=...` for this project). Run records live in this project's `.forge/workflow-runs/`, and the Workbench workflow page reads and writes the same records; the Workbench admits only registered projects with run permission.

## Limits to be aware of

- Forge's check and registration are not a sandbox: code executed directly with Python, bypassing Forge, is not constrained by them.
- A check report is not permission to run; before a run the platform verifies again that source, configuration and data versions still match what was checked.
- The Workbench is a single-machine service for local access or access through SSH forwarding, not a multi-tenant public service.

## Restricted standalone development

`demiflow forge develop --root PROJECT --state-dir STATE --python PYTHON --goal TASK` starts the native author in the Forge development sandbox by default. STATE is a private turn directory outside the project; resuming uses the same directory and configuration. Ordinary external reference directories are read with the host account's read permissions, and the sandbox protects private locations. To narrow the scope, repeat `--read-root DIR`: the author may then read the project, these directories and registered read-only locations. The same read scope applies to verifying and fetching declared external packages.

When the work needs model inference, the host supplies a fixed model and credential source through `--model-config FILE` or `DEMIFLOW_FORGE_MODEL_CONFIG`. An example configuration for Codex:

```json
{"providers":{"codex":{"model":"MODEL","base_url":"https://provider.example/v1","credential_env":"PROJECT_MODEL_KEY"}}}
```

A DeepSeek configuration also needs the verified `executable`, `node` and `version`. The author and the independent review each use the turn's own model channel, and the host keeps the credentials. Offline tools can use `--executable PATH --no-review`. Choose `--mode trusted_local` only when local host permissions have been explicitly authorized.
