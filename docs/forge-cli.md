# Forge 与工作台

使用独立 Python 环境或受控源码包时，请参阅 [项目依赖](forge-project-dependencies.md)。

- **Forge** 是命令行工具：在一个项目目录里创建标准文件、查询当前 SDK、做静态检查、登记可运行的入口。人和 coding agent 用同一套命令。
- **工作台（Workbench）** 是浏览器界面：打开同一个项目目录，查看 Flow 的图、数据表和运行记录，并在授权后运行。

两者读的是同一份项目声明 `workspace.json`，没有第二份状态。

## 快速开始：从空目录到登记一个 Flow

```bash
demiflow forge init --root ./experiment
demiflow forge add flow counts --root ./experiment
demiflow forge add operator is_even --root ./experiment
```

`init` 写入项目声明和一份 SDK 快照；`add` 创建带占位内容的标准文件。然后填入业务逻辑：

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

Flow 的参数放在配置文件里：

```json
// configs/counts.json
{"output": "/abs/path/experiment/data/evens.lance", "limit": 10}
```

检查，通过后登记：

```bash
demiflow forge check --root ./experiment --entry flows/counts.py:run --params configs/counts.json
demiflow forge add flow --root ./experiment --register --entry flows/counts.py:run --params configs/counts.json
```

登记成功后，这个入口就会出现在工作台的管道列表里。

## 项目目录

| 路径 | 内容 |
|---|---|
| `workspace.json` | 项目声明：身份、已登记的入口和配置、数据位置 |
| `flows/` | Flow：用 Dataset API 把算子接起来的入口函数 |
| `operators/` | 算子：普通函数或类 |
| `prompts/` | 提示词定义 |
| `configs/` | Flow 参数和业务配置 |
| `data_tools/`、`notebooks/` | 工作台数据页的数据工具和 Notebook；Forge 豁免目录检查，Flow 与算子不得引用其中代码 |
| `data/` | 数据表和运行产物 |
| `logs/` | 运行日志 |

目录按需创建。已有代码的目录用 `demiflow forge init --root DIR --existing` 初始化，原有文件保留。

## Forge 命令

| 命令 | 作用 |
|---|---|
| `forge init --root DIR` | 创建项目声明、SDK 快照和 `pyproject.toml`（其中的 pytest 配置让测试以项目为根） |
| `forge context --root DIR` | 查看编码规则、SDK 签名和这个项目的现状 |
| `forge context --root DIR --api demiflow.data:Dataset.filter` | 查询某个接口的签名和来源 |
| `forge context --root DIR --topic prompt` | 查看某一类主题的规则 |
| `forge context --root DIR --topic changes` | 查看影响开发方式的平台变化说明；`--topic skill` 查看 Forge 技能说明全文 |
| `forge add flow NAME --root DIR` | 新建一个 Flow 文件 |
| `forge add operator NAME --root DIR` | 新建一个算子；加 `--actor` 创建有状态的算子 |
| `forge add prompt NAME --root DIR --from FILE` | 新建一个提示词定义；`FILE` 为 `-` 时读标准输入 |
| `forge check --root DIR [--entry F:FN] [--params configs/X.json]` | 静态检查，不执行业务代码 |
| `forge add flow --root DIR --register --entry F:FN [--params ...]` | 登记一个通过检查的入口 |
| `forge review --root DIR --entry F:FN --goal "..."` | 发起一次独立的只读评审 |

`context`、`check`、`review` 支持 `--json`，输出一份 JSON 文档。

退出码：

| 码 | `check`、`add` 等 | `review` |
|---|---|---|
| 0 | 完成，或检查明确不适用 | 评审完成，没有影响交付的问题 |
| 1 | 发现已知违规或内容冲突 | 发现影响交付的问题 |
| 2 | 调用方式错误 | 调用无效 |
| 3 | 依据不足、范围未覆盖或达到预算 | 评审未完成 |

### 检查能说明什么

`forge check` 先读源码和声明做静态核对：入口是否存在、参数是否齐全、用到的 SDK 接口是否受支持、目录是否符合约定，以及开发指南 DF-08 列出的已知错误写法（对表 `uri` 做 `data/` 前缀判断、在代码里读取参数文件、用 `__file__` 或当前目录拼接数据路径）。这一步不导入也不执行你的业务代码。

静态核对通过后，它再像正式运行和工作台“解析执行计划”一样，把每个已登记入口的参数文件解析成 `run()` 的入参（输出表变成绝对路径等，见开发指南 DF-08），在只读沙箱、项目自己的 Python 里执行一次 `run()` 生成执行计划。这一步不读写数据；失败按 DF-08 报出，报错与工作台一致。只给 `--path` 时只做静态核对。

所以检查通过只说明接线合规、执行计划能解析，不说明业务结果正确。业务行为由项目自己的测试验证；两类结果请分别记录。测试里调用 Flow 时，用 `demiflow.forge.testing.bind` 取得平台实际传给 `run()` 的入参（开发指南 DF-08；只有项目测试可以导入）。

- 只检查受影响的部分：`--path 相对路径`，可重复给出。
- 有参数的 Flow 必须给 `--params`，检查和登记要用同一份配置。

### 独立评审

`forge review` 让另一个模型会话只读地评审当前改动：业务选择是否放在合适的位置、交付证据是否充分。

```bash
demiflow forge review --root ./experiment --entry flows/counts.py:run --goal "统计通过筛选的记录数"
```

- 运行前把环境变量 `DEMIFLOW_FORGE_REVIEW_CONFIG` 指向评审模型的配置文件（JSON）。
- 默认评审本项目相对 HEAD 的实际改动；`--base REF` 指定对比基线。
- `--evidence 相对路径` 附上测试或小样本结果，可重复给出。
- 默认时限 180 秒，`--timeout` 可调。

## 在工作台里打开项目

工作台按一份登记文件管理多个项目：

```bash
# 新建，或登记已有项目（都用服务器上的绝对路径）
demiflow workbench console --registry /abs/console.json create /abs/new-project --name my-project
demiflow workbench console --registry /abs/console.json add /abs/experiment
demiflow workbench console --registry /abs/console.json list

# 启动界面
demiflow workbench console --registry /abs/console.json serve --port 59865
```

- 服务只监听本机回环地址。通过 SSH 连接服务器时做端口转发：`ssh -N -L 59865:127.0.0.1:59865 user@server`，然后在本机浏览器打开命令输出的地址。
- 登记只记录目录位置和权限上限，不复制、不改动你的代码和数据。`remove` 只取消登记，目录和历史结果都保留。
- **运行默认是关闭的。** 要在界面里运行，登记时加 `--allow-runs`，启动服务时加 `--enable-runs`，两者都要有。每次运行仍会单独核对。
- 一个登记文件最多 128 个项目。

界面里每个项目有总览、数据表、Flows 与检查、运行记录等视图。Flow 视图显示接线图、每个节点的字段和参数、诊断位置和源码。

## 数据表

把一张固定版本的 Lance 表挂到项目里，之后可以按名字查看和取样：

```bash
demiflow workbench location ./experiment corpus /abs/read-only-root
demiflow workbench table attach ./experiment candidates --location-id corpus \
    --uri candidates.lance --version 3 \
    --dataset-id questions --schema-name questions --schema-version 1
demiflow workbench table list ./experiment --json
demiflow workbench table sample ./experiment candidates --column case_id --column question --limit 20 --json
```

- 表名只是别名；真正的身份是位置、表地址和固定的版本号。之后的读取不会自动跟随新版本。
- 外部位置默认只读；需要写入时在声明位置时加 `--writable`。

## 从命令行运行

`demiflow forge run` 和 `demiflow workbench run` 读取同一份本机受管运行记录。以下用已登记的入口举例。先保存请求号，再准备运行。

```bash
RID=$(demiflow forge run request-id)
demiflow forge run prepare ./experiment flows/counts.py:run --params configs/counts.json --request-id "$RID" --json
demiflow forge run request ./experiment "$RID"
```

取回执关联的 `RUN_ID` 和封存摘要 `DIGEST`，替换下方占位符。准备会固定源码、配置和数据版本。项目位置、输出模式和版本条件都要符合授权，声明了依赖的项目还需指定 `--python`。

```bash
demiflow forge run start ./experiment RUN_ID --expected DIGEST --expected-attempt 1 --wait
demiflow forge run show ./experiment RUN_ID
demiflow forge run context ./experiment RUN_ID --attempt 1
```

断线后先查原请求和原 Run。准备回执长期停在 `pending` 时可显式执行 `request ./experiment "$RID" --reconcile`。监督进程退出后可用 `reconcile ./experiment RUN_ID --expected-attempt 1` 核实原尝试。对账不会启动计算。确认允许继续时用 `resume ./experiment RUN_ID --expected DIGEST --expected-attempt 1`。若已产生下一次 `prepared`，只启动那一次。停止用 `cancel ./experiment RUN_ID --expected-attempt 1`。命令中的次数请以当前记录为准。

## 运行编排

`workflows/*.json` 声明的编排可以单独使用 Forge 运行。其他项目用绝对路径或相对本项目根目录的路径引用。声明依赖时用 `--python 别名=解释器路径` 指定各项目的 Python，本项目写 `self=...`。

```bash
demiflow forge workflow validate --root ./my_project --path workflows/eval.json
RID=$(demiflow forge run request-id)
demiflow forge workflow run --root ./my_project --path workflows/eval.json --request-id "$RID" --inputs '{"scale": 2}'
demiflow forge workflow request --root ./my_project "$RID"
demiflow forge workflow status --root ./my_project WF_RUN_ID
```

`cancel`、`reconcile`、`resume` 都需指定 `--attempt N`。普通续跑会核对原节点和子 Run，接回活跃任务并复用已核实的产物。`resume --from-node 节点名` 会重跑该节点和下游，可能产生额外开销。工作台按登记项目权限访问本项目的 `.forge/workflow-runs/`，跨项目操作逐项目复核。

## 诊断与守护

在工作台打开选定记录的“诊断与守护”，或在可信终端使用下列命令。诊断默认只读已有观测，不调用模型。节点进展、产物提交、清理和用量分别核对。缺少证据时保留未知，长时间没有日志不会触发重启。

```bash
demiflow forge run diagnose ./experiment RUN_ID --attempt 1
demiflow forge run delegate ./experiment RUN_ID --attempt 1 --expected DIGEST --expires-in 3600 --max-resumes 1 --reconcile
demiflow forge run delegation ./experiment RUN_ID
```

上例授权一小时内对账，在原预算内自动续跑至多一次。到期或撤销会停止后续自动处置，已启动的业务继续运行。从 `delegation` 读取当前 `attempt` 和委托 `id`，在原授权入口执行 `demiflow forge run revoke ./experiment RUN_ID --attempt N --grant-id GRANT_ID`。编排的四个命令相同，写作 `demiflow forge workflow diagnose --root ./my_project WF_RUN_ID --attempt 1` 等，只委托顶层编排。

- 委托默认关闭。有效期 1 到 86400 秒，续跑次数 0 到 3 次。只授权对账用 `--max-resumes 0 --reconcile`。凭据、外部调用或发布效果无法核实，清理或计量不完整，均需人工核对。授权不包括新建、扩额或指定节点重跑。
- 守护进程按需在本机启动。关闭终端、浏览器或对话不影响已生效委托。工作台需要可复核权限的登记库。守护进程或主机本身失效时，先查原回执和运行状态，不承诺跨机接管。独立 SDK 的 `Dataset.run` 不依赖守护。
- 如需模型解释，在可信终端给 `diagnose` 加 `--model-config /trusted/diagnostic.json`。文件是单个提供方的配置对象，含 `provider`、`model`、`base_url`、`credential_env` 及客户端要求的可执行文件和版本信息。模型可能产生费用。每次创建独立受限会话，限 120 秒、8 次模型请求和 8 次受控查询（包含初始取证）。隔离不可用时拒绝启动。
- `forge run tools` 与 `forge workflow tools` 列出宿主的 v2 合同。受限诊断会话只可查指定的 `run.context` 或 `workflow.status`，不能读取项目文件、修改项目、授权或续跑。开发和评审会话也不获得正式运行权限。

## 需要知道的限制

- Forge 的检查和登记不提供沙箱：绕过 Forge 直接用 Python 执行的代码不受它约束。
- 检查报告不是运行许可；运行前平台仍会重新核对源码、配置和数据版本是否与检查时一致。
- 工作台是单机服务，面向本机或经 SSH 转发访问，不是多租户的对外服务。

## 独立受限开发

`demiflow forge develop --root PROJECT --state-dir STATE --python PYTHON --goal TASK` 默认在 Forge 开发沙箱中启动原生作者。STATE 是项目外的私有回合目录，恢复时继续使用同一目录和配置。普通外部参考目录默认按宿主账号的读权限访问，沙箱保护私密位置。需要收窄范围时可重复指定 `--read-root DIR`，允许读取项目、这些目录和已登记的只读位置。相同的读范围适用于外部包的声明核验和获取。

有模型推理时，宿主通过 `--model-config FILE` 或 `DEMIFLOW_FORGE_MODEL_CONFIG` 提供固定模型与认证来源。下面是 Codex 的配置示例。

```json
{"providers":{"codex":{"model":"MODEL","base_url":"https://provider.example/v1","credential_env":"PROJECT_MODEL_KEY"}}}
```

DeepSeek 配置还需带上已核验的 `executable`、`node` 和 `version`。作者和独立评审各自使用本回合模型通道，凭据由宿主持有。离线工具可用 `--executable PATH --no-review`。仅在明确授权本地宿主权限时选择 `--mode trusted_local`。
