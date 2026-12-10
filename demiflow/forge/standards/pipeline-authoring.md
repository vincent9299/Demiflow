# DemiFlow Pipeline 开发指南

## core

### DF-01

先确认任务范围、入口、已有定义和受影响的调用方，再编写代码。以所选项目中的源码、参数和测试以及当前 SDK 为依据；按需通过 `demiflow forge context --root . --api SYM1 --api SYM2` 精确查询公开 SDK 签名与关联回调契约，通过 `demiflow forge input --table <表路径> --root .` 核实固定输入表结构与样本，严禁全盘盲搜平台源码或凭内部私有实现猜测接口。

### DF-02

**目录角色**：项目标准角色目录为 `flows/`、`operators/`、`prompts/`、`configs/`、`workflows/`。每条 Flow 在 `flows/` 定义一个明确入口并在 `workspace.json` 登记；多管线 DAG 编排声明（`format: "demiflow_workflow_v1"`）放在 `workflows/*.json`（可选在 `workspace.json` 的 `workflows` 列表登记；引用其他项目写对方项目的路径：绝对路径，或相对本项目根目录的路径）；共享代码算子放在 `operators/`；版本化的 Prompt 或 Agent 定义放在 `prompts/`；Flow 运行参数与业务/部署配置统一放在 `configs/`。业务数据表与默认运行产物统一放在 `data/`（如 `data/<name>.lance`）；可读运行日志放在 `logs/`；Forge 平台内部状态（`.forge/state.json`、SDK 快照、检查报告、运行账本与锁）统一由 `.forge/` 管理（不进 Git，缺失时按当前环境自动重建）。`workspace.json` 仅保留项目可读清单（`name`、`entries` 及可选 `budgets`、`workflows`）。

**工作台数据页目录**：`notebooks/` 与 `data_tools/` 属于工作台数据页（Notebook 文档与数据工具），Forge 对其豁免、不作目录检查，但严格禁止依赖：Flow 与算子代码不得以任何方式导入这两个目录中的代码，静态接线也不得读取其中文件；需要共用的逻辑放到 `operators/` 或已声明的 B 类源码包。用户探索与分析 Notebook 保留在 `notebooks/`（保留原有输出）。

**根目录整洁**：项目根目录保持整洁，只允许标准业务目录、`notebooks/`、`data_tools/`、`data/`、`logs/`、`docs/`、`tests/`、`runs/`、可选的 `pyproject.toml` 和经 Forge 校验的 `packages/`，以及隐藏目录，不散落非规范顶层目录、业务配置（`*.json`/`*.yaml`）、Notebook（`*.ipynb`）、运行脚本（`*.py`）或压缩归档包；`flows/`、`operators/`、`configs/`、`prompts/` 仅保留活跃入口、已声明复用模块或有效引用文件；废弃非数据文件应直接删除清理，切勿转存或打包（`.tar.gz`/`.zip`）到 `docs/`（`docs/` 仅存放可读文档与验收证据），而业务数据（`data/`、`runs/`）与 Notebook（`notebooks/*.ipynb`）始终保留。

**源码依赖边界**：项目源码必须**自包含且仅依赖 DemiFlow 公开 SDK**：`flows/`、`operators/` 仅允许依赖 Python 标准库、项目环境中的第三方包、Forge 核验过的已声明源码包、DemiFlow 公开 API（如 `demiflow.data`、`demiflow.objects`、`demiflow.operator_llm`、`demiflow.agent`、`demiflow.execution` 公开门面）及本项目自身模块，**严禁导入 `demiflow.execution.<内部子模块>` 等平台内部实现，严禁跨项目 `import` 其他业务项目的源码目录**。

**项目依赖声明（`pyproject.toml` 与 `packages/`）**：项目以根目录 `pyproject.toml` 为唯一依赖声明——`[project].dependencies` 声明安装到项目显式 Python 的 A 类分发包，`[tool.demiflow.packages]` 声明 B 类只读外部源码包（`vendored` 置于 `packages/<包名>`，`local_ref` 指向当前沙箱可读的非敏感外部绝对包目录；A 类与 B 类各自按声明生效，不要求空 `[tool.demiflow.packages]` 表）。B 类包必须具备合法顶层包名和 `__init__.py`，仅接纳合规 `.py` 源码（忽略正常 `__pycache__`，拒绝软链、权重、数据、归档、二进制及反向导入项目角色目录或 `demiflow`），受单文件 512 KiB、单包 256 文件 / 8 MiB、单项目 16 包 / 512 文件 / 16 MiB 上限约束。使用 `demiflow forge dep vendor / remove / list / verify / install` 管理依赖，`packages/` 目录由 Forge 沙箱守护只读，业务代码按普通 `import <包名>` 导入已声明包。

**参数文件写法（`configs/*.json`）**：直接采用扁平 JSON 键值——输入 Lance 表写 `{"uri": "data/in.lance", "version": 3}`（`version` 可选；项目内写相对路径，外部只读表写绝对路径）；输出 Lance 表写 `{"kind": "output", "uri": "data/out.lance"}`（落在项目 `data/` 下，`mode` 默认 `create`）；本地对象/图片目录直接传规范路径。平台如何解析这些写法、Flow 实际收到什么，见 DF-08。

**项目运行环境变量自闭环（`.env` / `.env.example`）**：业务运行所需的外部服务密钥与环境变量归属项目空间本身——Prompt 中只通过 `api_key_env` / `base_url_env` 声明变量名；项目根目录维护入库模板 `.env.example`（完整列出所有声明变量名、值为空，严禁填写真实密钥）与本地实际配置文件 `.env`（由 `.gitignore` 排除、不进源码快照与评审材料、不对开发 Agent 开放写权限）。独立运行时按标准加载项目 `.env` 启动；工作台启动作业时按本规范从项目 `.env` 读取并按声明白名单注入执行子进程。

**入口与算子声明**：源码目录中的文件和项目声明中已登记的入口分别计数。准备交付的入口显式绑定实际使用的参数。在模块顶层用 `__demiflow_operators__ = ["normalize"]` 声明可复用的算子函数或可调用的 Actor。尚未接入 Flow 的算子也可声明。用 docstring 说明用途、输入和返回值。

### DF-03

在 Flow 内用原生 Dataset API 串联数据的来源、转换、模型节点和输出。普通函数或 Actor 只承担本地业务逻辑。模型调用和表写入在入口显式编排。跨 Flow 共用逻辑提取为算子，独立入口之间用已提交的表版本与受管模型交付衔接：训练通过 `Dataset.fit` 交付受管模型，图内用 `fit(...).select(steps=...)` 选定模型，再用 `map_prompt(..., model=...)` 让它逐行回答，拆成多条 Flow 时用 `workflows/*.json` 的 `$from` 传递上游 `outputs` 表版本与 `models` 交付（详见 `--topic workflow`），不要自建散落的临时 JSONL/清单文件做跨 Flow 协议，也不要手工拼接运行目录下的裸权重路径。

**算子自包含与语义充血规范（`DF-02` 静态门禁强制校验，MECE 三维七条）**：
1. **模块分层（Layering）**
   - **`OP-L1` 公开业务算子模块互不依赖**：`operators/<domain>.py` 之间严禁互相导入（含相对导入、项目前缀导入与函数体内延迟导入），杜绝“半垫片”多代套娃；若多条 Flow 共用同一业务算子，直接在 Flow 中引用该算子并通过 `fn_kwargs` 传参。
   - **`OP-L2` 私有底层工具模块纯叶节点**：无业务协议依赖的纯底层通用工具（编解码、序列化、hash、确定性随机、原子写等）按能力命名为 `operators/_<util>.py`，须同时满足：① 严禁与公开模块 1:1 同名影子镜像（存在 `foo.py` 时不得建 `_foo.py`）；② 私有模块为纯叶节点，严禁导入任何其他 `operators/` 模块（无论公开或私有）；③ Flow 严禁直接导入 `operators/_*.py`（需在 Flow 编排的节点必须定义在公开模块中）。
2. **入口归属（Ownership）**
   - **`OP-O1` 禁止无逻辑转发壳**：严禁编写单行转调函数（`def f(row): return other.f(row, k=1)`）或赋值别名重导出（`f = other.f`），无论目标为公开或私有模块。
   - **`OP-O2` 禁止导入重导出算子**：公开算子必须直接定义在公开模块中，严禁通过 `from ._<util> import fn` 将私有模块中的函数/类重导出作为公开算子入口（私有工具函数只允许在公开模块内部被调用）。
3. **语义自描述（Semantics）**
   - **`OP-S1` 强制首行语义描述**：每个公开代码算子（非 `_` 开头的顶层函数/Actor 类）与 Prompt 定义必须写清一行中文业务语义描述（首行 docstring / `description`），直接作为工作台执行图节点卡片说明展示。
   - **`OP-P1` 强制参数语义说明与一致性**：公开代码算子除首个数据行形参（如 `row`）外，每个业务参数（`fn_kwargs` / Actor `__init__` 参数）必须在 docstring 的 `Args:`（或 `参数:`）段逐个写清中文含义，且尽量使用扁平、表意的参数名（避免 `options`/`config`/`data` 等无语义黑盒字典）；参数增删改名后须同步更新，严禁残留已不存在的过期参数说明。
   - **`OP-E1` 强制最小输入输出变换示例与一致性**：每个公开代码算子（顶层函数或可调用 Actor 类）必须在 docstring 的 `Example:`（或 `示例:`）段给出 1 条最小「`输入: ...`」「`输出: ...`」对比样例（仅列出关键变化字段，兼容行变换字典、展开列表或过滤布尔值）；代码产出字段变更后须同步更新示例，严禁残留已删除的过期输出字段或与当前产出字段完全脱节。

Flow 显式选择本次使用的上游产物、Prompt 和业务要求的版本，将相应引用或要求传给算子。可复用算子声明自己支持的输入格式，校验调用方传入的要求。仅消费上游结果时，依据上游交付的数据和运行记录核对来源。

### DF-05

模型、模板输入和输出约束归原生 Prompt 或 Agent 定义所有。调用 Flow 显式引用具名定义。业务参数、算子参数和部署配置按其实际作用域传递。

### DF-08

Flow 不读取参数文件，也不直接处理数据。平台先把参数文件解析成 `run()` 的入参，再在解析阶段执行一次 `run()` 生成执行计划，最后由引擎按计划运行。编写 Flow 时按这个机制使用参数。

**参数绑定**：平台读取入口绑定的参数文件，逐项识别下列写法并校验，校验不通过直接拒绝，不会调用 `run()`。`run()` 收到的是解析结果，不是参数文件原文：

| 参数文件里写 | 平台做什么 | `run()` 收到 |
|---|---|---|
| 输入表 `{"uri": "data/in.lance", "version": 3}` | 项目内写相对路径、按项目根目录解析，外部只读表写绝对路径；读取表元数据并固定版本（未写 `version` 时固定为解析当时的版本） | `{"uri": "<绝对路径>", "version": <整数>}` |
| 已登记的表 `{"kind": "table", "alias": "<表名>"}` | 解析为登记的位置与固定版本，并核对表结构和行数未变 | `{"uri": "<绝对路径>", "version": <整数>}` |
| 输出表 `{"kind": "output", "uri": "data/out.lance"}` | 必须写相对路径，解析后须位于项目 `data/` 下且为 `.lance` 表；同一目标只能声明一次；`mode` 取 `create`（默认）、`overwrite`（须给 `expected_version`）或 `checkpoint` | `{"uri": "<绝对路径>", "mode": "…", "expected_version": …}` |
| 写到已登记的可写位置 `{"kind": "output", "location_id": "<位置>", "relative_uri": "out.lance"}` | 位置须允许写入且允许该写入方式，路径须为 `.lance` 表 | `{"uri": "<绝对路径>", …}` |
| 已登记位置 `{"kind": "location", "location_id": "<位置>"}` | 解析为该位置的根目录 | 绝对路径字符串 |
| 其他值（字符串、数字、布尔、普通对象、列表） | 原样传入；嵌套在对象和列表中的上述写法同样会被解析 | 原值 |

编排节点用 `$from` 引用的上游产物，同样以解析后的表引用传入。

**解析阶段**：解析执行计划时（工作台“解析执行计划”、准备运行、`demiflow forge check` 的执行计划检查），平台在项目根目录的只读沙箱中执行一次 `run()`：Dataset 上的读表、转换、模型节点和写表只被记录为计划步骤，不处理数据；`run()` 中的其他 Python 代码按解析后的入参执行。此阶段不能写文件、联网或启动进程；接线代码可以读取 `configs/` 等项目源码文件，不得读取 `data/`、`runs/`、`logs/` 等数据目录以及 `notebooks/`、`data_tools/`；运行时的值不能用来改变接线拓扑（`FL-07`）。接线层只支持公开 `demiflow` API 和对参数、配置的纯 Python 处理（`if`/`raise`、`and`/`or`、`in`/`not in`、算术、静态推导式、纯内置函数及 `dict`/`str` 只读方法）。条件校验使用普通 Python `if ...: raise ValueError("原因")`。参数条件在解析时验证；已确认动作结果上的布尔条件只允许终止运行，另一分支须为空或 `pass`，不能改变接线拓扑。异常类型使用内置异常，消息使用有界常量或已绑定配置字符串，异常构造参数不能执行新动作。`data.require` 专用入口已退出。

**写表与声明对应**：准备运行时，平台把计划中的写表步骤与参数文件声明的输出逐一核对，每个声明的输出必须恰好有一个写表步骤写到它的 `uri`；受管运行写 Lance 表须给出显式 `schema`。

**运行阶段**：引擎按计划执行，算子运行时的当前目录不保证是项目根目录，普通字符串里的相对路径在解析阶段和运行阶段可能指向不同位置。需要平台负责位置、版本或权限的读写，一律用上表的写法声明。

**Dataset 运行入口**：显式新建／继续运行使用 `Dataset.run()`；`execution` 声明配置，`directory` 选择新运行的保存目录，`resume` 选择原运行结果、引用或目录，后两者互斥。`take / take_all / materialize / iter_rows / iter_batches` 仍可直接消费，无需先调用 `run`。Flow 的 `run(...)` 和 `PipelineProgram.run(ctx)` 是平台调用的业务回调；业务不构造 `Pipeline`、`PipelineBackend` 或 `RunContext`，这些装配与生命周期能力仅供平台内部使用。

**运行记录查询**：在业务 Flow 外通过 `demiflow.execution.report_run(原结果／RunRef／运行目录)` 只读查询；`attempt`、`action_ids`、`detail` 选择已有证据。查询不创建运行、不获取执行租约、不恢复计算；历史缺失、抽样不完整或分页截断按原事实表达。

编写要求：
- 直接把收到的 `uri`、`version` 交给 `data.read_lance` / `write_lance`，不要拼接、改写或转换为相对路径，也不要用 `__file__` 或当前目录拼接数据路径。
- 不要重复平台已负责的检查（位置是否在 `data/` 下、是否为 `.lance`、版本是否存在）。例如 `output["uri"].startswith("data/")` 在解析和运行时永远不成立。
- 参数检查只写业务约束：版本是否固定、取值范围、分母或行数、参数组合是否合法。
- 测试 Flow 时用 `demiflow.forge.testing.bind`（项目测试可以导入，Flow 与算子不可以）取得平台实际传给 `run()` 的入参，不要直接拿参数文件原文调用 `run()`：`run(**bind('flows/x.py:run', 'configs/x.json', outputs=tmp_path))`。`outputs` 把输出表改到测试临时目录、按新表写入，入参形状不变；输入表须已存在，版本按解析当时固定。这样调用会真实运行 Flow 并写出输出。入口尚未登记时，给出参数文件或参数文档同样可以 bind；省略参数时使用入口唯一登记的参数文件。
- `demiflow forge check` 的静态检查标出已知的错误写法：对表 `uri` 做 `data/` 前缀判断、在 Flow 或算子里读取参数文件、用 `__file__` 或当前目录拼接数据路径。静态检查通过后，它按本条机制解析每个已登记入口与参数文件的执行计划；受管闭环的轮末检查对改动涉及 Flow、算子、Prompt、配置或依赖的回合自动执行。两类问题都按 DF-08 报出，执行计划的报错与工作台“解析执行计划”一致，必须修复后再交付。

### 建议与示例

最小接线示例：从 `demiflow.data` 导入 `from_items`，在 Flow 入口返回 `from_items([{'id': 1}]).count().take_all(max_rows=1, max_bytes=65536)`（`count()` 只声明聚合，结果由 `take_all` 等消费动作取回）。需要筛选时把业务判断写成普通谓词，在 Flow 中用 Dataset.filter 接入。具体签名与关联回调公开契约取自 `demiflow forge context --root . --api SYM1 --api SYM2` 查询（带回调的接口会自动附带相关契约），禁止全盘盲搜平台源码。

现有项目先核对入口职责、参数、实际输入输出（可用 `demiflow forge input --table <表路径> --root .` 查看输入表 Schema 与有界样本）及相关测试。改动公开契约时同步维护已有说明。需求与平台约束冲突时说明冲突点。遇到当前 SDK 缺失的能力，记录所缺能力及证据，切勿导入 `demiflow.execution.*` 等内部模块绕过。平台工程契约的 FE-01 至 FE-07 给出编排、职责、资源与交付依据。

**诊断编号对照**：检查结果里的编号分两类：本指南的条款与门禁，以及平台工程规则（`demiflow.forge.engineering`）。平台工程规则的具体要求以诊断说明文字为准，按说明修改即可。

| 编号 | 出处 | 含义 |
|---|---|---|
| `DF-01`～`DF-08` | 本指南条款 | 开发规则；整项目卫生检查多数按 `DF-02` 报告 |
| `OP-L1`、`OP-L2`、`OP-O1`、`OP-O2`、`OP-S1`、`OP-P1`、`OP-E1` | 本指南 DF-03 | 算子自包含与语义门禁，按 `DF-02` 报告，说明里标注具体编号 |
| `WF-01`～`WF-07` | 本指南 workflow 节 | 编排声明检查 |
| `FE-01`～`FE-07` | 平台工程规则 | 工程契约总则：平台事实、编排职责、模型边界、执行与交付 |
| `FL-01`～`FL-10` | 平台工程规则 | Flow 接线静态检查：入口与来源、平台调用、参数绑定、字段与结构、完整接线、原生执行限制 |
| `OP-01`～`OP-08` | 平台工程规则 | 算子静态检查：定义与依赖、调用协议、端口声明、外部效果、实现归属、生命周期与资源 |
| `EX-01`～`EX-10` | 平台工程规则 | 受管运行的准入与执行：封存源码与参数、固定输入版本、声明的输出目标 |
| `UC-01`～`UC-18` | 平台工程规则 | 平台通用算子的能力与契约 |

## flow

### DF-04

标明输入的固定版本、业务范围、一行的含义、主键及输出。区分业务拒绝、合法空结果、技术失败和已提交的结果。运行用到的参数和数据来源必须能从原生入口及绑定追溯。

### DF-07

分别验证静态接线与业务行为。明确本次实际检查的入口、参数变体、源码和仍待核实的范围。只有取得实际执行回执后才能报告运行及输出版本。

### 建议与示例

先用很小的确定性样本写出预期结果。比如核对 10 行输入经筛选得到 5 行，并加上空输入用例。对共享算子同时检查使用它的其他入口。大数据路径优先让 Dataset 直接读写表，估算收集到驱动进程或重复物化的成本。引擎的读写及恢复保证以实际契约和回执为准。

多源关联时逐个绑定来源、版本和键。允许使用最新版本时，在本轮开始时解析一次并记录确定的引用。写出前核对 schema、允许空值、更新模式与冲突策略。合法空输出也有明确 schema。区分追加历史与本轮交付，在目标粒度验证重复键和一对多放大。

CLI、可选 Notebook 和后台使用同一入口、同一份实际参数。参数写清单位、默认值和上限。保留 Notebook 中已有的编辑和输出。面向观察取有限摘要，进度来自实际事件和提交，无需额外全表扫描。修改路径前检查已知调用者及存量运行。

复用时核对实际输入、影响内容的参数、代码、模型和部署版本。单纯调度变化与内容变更分别验证。历史记录缺必要信息时说明不能确认的范围。中断后根据原生 checkpoint 和已提交结果说明保留工作与重跑边界。用隔离数据复现原故障，分别报告静态检查、行为测试与实际运行证据。

## operator

### DF-06

异步并发、资源、失败与清理由原生节点协议表达。有状态算子的初始化、消费和关闭要符合 Actor 生命周期；错误处理保留真实失败原因。普通算子不自建执行器、调度器或表级提交协议。行算子只做纯计算，只依赖纯计算与数据处理库（如 `json`、`hashlib`、`math`、`re`、`html`、`io`、`pathlib`、`typing`、`pyarrow`、`PIL`、`torch`）；模型、网络、表写入、服务、进程和调度不藏在计算节点里，不导入 `os`、`time`、`subprocess`、`socket`、`urllib`、`requests`、`shutil` 等宿主副作用模块（违反时检查报 `OP-05`）。

### 建议与示例

共享纯函数可像 `def is_even(row): return row["id"] % 2 == 0` 一样只检查当前行。先核对输入缺失字段、空值、重复键等边界。状态需跨批次或重试保持时，先查询当前 SDK 支持的恢复保证，再用中断和重入样例验证。预算应考虑同时驻留的副本、队列和单行大小。用超大单行、热点组和高输出放大验证背压、取消、资源释放。必要的有效性检查放在真正使用输入的位置。

数据集的关联、汇总、全表写出由 Dataset 表达。以函数输入输出声明一行或一组的契约。使用运行时提供的进程、服务、并发及版本冲突处理。显式设置重试边界，技术错误保留原因。用于业务拒绝的判断与技术失败分别测试。

## prompt

### 建议与示例

应用核心条款 DF-05 时，核对实际引用的定义、必要字段、渲染输入与目标业务样例。输出字段更新时同步核对解析、存储和实际消费者。静态格式检查与真实模型效果分别验证。

对评测类 Prompt，可选一对容易混淆的正反例，说明证据不足时如何输出。只传判断所需的字段，避免把待评测的答案放入输入。结构化字段留给代码校验，模型专注于需要判断的部分。用小样本查看实际渲染消息和输出解析。真实模型调用按用户授权和预算执行。

固定说明与每条变化的输入分别组织，写明判断条件、使用的证据和输出边界。检查原生渲染产生的真实消息、变量缺失行为及后端长度限制。区分固定前缀缓存与响应复用，分别统计模型请求数、输出行数和节点预算。在无待办输入的样例中核对请求数为零。

## workflow

### 建议与示例

多管线编排使用 `workflows/<name>.json`。顶层必填 `format`、`name`、`nodes`，可选 `description`、`projects`、`inputs`、`concurrency_groups`、`policy`。每个节点填写唯一的 `id` 和已登记的 `entry`，还可以填写 `title`、`description`、`project`、`params`、`overrides`、`after` 和 `concurrency_group`。同一入口绑定多个参数文件时要写明选用的项目相对路径（入口的参数文件用 `demiflow forge register --params` 追加、`demiflow forge unregister --params` 去掉）。两个节点可以复用同一入口。节点省略 `project` 或显式填写 `"project":"self"` 都引用本项目。`self` 是内置别名，`projects` 仅声明外部项目。

```json
{
  "format": "demiflow_workflow_v1",
  "name": "生成并评测",
  "projects": {"evaluation": "../eval-project"},
  "inputs": {"scale": {"type": "integer", "default": 2}},
  "concurrency_groups": {"gpu": 1},
  "policy": {"max_parallel": 2, "on_failure": "fail_fast"},
  "nodes": [
    {"id": "generate", "entry": "flows/generate.py:run", "params": "configs/generate.json",
     "overrides": {"scale": {"$input": "scale"}}},
    {"id": "evaluate", "project": "evaluation", "entry": "flows/evaluate.py:run",
     "params": "configs/evaluate.json", "concurrency_group": "gpu",
     "overrides": {"input_table": {"$from": "generate.outputs.output_table"}}}
  ]
}
```

`projects` 将别名映射到对方项目的路径：绝对路径，或相对本项目根目录的路径，写哪种由用户决定。相对路径随目录布局一起移动，换机器或共享仓库时只要相对位置不变即可使用；绝对路径只在本机有效。路径不能经过符号链接、进入隐藏目录或指向系统目录，解析后必须是一个 Forge 项目（有 `workspace.json`）；编排图与运行记录同时显示对方项目自己的 `name`，便于核对。项目移动后编排会明确报告找不到项目，不会指向别的项目。别名只是节点使用的简称，可以与项目名相同。省略节点的 `project` 表示当前项目。跨项目前可运行 `demiflow forge projects --root .` 查看宿主登记的项目、入口和相对本项目的路径。`demiflow forge check` 只核对路径写法；`demiflow forge workflow validate --root . --path workflows/<name>.json` 还会解析每个项目路径，并报告能否运行。输入声明支持 `type`、`required`、`default`、`description`，类型可选 string、integer、number、boolean、object、array、any。用 `{"$input":"scale"}` 引用已声明输入，这个对象只放一个键。

训练和预测优先按公开 Dataset 契约接线。`Dataset.fit(recipe=TrainingRecipe(...))` 把训练交给项目的 trainer，回调上报各步权重文件。图内用 `fitted.select(steps=[...])` 选择模型，再在留出集上调用 `map_prompt(..., model=...)`，由选中的模型逐行回答；模型怎么加载、怎么回答一条请求由 `ResponderSpec` 描述。提示词的版本、输入绑定、返回校验、失败列和请求上限与调用接口模型时相同。拆成多个 Flow 时，通过编排引用训练交付的模型及上游提交的表版本，保留模型身份和数据来源。

`after` 是上游节点 ID 数组，用于表达控制顺序。`$from` 自动形成数据依赖。表引用为 `node.outputs.name` 或追加 `uri`、`version`、`row_count`、`schema_hash`、`dataset_id` 字段。输出名取自上游参数文件里声明输出的键：`{"output_table": {"kind": "output", ...}}` 的输出名是 `output_table`，嵌套的键用 `_` 连接；上游只有一个输出时也可写 `default`。上游参数文件没有声明输出、由 Flow 自己的写表目标决定时，以执行计划为准。模型文件引用为 `train.models.default.files.adapter.safetensors.uri`，指定步骤可写 `train.models.default.steps.1000.files.adapter.safetensors.sha256`，文件字段支持 `uri`、`sha256`、`size_bytes`。模型本身可取 `manifest_uri`、`manifest_digest`、`final_step`、`instance_id`、`fit_key`。并发组限制组内同时运行数，`policy.max_parallel` 限制整个编排。`on_failure` 取字符串 `fail_fast` 或 `continue_independent`。

| 规则 | 触发示例及核验阶段 |
|---|---|
| WF-01 | 声明字段或类型无效，例如把失败策略写成数组 |
| WF-02 | 节点依赖自身或形成环 |
| WF-03 | 引用了未声明输入、未知节点或项目别名，或上游参数文件没有声明的输出名 |
| WF-04 | 目标入口未登记，或参数文件未绑定到该入口 |
| WF-05 | 宿主实际提交前核验参与项目的运行权限 |
| WF-06 | 调度时解析上游已提交的表或模型产物，核实名称、版本和文件 |
| WF-07 | 声明路径或项目引用写法非法，例如以 `~` 开头、写成网址、进入隐藏目录或指向系统目录 |

使用 `demiflow forge check --root . --path workflows/demo.json` 检查，统一用 `demiflow forge add workflow --root . --register --path workflows/demo.json` 登记。运行与查看用 `demiflow forge workflow run|status|logs|cancel|resume --root .`，工作台的编排页面操作同一份运行记录。
