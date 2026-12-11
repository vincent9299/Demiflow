# 平台变化说明

面向开发助手，只记影响开发方式的平台变化，不记内部重构。每条写明日期、上线版本、变化与用法。条款变化见开发指南，工具用法变化见 Forge 技能说明；这里只补二者之外、会推翻旧结论的变化。

已开的开发会话在续接的轮次收到上次送达之后的新条目；`demiflow forge context --root . --topic changes` 查看全部条目。发版管理者每次发版时追加条目，发版记录逐条核对。

## PC-001 · 2026-11-27 · main-20261127-15
受管开发会话的实现阶段（Pipeline 项目）可写整个项目目录（受保护文件除外）。此前沙箱只放开授权中已存在的目录，空项目的首轮因此改不了任何文件。现在每轮的可写范围以消息前的"本轮写权限"说明为准。

## PC-002 · 2026-11-29 · main-20261129-1
`demiflow forge dep vendor` 接受省略 `__init__.py` 的子包（PEP 420 命名空间子包）。以前因子包缺 `__init__.py` 被拒、于是改用 `importlib` 延迟加载或要求所有者手工交付的，现在可以直接 vendor 原始源码，再改回普通导入。

## PC-003 · 2026-11-29 · main-20261129-2
`notebooks/` 与 `data_tools/` 是工作台数据页的目录：Forge 不检查它们（`data_tools/` 不再报 DF-02），但 Flow 与算子不得以任何方式引用其中的代码。

## PC-004 · 2026-11-30 · main-20261130-3
编排的运行与管理移入 Forge：用 `demiflow forge workflow list|validate|run|runs|status|logs|cancel|reconcile|resume --root .`，`demiflow workbench workflow` 已删除。`workflows/*.json` 的 `projects` 按路径引用其他项目（绝对路径，或相对本项目根目录的路径）。

## PC-005 · 2026-11-30 · main-20261130-4
`demiflow forge check --entry REL.py:SYMBOL --params REL.json` 在静态检查之后像正式运行一样解析执行计划（不读写数据）；不指定入口时解析已登记的入口与参数组合（最多 16 个）。受管会话改到 Flow、算子、Prompt、配置或依赖时，轮末自动解析，失败按 DF-08 返工。

## PC-006 · 2026-12-01 · main-20261201-1
测试里用 `from demiflow.forge.testing import bind` 取得平台实际传给 `run()` 的入参（`run(**bind('flows/x.py:run', 'configs/x.json', outputs=tmp_path))`）。`forge check` 按 DF-08 静态标出三种写法：对表 `uri` 做 `data/` 前缀判断、在代码里引用已登记的参数文件、用 `__file__` 或当前目录拼接数据路径。

## PC-007 · 2026-12-01 · main-20261201-2
开发沙箱里运行 `forge check` 时，声明了依赖的项目的执行计划检查不再报 `lance-io … spill.rs: Permission denied`：这是平台缺陷，已修复，不是瞬时环境问题。独立评审包含本轮修改，不再因 "Source changed since the observed edit" 而未完成。

## PC-008 · 2026-12-01 · main-20261201-3
- 每轮消息前说明本轮写权限：写入被拒绝就是超出范围，不是文件系统故障。续接的会话收到本条之类的平台变化、技能说明变化与条款变化。`forge context --topic changes|skill` 查看全文。
- `Dataset.map` 的 `execution` 只有 `'inline'`（默认）与 `'thread'`；要每个 worker 各持一个可调用类实例，用 `callable_scope='worker'`。`forge check` 静态核对这两个取值，算子类型没写全也会报出。
- 沙箱里用 PATH 上的 `python` / `pytest`，不要写业务 Python 的绝对路径（会绕过项目依赖与测试设置）。从项目目录运行 `pytest` 时，根目录与 conftest 边界固定为项目目录，不读项目以外的 pytest 配置。`forge init` 新建的项目带 `pyproject.toml`，其中有 `[tool.pytest.ini_options]`（`testpaths = ["tests"]`）。

## PC-009 · 2026-12-02 · main-20261202-1
- 开发会话里用 `forge register` 或 `forge add flow|workflow --register` 做的登记，轮末保留。此前平台把这次登记当成对受保护文件 `workspace.json` 的改动还原，随后的检查因入口没有参数文件报"缺少参数"（FL-03）：这是平台缺陷，不是登记写错。
- 在开发会话里直接运行 Flow（带业务函数的 `map`、写文件、写表、写对象）不再报 `Invalid cross-device link`（EXDEV）或 `Permission denied: '/'`：这是平台缺陷，已修复，不是 Flow 代码的问题，也不必改到工作台受管运行里去跑。
- 轮末独立评审不再因 "Provider input backpressure timeout" 或评审输出里夹带说明文字而判为未完成。

## PC-010 · 2026-12-03 · main-20261203-1
- 一个已登记的入口可以有多份参数文件：`demiflow forge register --root . --entry REL.py:SYMBOL --params REL.json` 追加，`demiflow forge unregister` 去掉；`demiflow forge layout bind-params` 也先检查新的组合再换。"一个入口只能登记一份参数文件"的结论不再成立。`trusted_local` 模式的开发会话里做的登记同样在轮末保留。
- `bind()` 给出参数文件或参数文档时，入口不必先登记。
- `forge check` 与编排校验核对 `$from` 的输出名：输出名取自上游参数文件声明输出的键，只有一个输出时也可写 `default`；写错时报 WF-03 并列出可用的名称，不必等到运行才失败。
- 诊断附上正确写法或下一步：模块顶层的可执行语句、非字面量的默认值、Flow 里调用的非平台函数、不能在 Flow 里使用的接口（如 `take`、`take_all`）、`schema` 声明的格式、`dep vendor` 需要的声明行、项目 Python 以退出码 78 拒绝启动。
- 开发会话里 `demiflow forge run prepare/start` 不可用（受管运行是宿主操作）。会话里直接运行 Flow 适合小样本：引擎暂存与 pytest 的 `tmp_path` 都在 `$TMPDIR`，它属于容量有限的私有目录，超出会结束本轮；完整数据量的运行交给工作台的受管运行（PC-009 所说"不必改到受管运行"只适用于小样本试跑）。项目位于更大的 Git 仓库中时，`git` 会提示会话只读得到本项目，用 `-- .` 限定路径。
- 登记了多个入口的项目上，`forge check` 明显更快（输入表描述合并、执行计划同时解析多个）。

## PC-011 · 2026-12-03 · main-20261203-2
- 续接的开发会话在消息前收到本会话最近一次独立评审的结论与依据（"上次独立评审"），每份评审只附一次。此前只有会话首轮带上评审，续接的轮次收不到，用户请你处理评审提出的问题时你看不到评审内容：这是平台缺陷。评审结论以消息前附上的内容为准，不必到磁盘上查找评审文件。

## PC-012 · 2026-12-06 · main-20261206-1
- 会话里每次运行 pytest（`pytest`、`python -m pytest`、脚本里的 `pytest.main`，均用 PATH 上的 `python` / `pytest`），平台按 pytest 自己的结果记一份测试回执，对应到当时的代码版本，输出末尾多一行 `[Forge]` 说明记录情况。改了代码的轮次，轮末以最后一次改动之后的完整运行为准：没有、只跑了部分（用了 `-k`/`-m`、只跑某些文件或用例、遇到失败提前停止）或之后又改了代码，平台会请你补跑完整测试；有失败的用例像检查失败一样返工。平台不替你运行测试，也不看命令写法和输出文本。
- 独立评审只读代码、检查结果与测试回执，不运行任何代码。只有真实运行才能确认的事项（训练产出、GPU、模型或判官调用、费用）列为"运行时待验证"，不再算作缺口，不挡评审通过。评审读得到需求里以绝对路径点名的外部参考和参数文件声明的外部表（以你能读为前提）。

## PC-013 · 2026-12-10 · main-20261210-3
执行引擎已升级，公开的 Dataset 接口有一批合并和改名。按旧接口写的代码会在调用处报 `AttributeError` 或参数错误。写代码前用 `demiflow forge context --root . --api <符号>` 查当前签名，不要沿用旧示例或记忆。主要变化：
- **取数与执行**：`take_all` 必须给出 `max_rows` 和 `max_bytes`，超限报错而不截断；`take(n, format=...)` 最多取 n 行；`collect_summary` 改用 `take_all`，`take_batch` 改用 `take`，`run_stream` 改用 `run()`。
- **写入是声明**：`write_lance` 等只声明写入并返回 Dataset，调用 `.run()` 才执行；回执从 `run().write_receipts` 读取，`return_receipt` 参数已取消；`save_lance` 改用 `write_lance`。
- **模型调用**：`map_prompt_async` 并入 `map_prompt`，并发、排队、失败列等参数都在 `map_prompt` 上；`agentmap_async` 改用 `map_agent`；`request_policy` 传执行配置里声明的策略名，不接受字典。
- **检索与获取**：`fetch`、`read_object` 改用 `map_fetch`；`lookup_lance` 改用 `map_lookup`；`search_vectors` 改用 `map_search_vectors`；`search_web` 改用 `map_search_web`。
- **训练与预测**：`fitted.checkpoints.select(...).predict(on=...)` 改为先 `fitted.select(steps=[...])` 选定模型，再把它交给目标 Dataset 的 `map_batches`（一对一输出也可用 `map`）。
- **并发的行函数**：`map_async` 并入 `map`（`concurrency=`），`batch_map` 并入 `map_batches`。

其余已退役的方法不在 `--topic sdk` 的目录里；需要的能力在目录里按名称查找对应的算子。

## PC-014 · 2026-12-11 · main-20261211-2
训练出的模型统一通过 `map_prompt` 回答，`map`、`map_batches` 不再接受模型，调用处报 `TypeError`。PC-013“训练与预测”一条的写法随之失效。写代码前用 `demiflow forge context --root . --api demiflow.data:Dataset.map_prompt --api demiflow.data:ResponderSpec` 查当前签名。
- **调用**：`目标.map_batches(fitted.select(steps=[...]))`（或 `map`）改为 `目标.map_prompt("提示词名", config="prompts/文件.yaml", inputs={...}, output=..., model=fitted.select(steps=[...]), max_requests=...)`。每一行由每个选中的步数各回答一次；选了多个步数时用 `model_output="列名"` 写入回答这一行的模型步数。
- **训练配方**：`TrainingRecipe(predictor=PredictorSpec(...))` 改为 `TrainingRecipe(responder=ResponderSpec(factory=类, parameters=...))`。这个类用 `__init__(self, *, model, parameters)` 加载模型，用 `__call__(self, request)` 回答一条请求；模型文件从 `model["files"][名称]["uri"]` 读取。输入列和输出列不再写在配方里，由 `map_prompt` 的 `inputs`、`output`/`outputs` 和提示词的返回格式声明。
- **提示词文件**：由 `model=` 回答的提示词可以不写 `model` 块。模型读渲染后的文本和图片时照常写 `template`；模型按名字读取输入时写 `input_mode: fields` 和 `fields: [...]`，不写模板。
- **回答与失败**：`text` 提示词返回字符串，`json` 提示词返回映射，`image` 提示词返回已编码的图片字节，由平台校验后写回这一行。失败行用 `error_output` 保留；`max_requests` 对每个选中的步数分别计数。
- **不再提供**：按批调用模型、模型结果缓存（`map(模型, cache=...)`）和批参数。一个模型一次回答一条请求，`concurrency` 保持 1。

## PC-015 · 2026-12-11 · main-20261211-3
- 声明了 GPU 的节点在本机部署上可以取得设备并运行。此前这类节点（包括用 GPU 回答的模型）启动后一直等到 `CAPACITY_PENDING: Worker admission deadline exceeded before business activation`：这是平台缺陷，已修复，不是 Flow、算子或回答器代码的问题。
- 节点资源的写法是 `backend_options={"ray": {"worker_resources": {...}}}`，可声明 `cpu`、`gpu`、`memory_bytes`；`ResponderSpec(native_options=...)` 用同一写法。接口说明里出现过的 `{"num_gpus": 1}` 不被接受，声明时报 `ValueError`。
- 图片提示词的节点不再在日志里报 `key material_output is not admitted on this node`：这是平台自检清单的遗漏，与提示词配置无关。

## PC-016 · 2026-12-11 · main-20261211-4
- 在开发会话里运行 Flow（测试里执行 `run(**bind(...))`、写文件、写表、写对象）不再报 `Invalid cross-device link`（EXDEV）：这是平台缺陷，已修复，不是 Flow 代码的问题。PC-009 修过同一问题，执行引擎升级（PC-013）之后它重新出现。
- 因为这个报错而加的跳过（如 `pytest.skip`）或绕行应当去掉，恢复原来的断言，再完整运行一次测试。

## PC-017 · 2026-12-11 · main-20261211-5
- 命令被沙箱终止并报 `[sandbox] terminated (125): process/resource limit ([Errno 13] Permission denied: '/proc/<pid>/fd…')` 的，是平台在多线程进程退出瞬间的误判，已修复，不是命令超出了进程数或资源限制。重新运行即可。
- 因为这个报错而减少并发或线程数、拆分命令的，可以恢复原来的做法。括号里是别的内容的 `process/resource limit`（进程数、描述符数等预算）仍然表示确实超出了限制。

## PC-018 · 2026-12-11 · main-20261211-6
- 排序（`sort`）、重分区（`repartition`）、随机打乱（`random_shuffle`）之后接 `limit` 或 `take`，取满时不再报 `CAPACITY_PENDING: Borrowed finite input awaits its original business finish`：这是平台缺陷，已修复，不是 Flow 的写法问题。
- 因为这个报错而改成"全量取出再在 Python 里切片"或去掉 `limit` 的，可以改回原来的写法。
- 连接（`join`）之后直接接 `take` 仍会遇到同一个报错，尚未修复；可以先在连接之后加一个排序再取。
