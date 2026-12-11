# 在 Dataset 图中训练与评测

训练数据和留出集可以各自经过 Dataset 变换。调用 `fit` 建立训练结果引用，`select` 指定要使用的模型步数，再把选中的模型交给留出集上的 `map_prompt(model=...)`：每一行渲染成一条请求，由选中的模型回答。模型引用由此与留出集连入同一张图并返回 Dataset。执行由已有的 Dataset action 触发，训练随这个动作一起提交。

```python
from demiflow import data

train = data.read_lance(train_uri, version=train_version).filter(accept_training_pair)
validation = data.read_lance(validation_uri, version=validation_version)
holdout = data.read_lance(holdout_uri, version=holdout_version).filter(is_scored)

fitted = train.fit(recipe=recipe, monitors={"validation": validation})
scores = (
    holdout.map_prompt(
        "answer", config="prompts.yaml",
        inputs={"question": "question"}, output="answer",
        model=fitted.select(steps=[400, 800]), model_output="step",
        error_output="error", max_requests=10_000,
    )
    .map(score_sample)
    .write_lance(scores_uri, mode="create")
)
scores.run()
```

上例中的 URI、数据版本、行函数、提示词文件及 recipe 由项目提供。每一行由每个选定的模型各回答一次，`model_output` 指定的列写入回答这一行的模型步数；选了多个步数时必须给出这一列。提示词的版本、输入绑定、返回格式校验、失败列、请求上限和调用回执与调用 API 模型时相同，见[调用大模型](llm.md)。训练内的 validation 会改变训练身份。只换下游 holdout、评分函数或选取步数时，已提交的训练结果可以复用。

## 项目作者提供什么

| 接口 | 合同 |
|---|---|
| `data.TrainingRecipe(...)` | 指定 `trainer`、`train_schema`、具名 `monitor_schemas`、有效参数及其 JSON Schema、基础模型与环境内容摘要、优化器更新预算、保存步数、数值拓扑、模型格式和回答器（`responder`）。训练输入及监控输入在领取作业前固定到版本。只在明确声明的 `media_fields` 上验证外部文件内容，部署提供允许访问的根目录。 |
| `trainer(request, context)` | 无需导入任何引擎内部契约类。`request.inputs` 含固定数据版本与证明，训练权重写到 `context.model_dir`，临时工作文件写到 `context.work_dir`，用 `context.check_cancelled()` 响应停止，需要进程组时用 `context.run_group(...)`。交付 checkpoint 的公开方式：<br>1. **函数返回**：返回 `{step: {文件名: 路径}}`（单步也显式写整数 `step`；需同时提交续训状态时该步写 `{"files": {...}, "resume_files": {...}}`），或返回 `{"checkpoints": {step: ...}, "metrics": {...}}`。<br>2. **中途上报（可选）**：对声明在 `save_steps` 内的步数，可调用 `context.report_snapshot(step, files={...}, resume_files={...})` 原子落盘恢复凭据；仅当本次作业的最终步（`budget["optimizer_updates"]`）在 `save_steps` 内并已上报时，才可直接 `return None` 或 `return {"metrics": {...}}`，否则须在返回值中补交最终步。已上报的文件在作业结束前须保留原内容不变（建议按步独立命名），供引擎校验和导入。仅符合条件的 `interrupted` 作业会自动续训，主动取消仍走终止流程。<br>3. **原生快照对账（可选）**：`trainer.reconcile(request, *, model_dir, work_dir)` 可直接返回 `{"step": int, "files": {...}, "resume_files": {...}}` 或 `None`，所有路径须位于该次启动的 `model_dir` 内。 |
| `data.ResponderSpec(...)` | 声明训练出的模型怎么加载、怎么回答一条请求：`factory` 类、兼容的模型格式、参数及其 JSON Schema、节点资源（`native_options`，写法与节点的 `backend_options` 相同：`{"ray": {"worker_resources": {...}}}`，可声明 `cpu`、`gpu`、`memory_bytes`，例如 `{"ray": {"worker_resources": {"gpu": 1}}}`）。worker 在第一条需要回答的请求到来时构造 `factory(model=..., parameters=...)`，随后逐条调用实例。`model` 是一个映射：`model["step"]`、`model["model_format"]`、`model["manifest_digest"]` 和 `model["files"]`（`{逻辑名: {"uri", "sha256", "size_bytes"}}`，指向模型库里已封存的文件）。可选的 `close()` 在节点结束时释放模型。 |
| 一条请求与回答 | 实例收到 `request.prompt`（渲染后的模板文本）、`request.images`（模板里的图片输入，已编码的字节，按模板顺序）、`request.fields`（`input_mode: fields` 的提示词按名字给出的输入）、`request.response_format`、`request.response_schema` 和 `request.feedback`（上一次回答未通过校验时的说明）。`text` 提示词返回字符串，`json` 提示词返回映射或 JSON 文本，`image` 提示词返回已编码的图片字节。回答由平台校验并写回这一行；需要一行多结果时返回列表字段，再用 Dataset.flat_map 展开。 |
| 模型产物 | 引擎自动校验文件位于本次启动的 `model_dir` 内、流式计算 SHA-256 与字节数、封装并去重导入项目持久模型库。续训时父快照仅用于读取续训输入，已验证的历史步由引擎自动合并。评分表用 Lance 的实际发布回执固定所用模型版本。 |

最小零内部导入 `trainer` 示例：

```python
def train_model(request, context):
    checkpoints = {}
    for step in request.semantics["save_steps"]:
        context.check_cancelled()
        weights = context.model_dir / f"weights_step_{step}.bin"
        weights.write_bytes(f"step-{step}".encode())
        # 可选：长训练中途落盘即上报，防中断后白跑（文件须保留原内容至导入完成）
        context.report_snapshot(step, files={"weights": weights})
        checkpoints[step] = {"weights": weights}
    return {"checkpoints": checkpoints, "metrics": {"final_step": step}}
    # 若最终步在 save_steps 内且均已 report_snapshot，也可直接 return None 或 return {"metrics": {...}}
```

具体构造及可执行示例见[公开声明](../demiflow/data/training.py)、[通过公开 action 写表的测试](../tests/test_training_dataset_action.py)与[模型回答提示词的测试](../tests/test_model_prompt_map.py)。

## 运行在哪里

| 部署 | 启动与接管 |
|---|---|
| `EngineManaged` | 引擎按 action 资源上限和设备池分配整组资源。单元就绪后，持有原 run 写入权的 driver 才能授权项目运行。内置实现支持单机 CPU 或一机多卡。部署提供每作业 CPU、内存、解释器和子进程模块白名单；数值拓扑另由 recipe 声明。 |
| `ProviderManaged` | 部署提供具固定 scope、实现摘要及每次调用 deadline 的 `submit / lookup / inspect / result / cancel`。第三方负责设备与进程。提交回执不明时以原请求键查询。同键重送需有该服务的幂等承诺、原请求确未受理的证据以及有效期。付费部署还须具备可执行的费用上限。 |

宿主在内部绑定 `TrainingDeployment(project_id, binding, provider)`，Dataset 动作复用该已准入部署；业务代码无需创建运行上下文。工作台通过环境变量 `DEMIFLOW_TRAINING_DEPLOYMENT` 读取部署 JSON 的绝对路径，配置声明 `project_root`、`project_id` 和 `binding`，第三方可以指定受信的 `provider_factory`。项目索引使用同一控制主机上的 SQLite，当前模型导入使用本机可访问的项目持久目录。引擎托管作业的 allocated_gpu_seconds 来自原设备池的实际分配至确认释放时间，包含同一实例历次训练启动的占卡时间。详见[部署配置](../demiflow/execution/pipeline/training_deployment.py)。

## 模型配额用满后

四项额度由部署指向的项目控制目录统一审批。共用同一 `fit.sqlite` 的多个 `project_id` 共用额度。需要隔离时，各自配置独立的控制目录和模型存储。

| 部署字段 | 计量 |
|---|---|
| `max_model_bytes`、`max_files` | 按内容去重后的模型文件和清单的总字节数、对象数，含正在导入的预留量。 |
| `max_instances` | 索引中所有状态的训练实例总数。复用同一实例无需新增名额。 |
| `max_references` | 评分表的待确认或已确认引用、父快照引用和仍在使用的引用总数。 |

管理员保留原受信部署文件，另存一份提高额度的新部署，给后续 run 使用。首次使用该部署的新 run 会在训练 action 登记时应用额度。管理员也可以提前应用，随后直接恢复符合条件的原 run。

```python
from demiflow.execution.pipeline.training_deployment import load_training_deployment

deployment = load_training_deployment(deployment_v2_path, project_root=project_root)
deployment.apply_project_quotas()
```

四项额度在同一个项目索引事务中逐项比较，允许持平或提高。任一项下降，整次变更回滚。原控制主机、模型存储和已登记币种的费用上限继续严格核对。已有实例、权重、评分表和引用继续保留。

扩容后先检查原 run 和实例状态。工作台恢复仍校验原部署文件的路径和 SHA-256。

| 已记录的状态 | 后续操作 |
|---|---|
| 已登记 fit，原训练仍可接管，评分表允许恢复 | 恢复原 run，用原请求键、原训练和模型身份使用已批准额度。 |
| 训练已受理，driver 已停，原评分表不满足回放条件 | 扩容后对原 run 执行 `demiflow workbench run reconcile ROOT RUN_ID --expected-attempt N`，用实际的原尝试序号替换 N。对账可发布原作业的模型清单，返回值仍是原 run 的状态，可能保持 `interrupted`。模型发布后，用相同训练键和可写目标开启新评分 action。 |
| 原 run 在首次登记 fit 前中断 | 原部署四项额度须与已建立的项目索引完全一致。若已变化，用当前部署开启新 run。 |
| 训练实例已取消或失败，且没有已发布清单 | 如需重新训练，新 run 显式指定新的 `retrain_id`。 |
| 模型已发布，评分表因引用名额不足而失败 | 提高引用额度后，用相同训练键启动新的评分 action，复用原模型。评分目标仍须符合原有写表规则。 |

旧版可能已登记部署摘要，但在首次创建 `fit.sqlite` 前退出。仅当确认该控制目录从未建立索引、从未提交训练时，管理员可用原受信部署执行 `apply_project_quotas()` 首建后恢复。已使用的索引或权重丢失时，应先从备份恢复原库和原模型对象。

## 复用、重训与恢复

- 同一项目内，由固定训练/监控数据、配方代码、环境、基础模型、有效训练参数、预算、保存步数、数值拓扑以及显式父快照确定训练身份。并发消费者共用一个生产者，只有生产者申请训练资源。选取未保存步数会报错。显式重训使用稳定的 `retrain_id`，显式续训传 `resume_from` 并在配方中声明新的总更新预算。
- driver 在第一条回答行提交前退出时，从工作台恢复**原 run**。引擎沿原 action 接回已受理的 fit。显式 `create` 在原目标缺失已登记、恢复时仍可证明目标未被外部写入时，可以继续。尚无行提交的默认 `append` 或目标已有外来表时，引擎拒绝回放。可对已受理作业执行原 run 授权的对账；继续评测需满足原终端的恢复条件。
- 一旦有行恢复点，模型回答、普通行处理和写表共用已有的行恢复协议。权重引用须与该提示词节点已确认的进度和模型身份一致；不要求全图同步制作 cut。已确认的回答在恢复后直接沿用，不再请求模型；中断时尚未确认的请求会重新回答，并计入同一个累计的 `max_requests`。回答器不需要保存状态：模型在恢复后的第一条新请求到来时重新加载。训练框架管理优化器/RNG 快照。旧训练组退出得到确认后，才可用已校验快照恢复，次数受部署上限约束。
- 训练预算可指定 `optimizer_updates` 和 `max_epochs`。声明 epoch 上限时同时提供 `topology.effective_batch`；默认以固定训练表行数估计每 epoch 可用样本，项目有经校验的遍历规则时可提供 `budget.examples_per_epoch`。不可达的更新数会在训练资源分配前拒绝。
