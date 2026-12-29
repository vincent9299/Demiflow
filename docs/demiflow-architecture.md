# DemiFlow 架构规约

版本 v1.16，2026-12-13。本规约规定目标架构的模块职责、调用方向、状态归属与交互契约。代码入口供定位，实施状态另行核验。

[1 总体架构](#1-总体架构) · [2 分模块架构](#2-分模块架构) · [2.1 Forge](#21-forge) · [运维与 Agent 授权](#213-运维与-agent-授权) · [2.2 Workbench（可选）](#22-workbench可选) · [2.3 计算底座（Engine / SDK）](#23-计算底座engine--sdk)

## 1 总体架构

DemiFlow 支持开发、理解和运行 Pipeline，并分析、比较和评测数据。平台由下列三个模块组成，可同仓或同进程部署。业务项目由用户持有，保存或引用源码、配置、数据、Notebook 和运行记录。

### 1.1 模块职责与边界

| 模块 | 职责 | 边界 |
|---|---|---|
| Forge | 统一的 AI 原生管线工程平台。项目契约（`project`）和公共运行环境（`runtime`）支撑研发（Development）与运维（Operations）。研发交付可核验的候选，运维按授权管理 Run 与 Workflow，向用户交付固定产物和运行证据。 | 两个领域可以独立使用，通过项目契约、固定引用和回执协作。终端可直接使用 Forge。运行无需开发会话、常驻 Agent 或 Workbench。通过公开契约调用计算底座，通过参数或回调接收宿主授权。 |
| Workbench（可选） | 提供项目登记、授权、界面、Web 会话管理与热连接池预热调度（`prewarm`）、算子图预览、受管 Pipeline 与工作流的入口与视图、原生 Notebook 和交互数据查询。 | 待命预热池调度归 `conversations`，开发和运维分别委托 Forge 对应领域。运维沿用 `forge.runs` 和 `forge.workflows`。可直接使用 `runtime.env` 与 `runtime.context` 的公开接口及底座构图与只读观测合同，不直接使用 `runtime.session`、`runtime.agents`、`runtime.sandbox`。数据查询与原生 Notebook 独立于 Forge 和计算底座。 |
| 计算底座（Engine / SDK） | 定义并执行 Dataset 和算子，管理原生计划、提交、检查点与物理资源。 | 底座可独立运行，接收已准备的程序和环境。Forge 与 Workbench 通过公开接口取得执行事实。 |

**模块间仅可依赖明确且已冻结的契约。** 每项调用、事件和共享数据由一个模块定义语义和生命周期。契约明确提供方、消费者、输入输出、身份与版本、时序、超时取消、重复与恢复、资源持有及释放依据。变更先明确契约和受影响方，再同步切换调用方与测试。模块可按契约独立开发，交付须同时验证完整履约、没有契约外依赖及真实组合行为。

禁止依赖其他模块的私有变量、表结构、内部文件格式、错误文案或隐式初始化顺序。禁止使用兼容转发垫片、旧名重导出、猴补丁和静默回退。历史数据由原负责方按版本读取。契约替身仅限测试，不能用旧名映射掩盖未迁移的调用方。

### 1.2 模块依赖关系图

```mermaid
flowchart LR
    subgraph DF["DemiFlow 平台"]
        WB["Workbench（可选）"] -->|项目授权、研发与运维| Forge["Forge"]
        WB -->|运行与构图公开合同| Engine["计算底座 · Engine / SDK"]
        Forge -->|SDK、验证与执行合同| Engine
    end
    Forge <-. "runtime.agents 适配协议与 demiflow forge 工程命令" .-> A["第三方 Coding Agent"]
```

实线表示平台模块间的代码依赖，虚线表示 Agent 交互。Forge 通过 `runtime.session` 组装受管会话，经 `runtime.agents` 适配第三方客户端。开发与运维可以使用同一款 Agent，角色授权分开。算子内 Agent 由引擎调用，没有平台运维权限。

### 1.3 端到端时序图

下图展示开发后再运行的路径。已有项目可直接从运行阶段开始。开发回执不授予运行权限。用户可单独授权运维，也可只用手动控制。

```mermaid
sequenceDiagram
    actor U as 用户
    participant W as Workbench（可选宿主）
    participant F as Forge
    participant A as 第三方 Agent（按角色隔离）
    participant E as 数据引擎 / SDK
    Note over U,E: 开发会话启动与公开 SDK 查询
    alt 从工作台发起
        U->>W: 提交业务需求并选定项目
        W->>F: 核验权限与队列后传递任务、项目、显式项目 Python 与模型通道配置
    else 从终端发起
        U->>F: 通过 demiflow forge session 提交任务与项目配置
    end
    F->>A: 在开发沙箱中启动或续接原生会话，交付工程上下文与 Skill
    A->>F: 按业务需要通过 demiflow forge context 查询公开 SDK
    F->>E: 查阅所选接口的公开契约
    E-->>F: 提供接口定义及来源
    F-->>A: 返回指定符号的签名、返回契约和来源
    Note over F,A: 工程命令交互、事中拦截与候选验收返工
    loop 直至通过交付门禁或耗尽返工预算
        A->>F: 执行 demiflow forge 命令声明/取得依赖与登记入口
        F-->>A: 返回命令执行与检查结果
        loop 每次命令执行或文件编辑
            A->>F: 经会话协议发起命令或文件编辑请求
            alt 违反工程边界或危险操作
                F-->>A: 拦截请求并返回受控命令指引
            else 合规操作
                F-->>A: 放行执行；源码或配置落盘后返回单文件快检诊断
            end
        end
        A-->>F: 完成本轮编辑
        F->>F: 核验受保护路径快照、固定候选并执行关联检查
        opt 要求独立评审
            F->>F: 在只读沙箱中调用独立评审 Agent 按需读取并评审同一候选
        end
        opt 有阻断且仍有预算
            F->>A: 向同一原生作者会话投递阻断反馈
        end
    end
    alt 工作台承载本轮
        F-->>W: 输出会话事件流并返回工程交付回执
        W-->>U: 经 SSE 展示会话过程、候选结论与覆盖范围
    else 终端开发
        F-->>U: 向终端输出会话过程与工程交付回执
    end
    opt 用户另行授权受管运行
        alt 工作流入口
            U->>F: 经终端或工作台提交编排、输入和各项目授权
            F-->>U: 返回编排身份，以下展示一个获准执行的节点
        else 工作台单项目入口
            U->>W: 选定入口、输入与预算，提交运行
            W->>F: 按项目授权提交运行请求
        else 终端单项目入口
            U->>F: 从终端提交项目运行请求
        end
        Note over U,E: 单项目 Run 的准备、启动与恢复
        opt 需核对运行能力
            F->>E: 查询执行模式、操作及版本
            E-->>F: 返回支持的能力、协议和平台版本，标明不支持项
        end
        F->>F: 核对项目权限与预算，封存程序、平台与环境、配置和输入输出引用
        F->>F: 绑定 run_id 和 attempt，工作流先登记子 Run 再启动 Supervisor 和业务进程
        F->>E: 业务进程绑定已准入的 attempt，按固定入口、环境、输入输出与总预算执行
        alt 工作流节点
            F->>F: 编排按已登记的子 run_id 和 attempt 跟踪该节点
        else 单项目请求
            F-->>U: 经原入口返回 run_id、attempt 与当前受理状态
        end
        opt 用户随后查询或显式等待
            U->>F: 经原入口按运行或编排身份与 attempt 查询
            F->>E: 读取指定 attempt 的执行、提交与清理记录
            E-->>F: 返回当前状态、已有提交及独立的原生清理状态
            F-->>U: 经原入口交付观察结果，已有产物时附固定引用
        end
        opt 用户显式请求取消或恢复
            U->>F: 向原负责方提交操作、运行或编排身份、预期 attempt 与适用的封存依据
            F->>F: 按项目核验授权与身份，编排按原绑定处理子 Run
            F->>E: 单项目 Run 按需提交原生控制请求或核验恢复依据
            E-->>F: 返回受理状态、恢复依据或拒绝原因
            F-->>U: 经原入口返回结果，退出与清理状态分别确认
        end
        opt 已委托运维
            F->>F: 读取原运行证据，按策略处置可确认的异常
            opt 需要诊断且已授权调用模型
                F->>A: 以受限运维身份提供脱敏事实与可用工具
                A-->>F: 提交诊断、证据引用或操作请求
                F->>F: 重新核验操作权限和运行身份
            end
            F-->>U: 返回处置回执、产物引用或需要决策的事项
        end
    end
```

| 总图阶段 | Forge 内部展开 |
|---|---|
| 开发会话启动与公开 SDK 查询 | [2.1.2.1](#2121-开发会话启动事中拦截与公开-sdk-查询) |
| 获取受管依赖与同回合导入 | [2.1.2.2](#2122-获取受管依赖与同回合导入) |
| 固定候选、独立评审与原作者返工 | [2.1.2.3](#2123-固定候选独立评审与原作者返工) |
| 单项目 Run 的准备、启动与恢复 | [2.1.2.4](#2124-单项目-run-的准备启动与恢复) |
| 工作流提交与子 Run 调度 | [2.1.2.5](#2125-工作流提交与子-run-调度) |
| 委托运维、故障处置与研发交接 | [2.1.2.6](#2126-委托运维与故障处置) |

## 2 分模块架构

### 2.1 Forge

研发与运维共用项目契约和运行环境，沿用一个 `demiflow forge` 命令入口。下文的 Operations（Ops）包含单项目运行、工作流编排、运维策略与 Agent 接入。Development 包含开发与独立评审。分工不要求增加同名包或转发层。

| 职责范围 | 持有的事实 | 对外交付 |
|---|---|---|
| Project | 项目声明、入口与参数、工作流定义、产物引用规则 | 已登记的定义、版本与绑定规则。声明不能授予资源或执行权限。 |
| Runtime | 环境解析、受限进程与会话生命周期、客户端适配 | 固定依赖、实际隔离能力、受限工具通道和会话事件。运行策略由调用方决定。 |
| Development | 业务改动、检查、测试证据、独立评审与交付 | 候选版本、入口、参数与覆盖范围。交付后无需保持开发会话。 |
| Operations | 应用封存、请求与授权记录、尝试、编排、监督及处置 | 运行身份、观测、处置结果与已核验产物。执行进度、Checkpoint 和提交取自引擎。 |

#### 2.1.1 子模块职责与边界

| 子模块 | 职责 | 边界 | 代码入口 |
|---|---|---|---|
| 项目契约与工程入口 `project / cli` | 定义业务目录角色、Flow 入口、参数绑定、工作流节点与产物引用。`flows/` 负责接线，`operators/`、`prompts/` 承载业务计算，`configs/`、`tests/` 保存参数与测试，`packages/` 按需容纳外部源码依赖。`notebooks/`、`data_tools/` 属于工作台数据页，Forge 对其豁免目录检查，但 Flow 与算子代码不得引用其中代码，静态接线也不得读取其中文件。 | 项目是用户资产，工程规则由 Forge 定义。`demiflow forge` 是终端和第三方开发 Agent 共用的唯一工程命令入口，可独立使用。`forge session` 管理单项目开发会话，`forge run` 管理单项目运行。顶层 `demiflow run --config` 消费封存的 PipelineBundleRef。 | [工程命令](../demiflow/forge/cli.py)、[项目契约](../demiflow/forge/project.py)、[工作流声明](../demiflow/forge/workflow.py) |
| 运行时：工程上下文 `runtime.context` | 提供开发与评审共用的项目事实、工程规则、固定输入表结构与当前公开 SDK 按主题/符号查询入口，并按角色组装编写规范或评审规范。 | 运行时正交子模块，同时服务 `development` 与 `review`，零反向依赖静态检查 AST 引擎。SDK 定义和版本归计算底座，调用方传递用户选择与真实项目事实，Forge 统一组装工程材料。第三方 Agent 按当前公开契约开发或审查；SDK 缺口应报告，不能用内部接口或旧示例猜测替代。 | [工程上下文](../demiflow/forge/runtime/context/)、[编写规范](../demiflow/forge/standards/pipeline-authoring.md) |
| 运行时：依赖与项目环境 `runtime.env` | 解析项目唯一依赖声明 `pyproject.toml`（`[project].dependencies` 声明 A 类可安装包，`[tool.demiflow.packages]` 声明 B 类源码包，内置单包内容与反向导入规则并提供 `vendor / remove / verify / list / install`）；绑定终端显式传入或 Workbench 已选定的同一个项目 Python，提供受限启动、精确源码加载及依赖快照。 | 运行时正交子模块，同时服务 `development`、`review` 与 `runs`。A、B 按各自声明生效，不要求为 A 类添加空 B 类表，不维护第二份声明锁或刷锁流程。B 类接纳具有合法名称与顶层 `__init__.py` 的 Python 源码包（含符合 PEP 420 的子目录），忽略 `__pycache__`，拒绝软链、权重、数据、归档、Notebook、二进制及反向导入业务或平台；上限为单文件 512 KiB、单包 256 文件/8 MiB、项目 16 包/512 文件/16 MiB。vendor 校验后发布受管副本，remove 删除项目内副本或解除 local_ref，保留外部原目录及无关变更。install 由受信操作者显式发起，只改选定的项目环境，不另建隐藏环境。既有共享源码沿兼容合同读取。业务操作需要 Python 时，解释器缺失或无效须在启动前报错，不回退到平台 Python；宿主主控使用宿主 Python，单包加载不将外部父目录加入 sys.path，也不代替 OS 文件权限。 | [依赖与环境](../demiflow/forge/runtime/env/)、[依赖契约与用法](forge-project-dependencies.md) |
| 运行时：会话沙箱 `runtime.sandbox` | 依项目契约、操作角色和授权上限推导并执行粗粒度 OS 读写及联网边界，负责命令包装器、受控宿主操作通道、模型通道与只读构图隔离进程。 | 普通开发按 OS 权限读取并屏蔽敏感路径，声明依赖不改变可见性。实施回合以项目根及沙箱私有临时区为 OS 写范围，项目外路径只读并屏蔽宿主敏感路径，支持空项目建目录、创建 pyproject.toml 和标准工具链原子写入；受控 `forge` 子命令经命令包装器按本轮授权更新。只读角色仅开放候选与获准范围只读访问。一般联网默认关闭，与模型通道分别授权；模型接入显式选择代理或直连通道，直连仅开放本次所需凭据。vendor/remove 离线执行，包更新在下一条 Python 命令生效。可信本地模式显式选择，watch 仅观察变更。Linux 后端由用户与网络命名空间加 Landlock、seccomp 组成，无 PID 命名空间：项目外写入、创建与删除始终拒绝；截断在 Landlock ABI ≥ 3 时由 Landlock 拒绝，更早内核由 seccomp 拒绝（不分路径，项目内按路径截断同样被拒，ftruncate 不受影响）；项目外权限、属主、时间戳与扩展属性不受管（Landlock 无法表达），能力报告如实标明；项目内跨目录改名与链接需 Landlock ABI ≥ 2（内核 ≥ 5.19），否则报 EXDEV；向宿主进程发信号仅在 ABI ≥ 6（内核 ≥ 6.12）时隔离，任何内核都禁止 `kill(-1)`。以 root 运行时这些缺口覆盖全部 root 所属文件与进程，建议以普通用户运行平台。 | [运行时沙箱](../demiflow/forge/runtime/sandbox/) |
| 运行时：第三方 Agent 适配 `runtime.agents` | 封装不同第三方 Coding Agent 客户端的可执行文件探测、版本准入、私有运行目录、模型通道桥接、通信协议与事件流归一化，向 `runtime.session` 提供统一的客户端驱动接口。 | 全平台唯一感知具体第三方 Agent 客户端差异的子模块，按注册表插件化扩展新客户端并显式声明各自能力（如会话恢复、上下文压缩、事前审批拦截）。仅由 `runtime.session` 调用，其余所有模块不接触具体客户端名称、配置路径或私有协议。 | [Agent 适配层](../demiflow/forge/runtime/agents/) |
| 运行时：受管会话原语 `runtime.session` | 唯一对接 `runtime.agents` 与 `runtime.sandbox` 的最小 Agent 会话执行原语：依调用方陈述的授权事实（写入范围、受保护路径、额外可读路径、项目类型与阶段、限额）生成开发、评审或受限运维的沙箱规格、模型通道与代理环境并启动客户端，负责子进程启停与孤儿孙进程收割、跨轮保活或单次即用即关交互、控制指令转发、超时整组进程回收与标准归一化事件流。 | 不持有 Web 待命预热池、项目写锁或业务检查与评审规则，支撑 `development`（长持多轮会话）、`review`（单次只读会话）及按需运维诊断。每个会话由专属子收割者持有调用方的执行单元租约，确认收割整棵进程树后才退出，开发、评审和运维诊断会话都纳入本轮单元，租约释放即证明本轮进程均已停止。复用已有句柄时核对项目、角色、环境及实际权限指纹。 | [会话原语](../demiflow/forge/runtime/session/) |
| 开发与静态检查 `development` | 编排单项目业务开发与交付闭环，持有单项目写互斥租约、事中受保护路径拦截与轮末字节快照守卫，内含静态检查 `check`（提供写后单文件快检及导入边界、依赖引用、Flow 接线与目录角色全量静态检查），组织候选固定、触发 `review`、同会话打回返工与签发交付回执。 | 终端和 Workbench 共用同一开发接口，重叠项目根写入互斥，清理未确认时保留所有权与租约；项目内 packages/、.forge/、.env* 及工程控制文件由事中拦截与轮末字节快照守卫保护。`demiflow forge check` 可独立触发静态检查。业务使用公开 SDK 和已声明包的普通 import，禁止平台内部及跨项目直接导入；诊断定位到声明项或源码行并覆盖缺失、非法、孤立、撞名、子模块、业务导入和 A 类版本，TYPE_CHECKING 与 ImportError 仅豁免缺失诊断，未传项目 Python 可静态检查并标明环境未核验。讨论回合无业务改动时仅按显式请求评审；实施交付须有符合需求的候选或已核实的既有结果，轮末有阻断且仍有预算时经 `runtime.session` 直接向同一原生作者会话投递反馈返工。业务测试归项目，运行准入归 `runs`。 | [开发与静态检查](../demiflow/forge/development/)、[工程导入规则](../demiflow/forge/project_rules.py) |
| 独立评审 `review` | 对照需求和固定候选审查业务实现、依赖来源与用途，核对引用、覆盖范围和阻断项，签发与候选绑定的回执。 | 复用 `runtime.context`、`runtime.env` 与 `runtime.session` 的单次只读会话能力（`role='readonly'`），支持配置任意已接入 `runtime.agents` 的第三方 Coding Agent，在只读沙箱中按需读取候选源码、配置与公开 SDK 契约。初轮输入含需求、评审规范、变更清单、`development` 检查摘要、保留行号的脱敏 TOML 与包名、来源、文件数、字节数和树哈希摘要；核查外部包引入合理性及业务代码夹带风险，不将摘要当成第三方源码全文审查。声明原文与包树哈希计入 evidence_id。引用核对文件、前后版本、行号和摘录，空文件按对应版本举证。候选变化须重核：evidence_id、需求、评审规则、评审指南、观察摘要与评审者均未变且上次结论为通过时沿用原结论并标明 `reused_from`，任一项变化即重新评审；旧回执可查，评审进度（`review.progress`）与结论交给 `development`。 | [独立评审](../demiflow/forge/review/)、[候选取证](../demiflow/forge/source_snapshot.py)、[评审指南](../demiflow/forge/standards/pipeline-review.md) |
| 单项目受管运行 `runs` | 独立管理单项目的应用封存、幂等请求、槽位租约与设备配额、启停、恢复及产物和训练对账。 | Forge 是单项目受管 Run 的唯一控制方，终端和 Workbench 操作同一 run_id。prepare 按 request_id 去重，首次启动核验声明、源码和环境，秘密只存引用。后续操作核对授权、run/attempt、操作身份及适用的预期版本、期限与封存摘要，恢复核验原环境、剩余预算、前次清理及原生恢复依据。外部包升级后仍读原封存，依据不足时保留旧结果可读并提示新开运行。解释器与包加载归 `runtime.env`，原生执行、检查点与提交归底座。Workbench 注入授权和索引回调。 | [Run 生命周期](../demiflow/forge/runs/manager.py)、[运行授权](../demiflow/forge/runs/authority.py)、[受管命令](../demiflow/forge/runs/cli.py)、[PipelineBundleRef 入口](../demiflow/cli.py) |
| 工作流编排 `workflows` | 校验编排声明，管理本项目或跨项目编排的 `wf_run_id`、编排 attempt、节点依赖、`$from` 解析与子 Run 引用，提供 `demiflow forge workflow` 命令和 Agent 可用的 `workflow.*` 操作。 | Forge 是编排运行的唯一控制方，终端、Agent 和 Workbench 操作同一 `wf_run_id`。其他项目在编排文件中以绝对路径或相对本项目根目录的路径声明，解析后须为 Forge 项目，不经过符号链接、隐藏目录或系统目录。宿主只决定所涉项目的权限与运行授权，不改变路径指向：独立终端使用本地可信授权，Workbench 注入登记表授权。受管 Agent 只能使用宿主明确委托的操作。每个子 Run 经 `forge.runs` 按其项目授权提交。权限与恢复边界见 [2.1.3](#213-运维与-agent-授权)。 | [编排管理](../demiflow/forge/workflows/manager.py)、[项目路径与宿主](../demiflow/forge/workflows/projects.py)、[编排调度](../demiflow/forge/workflows/orchestrator.py) |
| 运维策略与守护 `operations` | 针对被委托的 Run 或 Workflow 观察进展，按授权执行有限处置，报告结果或升级给用户。 | 守护独立于单次 attempt 的 Supervisor。只通过运行和编排的正式操作读写，不依赖模型。 | [运行上下文](../demiflow/forge/runs/context.py)、[Supervisor](../demiflow/forge/runs/worker.py)、[编排状态](../demiflow/forge/workflows/store.py) |
| 运维 Agent 接入 `operations` | 为诊断会话提供运行事实、操作规范和有限工具。 | 使用 `runtime.session`，只传递本次委托允许的操作。Agent 的判断不产生权限、执行结果或恢复证明。 | [Run 工具](../demiflow/forge/runs/tools.py)、[Workflow 工具](../demiflow/forge/workflows/tools.py)、[受管会话](../demiflow/forge/runtime/session/contracts.py) |

**子模块依赖关系**

终端和工作台按操作选用研发、Run、Workflow 或受托运维入口。手动控制直接交 Run 或 Workflow。受委托动作还须经过运维策略。Run 和 Workflow 只接收核验所需的授权事实，不反向依赖策略或守护。只有需要模型诊断时才建立受限会话。图中省略宿主对共享能力的直接调用，允许范围见图下规则。

```mermaid
flowchart TB
    HOST["终端 forge.cli 或 Workbench"]
    subgraph DEVAREA["Development 研发"]
        DEV["development<br/>check · guard · sessions"]
        REV["review"]
    end
    subgraph OPS["Operations 运维"]
        OPA["运维 Agent 接入"]
        POL["运维策略与可选守护"]
        WF["workflows"]
        RUNS["runs"]
        OPA --> POL
        POL --> WF & RUNS
        WF --> RUNS
        POL & WF & RUNS --> GRANT["delegation · 宿主授权回执"]
    end
    subgraph RT["Runtime"]
        SES["session<br/>唯一组装处"]
        AG["agents"]
        SBX["sandbox"]
        ENV["env"]
        CTX["context"]
    end
    PRJ["Project · 项目契约"]
    BASE["通用基础"]
    HOST --> DEVAREA & OPS
    DEV --> REV
    DEVAREA --> SES & CTX & ENV
    OPA --> SES
    RUNS --> ENV
    SES --> AG & SBX
    SES --> ENV
    ENV --> SBX
    CTX --> ENV
    RT --> PRJ
    PRJ --> BASE
```

- [架构守卫](../tests/test_architecture_boundaries.py)约束单向无环依赖。研发、运维和运行环境均可直接使用项目契约和通用基础（`io`、`schema`、`wire`、平台事实、静态分析库）。项目层与通用基础不导入各自上层，项目层内部无导入环。`forge.runtime` 只作命名空间。
- `runtime.agents` 只由 `runtime.session` 使用。Agent 会话的组装（沙箱规格、模型通道、代理环境、启动客户端）只在 `runtime.session` 内完成。运维领域只有 Agent 接入可调用 session。策略、守护、Run 和 Workflow 不导入会话、客户端或研发实现。
- `runtime.sandbox` 在 session 之外只供 `runtime.env` 的受限启动与只读构图、`forge.cli` 在沙箱内回调宿主控制通道与读取 input 使用；`runtime.agents`、`runtime.context`、`runs` 与 Workbench 不直接使用 sandbox。
- Workbench 通过对应领域使用会话、单项目运行与编排，可直接使用 `runtime.env` 与 `runtime.context` 的公开接口，并读取 `review` 的评审报告事件；不直接使用 `runtime.session`、`runtime.agents`、`runtime.sandbox`。
- `runtime` 子模块之间的依赖仅限图中所示。session 使用 env 取得项目 Python、转发受限会话中的 `demiflow forge dep`（需要会话私有的 HOME、临时区与可读范围）。env 使用 sandbox 执行受限启动与只读构图。context 使用 env 读取依赖声明作为评审证据。
- 研发与运维不互相导入。检查、测试绑定与预览共用项目参数绑定和 `runtime.env` 的只读构图能力。已提交的输入由原负责方按授权解析成固定引用传入。只读解析不创建 Run、不取得执行额度，正式提交仍由 `runs` 核验有效输入、计划与写入权限。

#### 2.1.2 子模块时序图

##### 2.1.2.1 开发会话启动、事中拦截与公开 SDK 查询

展开总图中的“开发会话启动与公开 SDK 查询”阶段。[1.3 端到端时序图](#13-端到端时序图)

```mermaid
sequenceDiagram
    participant U as 终端或 Workbench
    participant D as Forge development（含 check 与守卫）
    participant C as runtime.context
    participant M as runtime.session
    participant S as runtime.sandbox
    participant A as 第三方开发 Agent（业务作者）
    U->>D: 提供用户任务、项目事实、本轮授权与模型通道配置
    D->>C: 组装作者角色工程上下文与本轮授权
    C-->>D: 返回共性项目事实、Skill、编写规范和渐进式 SDK 查询入口
    D->>M: 获取项目写租约后请求启动或复用会话句柄，并注册拦截与写后回调
    M->>S: 提供项目、作者角色和授权上限
    S-->>M: 返回实际隔离能力与启动配置，或无法满足边界的原因
    alt 满足本轮角色与权限边界
        M->>A: 关闭内层冲突沙箱，经 runtime.agents 适配启动或续接原生会话并交付工程材料
        A->>C: 调用 forge context 查询项目规范和 SDK 目录
        C-->>A: 返回适用规范与当前 SDK 的公开符号索引
        A->>C: 用 forge context 提交项目根和选定的公开符号
        C-->>A: 返回签名、返回契约与来源，或符号查询错误
        Note over A,C: 查询示例 demiflow forge context --root . --api demiflow.data:Dataset.fit
        loop 编码与命令调用期间
            A->>M: 经会话协议发起命令或文件编辑请求
            alt 违反工程边界或危险操作
                M-->>A: 经 development 拦截回调打回并返回受控命令指引
            else 合规操作
                M->>D: 放行执行并在源码/配置落盘后触发写后回调
                D-->>M: 执行单文件快检（check）返回诊断
                M-->>A: 返回执行结果与快检诊断
            end
        end
    else 无法满足隔离条件
        M-->>D: 报告具体隔离缺口
        D-->>U: 报告具体缺口，不以受限会话已启动作答
    end
```

##### 2.1.2.2 获取受管依赖与同回合导入

展开总图中的“获取受管依赖与同回合导入”阶段。[1.3 端到端时序图](#13-端到端时序图)

```mermaid
sequenceDiagram
    participant A as 第三方开发 Agent
    participant S as runtime.sandbox 命令包装器与受控通道
    participant E as runtime.env（依赖声明与项目 Python）
    A->>A: 编辑 pyproject.toml 声明 A 类依赖或 local_ref / vendored 包
    opt 声明为 vendored
        A->>S: 用 forge dep vendor 指定已声明包和来源
        S->>E: 核验本回合授权后传入包名、来源和读范围
        E->>E: 按单包内容与反向导入规则核验文件项、总字节与树哈希，核对声明后发布受管副本
        E-->>S: 返回包名、受管路径与校验摘要，或失败原因
        S-->>A: 报告命令完成或失败
    end
    A->>S: 启动下一条 python 或 pytest
    S->>E: 启动选定的显式项目 Python
    E->>E: 按当前声明与有效范围解析精确文件清单并安装单包加载器
    E-->>A: 按清单导入获准的模块
```

##### 2.1.2.3 固定候选、独立评审与原作者返工

展开总图中的“固定候选、独立评审与原作者返工”阶段。[1.3 端到端时序图](#13-端到端时序图)

```mermaid
sequenceDiagram
    participant U as 终端或 Workbench
    participant A as 第三方开发 Agent（原作者）
    participant M as runtime.session
    participant D as Forge development（含 check 与快照守卫）
    participant R as Forge review（经 runtime.session 启动只读评审 Agent）
    loop 直至通过门禁或耗尽返工预算
        A-->>M: 完成本轮编辑，返回答复
        M-->>D: 交付本轮会话输出
        D->>D: 比对受保护路径字节快照并还原未授权改动，固定候选执行静态检查（check）
        opt 策略要求独立评审
            D->>R: 传入需求、固定候选、检查摘要与上次结论
            alt 证据、需求、规则、指南、观察与评审者均未变且上次通过
                R-->>D: 沿用上次结论并标明 reused_from，不启动评审会话
            else 任一项变化或上次未通过
                R->>R: 结合 runtime.context 与 runtime.env 脱敏依赖摘要，在纳入本轮执行单元的只读会话中按需读取候选与查询公开 SDK
                R-->>D: 返回核实后的引用、阻断项、evidence_id 与覆盖范围
            end
        end
        D->>D: 汇总核验候选和证据
        opt 有已核实阻断且可返工
            D->>M: 向同一原生作者会话投递阻断反馈
            M->>A: 继续同会话返工
        end
    end
    D-->>U: 记录并交付最终结果、覆盖范围或未覆盖项
```

##### 2.1.2.4 单项目 Run 的准备、启动与恢复

展开总图另行授权的运行阶段，包含中断后的显式恢复。[1.3 端到端时序图](#13-端到端时序图)

```mermaid
sequenceDiagram
    participant H as 终端或 Workbench
    participant W as Forge runs
    participant P as 业务项目 Run 记录与封存
    participant S as 宿主 supervisor
    participant B as 业务 Python
    participant E as 引擎运行与只读历史接口
    H->>W: 提交运行或恢复请求、项目授权及请求身份
    alt 首次启动
        W->>P: prepare 按 request_id 固定入口、程序、依赖、环境、输入及预算
        P-->>W: 返回 run_id、封存引用与请求回执
        W->>W: 核验当前声明、B 类包、A 类环境与操作授权
    else 恢复中断的原 Run
        W->>P: 按 run_id 和预期 attempt 读取原封存及清理记录
        P-->>W: 返回原始字节、环境身份和上次 attempt 的状态
        W->>E: 按原运行身份查询已有提交与可用的恢复依据
        E-->>W: 返回原 attempt 的已知事实，标明缺失或不兼容项
    end
    alt 身份、封存、环境、预算与前次清理均满足本次准入
        W->>P: 绑定本次 attempt，恢复时登记后续 attempt
        W->>S: 启动已准入的 attempt
        S->>B: 经 env 以选定解释器启动封存入口
        B->>E: attach 已有 attempt，执行业务入口的 action
        E-->>P: 在原生 RunJournal 登记检查点、提交和执行事实
        W-->>H: 返回 run_id、attempt 与实际受理状态
    else 缺失、不兼容或前次退出未确认
        W-->>H: 拒绝启动并说明原因，保留已有结果可读
        Note over H,W: 恢复依据无法补足时提示新开运行，不混用当前源码重算原 Run
    end
    opt 独立读取历史
        W->>P: 按 run_id 与 attempt 读取应用记录
        P-->>W: 返回封存引用、请求回执与宿主清理状态
        W->>E: 通过只读历史接口指定 attempt 和查询范围
        E-->>W: 返回有界日志、指标、节点映射及新鲜度
    end
```

##### 2.1.2.5 工作流提交与子 Run 调度

终端（`demiflow forge workflow`）、Agent（`workflow.*`）或 Workbench 工作流入口发起，各节点复用 Forge 单项目 Run。其他项目的路径只写在编排文件里；宿主只决定所涉项目能做什么、由哪种运行授权执行。[2.1.2.4 单项目 Run 的准备、启动与恢复](#2124-单项目-run-的准备启动与恢复)

```mermaid
sequenceDiagram
    participant H as 终端或 Workbench 宿主
    participant F as Forge workflows
    participant O as 编排调度进程
    participant R as Forge runs
    H->>F: 提交请求身份、编排与输入，附上宿主授权
    F->>F: 校验声明与节点依赖，按路径解析其他项目并核对均为 Forge 项目
    F->>H: 核验所涉每个项目的运行权限
    H-->>F: 返回当前授权或拒绝原因
    opt 指定复用已成功的子 Run
        F->>R: 核验子 Run 的 attempt 和已提交产物
        R-->>F: 返回可复用的固定产物
    end
    F->>F: 按请求身份去重，固定输入与复用节点，登记 wf_run_id 与编排 attempt
    F->>O: 启动本次编排，传入宿主授予的提交与停止授权
    loop 对依赖已满足的待执行节点
        O->>F: 以已确认的上游产物解析下游参数中的 $from
        F-->>O: 返回固定的参数和绑定
        O->>R: 先记录节点请求身份，核验项目授权后准备子 Run
        R-->>O: 返回子 run_id、attempt 与准备回执
        O->>R: 登记子 Run 绑定后按该身份启动
        R-->>O: 返回本次受理状态
        opt 子 Run 成功
            O->>R: 按该 attempt 读取提交产物
            R-->>O: 返回可供后续节点使用的固定引用
        end
    end
    opt 恢复原工作流
        H->>F: 提交原编排身份、预期 attempt 与当前授权
        F->>F: 核对各项目授权、原请求、节点绑定和取消意图
        F->>R: 按原有子 Run 身份查证活动状态、提交和可恢复性
        R-->>F: 返回各项事实或未决原因
        F-->>H: 返回获准继续的编排 attempt 或阻断原因
        Note over F,R: 活动节点接回，成功节点核验复用，中断节点只按原身份继续
    end
```

##### 2.1.2.6 委托运维与故障处置

以单项目运行为例。图中 Agent 的消息均经 Forge 运维接入与受管通道传递。手动入口见 [2.1.2.4](#2124-单项目-run-的准备启动与恢复)。Supervisor 只管本次 attempt。可选的 Forge 守护进程在该 attempt 之外工作，即使对话结束也能按委托继续观察。未开启守护时，用户仍可随时查询、对账和显式恢复。

```mermaid
sequenceDiagram
    participant H as 终端或 Workbench
    participant O as Forge 运维策略
    participant R as runs
    participant E as 引擎公开接口
    participant A as 受限运维 Agent
    participant D as Forge 研发
    H->>O: 指定项目、Run、允许动作、有效期和限额
    O->>R: 按指定 attempt 读取状态和监督记录
    R->>E: 读取进度、提交与可用恢复依据
    E-->>R: 返回已记录事实、覆盖范围与未知项
    R-->>O: 返回带来源和时间的事实，标明缺失项
    alt 有进展或已知等待
        O-->>H: 报告进度或等待原因
    else 正常结束
        O-->>H: 分别报告终态、目标提交、清理与用量
    else 已知技术故障或疑似中断
        opt 有未决事实且另获对账授权
            O->>R: 按原身份执行 reconcile
            R->>R: 核实原监督进程及业务进程的存活状态
            R->>E: 核验原生资源归还、未决提交及原结果
            E-->>R: 返回原生执行和提交证据
            R-->>O: 返回已确认状态与阻断原因
        end
        alt 已授权续跑且满足全部恢复条件
            O->>R: 原 run_id、摘要和预期 attempt 请求 resume
            R->>R: 锁内重核授权、取消、预算和恢复条件
            R-->>O: 返回实际 attempt 与启动状态或拒绝原因
            O-->>H: 记录回执，后续按该 attempt 验证进展与结果
        else 不满足或证据冲突
            O-->>H: 保留原运行，列出未决事项
        end
    else 业务失败或证据不足
        O-->>H: 给出诊断所需证据引用
    end
    opt 需要模型判断且另有诊断授权
        H->>A: 请求诊断，限定证据范围与角色权限
        A->>O: 经受控工具请求查询或允许的动作
        O-->>A: 核验后返回事实、处置回执或拒绝原因
        A-->>H: 交付有证据的结论或研发修复建议
    end
    opt 需要修改代码且收到开发授权
        H->>D: 交付原版本、失败位置与脱敏证据
        D-->>H: 交付独立核验的新候选和回执
        Note over H,O: 新版本另行准入，原运行及其证据保持不变
    end
```

#### 2.1.3 运维与 Agent 授权

**委托范围。** 用户可以只问“这次运行为什么慢”，也可以委托“在原预算内，技术故障最多自动续跑一次”。前者只读，后者只对选定运行生效。守护与模型诊断分别授权，默认关闭。程序处理确定性事件，只有需要判断时才调用 Agent。手动操作、Agent 请求和守护动作共用同一套 Run 或 Workflow 准入与回执。

[终端和工作台用法](forge-cli.md#诊断与守护)对应同一个 [受限诊断入口](../demiflow/forge/operations/diagnosis.py) 和 [委托策略](../demiflow/forge/operations/supervision.py)。[宿主回执](../demiflow/forge/delegation.py) 仅记录授权及操作身份，不导入策略、Run 或 Workflow。[本机守护](../demiflow/forge/operations/watch.py) 按需运行，执行事实仍由 [Run](../demiflow/forge/runs/manager.py) 和 [Workflow](../demiflow/forge/workflows/manager.py) 各自维护。

##### 2.1.3.1 先看事实，再决定动作

使用 [`runs.context`](../demiflow/forge/runs/context.py) 的 `query` 和 `snapshot`。保留 `forge run context` 和 `run.show`，编排从 `workflow.status` 下钻到指定子 Run。按需取日志和明细，不重复装载全图。每组事实附身份、来源、采样时间、覆盖范围与缺失原因，多次读取标明版本差异。

| Agent 需要回答的问题 | 谁提供什么 | 判断边界 |
|---|---|---|
| 正在看哪次运行 | Run 提供项目、入口、封存摘要、`run_id`、所选及当前 `attempt`、状态版本。编排再提供 `wf_run_id`、编排 attempt、节点和子 Run 身份。 | 用户可选运行记录。多个候选无法区分时先列出，禁止按“最近一次”执行变更。 |
| 还在工作吗 | Supervisor 提供进程与资源事实，Engine 通过[只读接口](../demiflow/execution/host/inspection.py)提供可观测的节点进度、在途请求、等待原因、最近进展和错误。 | 区分执行缓慢、限流、背压、等待资源、进程退出和观测中断。没有新日志、采样过期或单次读取失败均不能证明死锁。 |
| 还剩多少预算 | Run 提供累计时间、输出用量、资源峰值及限额，Engine 提供可核实的请求消耗和上限。 | 分开报告预留、实际用量和剩余额度。费用无可信计价依据时标为未知，诊断模型单独限额。 |
| 能否安全继续 | Engine 提供按算子确认的进度、状态与原结果可用性、未决请求和写入回执。Run 汇总退出、清理、记账、环境及授权。 | 分开显示已计算、已确认和目标已提交。只读判断给出阻断项、允许申请的动作及证据，最终准入仍由执行入口重核。 |
| 结果可以使用吗 | Run 按 attempt 核验目标版本、提交回执和产物引用。Workflow 核实节点依赖、复用来源与下游绑定。 | 成功、部分提交、无写入效果和结果未知分别报告。运行完成不证明业务质量达标。 |

沿用上下文的字节、读取次数和时间预算，日志按 attempt 分页，快照按版本增量读取。底座缺少的事实只经公开只读合同补齐。禁止直接解析私有账本、扫描中间数据或为了诊断触发 Checkpoint、业务代码、对账或重试。摘要缺失时提供有界的下一步查询。

##### 2.1.3.2 工具和权限

沿用 [`run.*`](../demiflow/forge/runs/tools.py) 与 [`workflow.*`](../demiflow/forge/workflows/tools.py) 的参数、前置条件、影响与重试说明。Agent 经 `demiflow forge` 和受控宿主通道调用，CLI、Web、Agent 共用同一操作实现。工具描述不授予权限。

| 动作 | 现有宿主权限 | 委托范围及强制约束 |
|---|---|---|
| 查询、诊断 | `read` | `list`、`show/status`、`logs`、`workflow.validate` 及运行上下文、请求回执只读。仅返回授权范围内的脱敏投影。 |
| 停止 | `run_control` | `cancel` 只针对指定 attempt。先持久记录停止意图，阻止后续自动续跑，再确认退出、清理和用量。 |
| 对账 | `run_control` | `reconcile` 单独委托，限原请求或 attempt。允许核实并登记既有结果、完成受管清理，不得启动计算。 |
| 原运行续跑 | `run_submit` | `resume` 需原身份、原封存及剩余预算。委托只允许继续原工作，不含新建运行、变更输入、扩大预算或覆盖新目标。 |
| 新建、重跑 | `run_submit` | `run.prepare`、`run.start`、`workflow.run` 和指定节点重跑需单独明确授权，绑定版本、参数、输入输出、重算范围和预算。覆盖写还要核对目标权限与预期版本。 |
| 保留结果为输入 | `attach` | 走原有显式入口，核验项目、产物和固定版本。查看结果不附带此权。 |

- **宿主授权。** 有效范围取宿主上限、当前项目权限与本次委托的交集。委托绑定主体、目标、允许动作、有效期和限额。用户可在原入口查看或撤销委托，撤销后业务照常运行。委托控制权归受信宿主，项目文件与 Agent 都不能签发委托。缺失、撤销、过期或身份冲突时拒绝新动作。跨项目读取与操作逐项目复核，尤其在子任务对账前。不可用旧封存的授权快照代替当前权限。
- **受管 Agent。** 通过 `runtime.session` 复用只读隔离和受控宿主回调。运维使用独立的受限会话目录，只能经工具取得脱敏事实，不继承评审的源码或输入读取权限。宿主绑定目标并筛选工具，执行端再次验证，不能回退到可信终端的 `LocalAuthority` 或 `LocalHost`。不向 Agent 开放宿主命令执行、进程控制、平台密钥或项目与运行目录的写权限。日志、模型输出和业务内容只作证据。隔离达不到要求时不开放该能力。
- **职责切换。** 开发会话保留小样本测试权限，正式运行另行授权。运维会话不能改代码、装包、删历史、调高限额或自批权限。角色改变时重新绑定权限与隔离环境，不复用原有高权限句柄。Agent 不可用时，原运行、手动控制和已授权的确定性处置继续工作。

##### 2.1.3.3 运行控制和恢复

**控制权归属。** `runs` 管单项目应用生命周期，`workflows` 管编排和子 Run 关系。守护只提交与用户相同的控制请求。Forge 负责应用进程监督及项目配额。原生执行租约、物理资源退出、算子进度、原结果补发和目标提交由[计算底座](#23-计算底座engine--sdk)按原合同确认。守护不调度分区、不挑选 Checkpoint、不发起全图保存，也不另记一份执行账。独立 SDK 继续使用 `Dataset.run`。

1. **确定操作对象。** 新建请求在副作用前固定请求身份与参数摘要。同一身份同一输入返回原回执，输入不同拒绝。已有运行用项目、运行标识、预期 attempt 与适用的封存摘要。执行端在原锁或事务内重核当前身份、授权和取消意图。失败返回稳定错误码、未决项和可重试条件，禁止解析异常文案决定下一步。迟到请求不能追随新 attempt。
2. **先消除不确定性。** 超时或断线先查原请求与运行。需要写入修正时单独对账。若续跑已产生下一次 `prepared`，核验后只启动该次。进程存活、退出未证实、用量未结清、外部付费或发布结果不明时禁止盲目启动、重复调用或释放占用。
3. **限定续跑。** 只对已确认的技术中断或明确可恢复的故障自动继续。原运行已停止、资源与清理已确认、原封存与恢复材料兼容、累计预算有余且授权仍有效，才允许在原 Run 上推进 attempt。取消意图优先，包括退避期间和准备后启动前。用户主动停止后只能在原入口允许恢复且另有明确授权时显式续跑。
4. **区分编排层次。** 工作流子 Run 的自动处置只由所属编排发起，守护只管理顶层委托。恢复编排时逐项核对原项目、节点、子 Run 和 attempt。接回仍在执行的子任务，复用已验证的成功产物，按原身份继续中断任务。未启动节点按原授权首次提交。无法证明是否已启动时先查原回执。不能续跑就报告阻断，禁止转为新建或悄悄跳过。
5. **有界监督。** 仅观察仍有委托且处置未完成的顶层运行，按变化读取，空闲退避。同一目标只允许一方发起自动处置。原负责方在同一受控转换中核验停止意图、登记操作身份并扣减自动续跑次数，重复请求不重复扣减。恢复编排、子 Run 或守护自身时都从原记录核对已用次数、期限和累计预算，不能随 attempt 重置。临时资源不足时限次退避，达到上限或权限失效时停止自动动作并告知宿主。守护退出不取消业务，单机守护不承诺主机失联后跨机接管。

**处置回执与交接。** 沿原请求和运行记录关联操作主体、策略或授权依据、证据引用、动作、前后身份、实际结果和未决事项。分别确认已受理、已启动、恢复后有进展、执行终态、产物核验、资源清理与用量。需要改代码时，经宿主向研发交付原版本、失败位置与脱敏证据。研发独立完成检查、测试和评审。新版本经授权新建运行，按固定版本复用获准产物，禁止改写原封存或把新代码混入原运行。

### 2.2 Workbench（可选）

#### 2.2.1 子模块职责与边界

| 子模块 | 职责 | 边界 | 代码入口 |
|---|---|---|---|
| 项目登记 `projects` | 保存用户目录引用、选定的 Python 与操作授权，按本次操作传给 Forge。 | 项目发现、登记和操作授权分别核验，Web 授权受服务上限约束。文件可见性与可写路径由 Forge 沙箱推导，Workbench 不扫描目录生成写权限。依赖采用项目声明，旧登记继续可读，无需额外目录白名单或摘要审批。 | [项目登记](../demiflow/workbench/projects/registry.py) |
| API 与传输 | 管理 HTTP 认证、路由、序列化、流式连接与取消传递。 | 路由调用所属领域的操作，状态变更归该领域。 | [API](../demiflow/workbench/api.py) |
| Web 界面 | 提供顶部项目切换、Pipeline 开发与运行、数据分析和文档阅读入口，共享选择、响应式布局与错误提示。 | 算子图、源码、配置、历史和日志按所选对象读取。数据页以原生 Jupyter 的文档、Cell 和输出及左侧数据字典为中心；布局不另造执行或工程契约。 | [Web 入口](../demiflow/workbench/web/app.js) |
| 通用展示组件 | 依固定引用呈现表格、消息、文本、代码、JSON、HTML、图像和音视频，处理不可信内容、分页、缩放、展开与订阅。 | 答案、数据修改与运行控制由对应领域持有。 | [展示组件](../demiflow/workbench/web/workbench-presentation.js) |
| 开发会话 `conversations` | 持有项目会话列表、展示缓存、用量统计、跨进程宿主转发、真人后续消息队列、热连接池预热调度（`prewarm`）、全局模型设置与 HTTP/SSE 流式推送。 | 待命预热池（`prewarm`）的空闲句柄缓存、淘汰与配置变更失效重建由 `conversations` 调度；会话请求与执行能力描述、会话句柄启动、开发回合、消息投递、`steer`、取消、压缩、审批回传与返工闭环统一委托 `forge.development`（底层由 `forge.runtime.session` 承载），Workbench 不直接调用第三方开发 Agent。停放的待命会话进程仍存活时继续持有该项目写者身份，空闲超过 600 秒由预热池回收后释放。人工队列仅保存待执行的真人后续消息。会话、算子内 Agent 和 Pipeline attempt 各用原身份。 | [会话服务](../demiflow/workbench/conversations/service.py)、[会话存储](../demiflow/workbench/conversations/store.py)、[全局设置](../demiflow/workbench/conversations/global_settings.py) |
| 预览与算子图 `worker / graph` | 固定表输入，调度只读业务子进程构图，关联算子、参数与源码。 | 控制进程使用宿主 Python。业务预览统一通过 `forge.runtime.env` 使用显式项目 Python，在解释器启动配置生效前施加隔离。既有 `shared-sources.json` 与 `DEMIFLOW_WORKBENCH_SHARED_SOURCES` 沿原合同使用，包名冲突须报告。 | [预览调度](../demiflow/workbench/worker.py)、[算子图](../demiflow/workbench/graph/preview.py) |
| 受管运行入口 `runs` | 持有多项目授权、历史索引接入、HTTP 与视图，展示单项目 Run 的状态、attempt、产物与历史。 | Web 和 `demiflow workbench run` 按入口核验调用方的当前授权，将单项目操作统一委托 `forge.runs`。通用运行事实由 Forge 汇总，Workbench 只维护视图和传输。用户委托运维时交给 Operations，界面关闭不改变委托。运行 supervisor 使用宿主 Python。Forge 从项目记录重建 `.forge/index.sqlite`，Workbench 读取索引。 | [运行授权](../demiflow/workbench/runs/authority.py)、[产品视图](../demiflow/forge/runs/context.py)、[项目索引](../demiflow/forge/index.py) |
| 工作流编排入口 `workflows` | 持有多项目授权、HTTP 与视图，展示编排图、`wf_run_id`、attempt 与子 Run。 | Web 按入口核验调用方的当前授权，并核对编排涉及的每个项目目录均已登记且有权限，把编排操作统一委托 `forge.workflows`；不解析项目路径、不调度、不存运行记录，也不提供命令行。调度进程由 Workbench 入口启动，以加载其授权实现。 | [登记授权与作者目录](../demiflow/workbench/workflows/resolver.py)、[调度进程入口](../demiflow/workbench/workflows/launcher.py) |
| Notebook `notebooks` | 复用原生 Jupyter 的文档、已存输出、内核连接与 Cell 执行。文档版本、内核代际及单格执行各有身份。 | 文档可脱离内核保存重开，编辑与运行按项目权限分别控制。Jupyter Server 使用宿主 Python，内核直接使用 `projects` 登记的显式项目 Python；每次启动、重启或切换内核时，由项目登记经 `forge.runtime.env` 核验依赖声明并固定已声明源码包快照，内核可 import 项目源码与已声明包，Notebook 模块本身不导入 Forge。内核环境变量按白名单传递；只读内核设置已下线，仍登记为只读的项目启动内核时明确拒绝。AI 卡片助手已下线；数据工具面板只读列出平台工具与项目数据工具，项目数据工具以名为 `data_tools` 的 B 类源码包维护。读取数据不授予写数据权限。 | [Notebook 服务](../demiflow/workbench/notebooks/service.py)、[内核启动](../demiflow/workbench/notebooks/kernel_launcher.py) |
| 查询与统计 | 持有 SQL、参数、固定表绑定、查询操作、取消与有界结果。 | 直接通过通用存储与查询库读取开放表文件执行有界查询，独立于 Forge 与计算底座。查询按资源配置的槽位与探测到的 CPU、cgroup 内存准入；SQL 在私有子进程中执行，父进程每 0.1 秒采样耗时、子进程 RSS、临时区字节与各级受限 cgroup 内存（扣除余量），越界即终止该子进程并报明守护项，父进程退出时子进程随之终止。SQL 可随 Notebook 保存，Python 与 SQL 显式交换结果，目录统计与枚举使用查询预算。 | [查询](../demiflow/workbench/analysis/query.py) |
| 数据目录与访问 | 通过有界接口查询表、Schema、固定版本、别名和来源，提供数据字典。 | 数据留在原后端，目录或存储核验来源许可，使用通用存储库读取元数据与样本，独立于 Forge 与计算底座。 | [数据目录](../demiflow/workbench/catalog.py) |
| 历史 Case 与标注兼容 | 保留已有 Case、方案、字段身份、答案与历史材料的兼容访问。 | 当前分析、比较与标注由原生 Notebook 承载。旧接口沿原固定材料与版本协议读取；仍受支持的兼容写入按 expected 版本在原事务中更新，不因界面替换重写历史。 | [Case 历史与兼容](../demiflow/workbench/analysis/case_review.py) |
| 媒体访问 | 持有 ticket、range、读取、采集与资源释放。 | 按当前权限和历史材料来源读取。浏览器取消后跟踪实际退出，历史媒体读取独立于 Notebook 内核与计算底座。 | [媒体访问](../demiflow/workbench/analysis/media.py) |

#### 2.2.2 子模块时序图

##### 2.2.2.1 开发会话、预热调度与 SSE 推送

展开总图中的工作台会话管理与流式推送。[1.3 端到端时序图](#13-端到端时序图)

```mermaid
sequenceDiagram
    participant U as Web 界面
    participant C as Workbench conversations（含热连接池）
    participant DB as 会话缓存与真人队列
    participant F as Forge development（经 runtime.session）
    opt 进入开发页触发待命预热
        U->>C: 请求预热当前项目会话
        C->>C: 核对热连接池配额与已有空闲句柄指纹
        opt 未命中可用空闲句柄
            C->>F: 请求预先启动待命开发会话句柄
            F-->>C: 返回空闲会话句柄
        end
    end
    U->>C: 提交需求
    alt 当前会话繁忙且进入排队
        C->>DB: 存入真人后续消息队列
        C-->>U: 返回已排队状态
    else 会话空闲或命中热连接池句柄
        C->>F: 传入任务、项目授权、显式项目 Python 与模型通道配置
        loop Forge 执行开发回合、检查评审与返工期间
            F-->>C: 输出会话与门禁流式事件
            C->>DB: 更新事件缓存
            C-->>U: 经 SSE 推送流式片段
            opt 用户发送 steer、取消或审批
                U->>C: 提交控制或审批请求
                C->>F: 核权后转发给 Forge
            end
        end
        F-->>C: 返回工程交付回执
        C->>DB: 保存交付回执
        C-->>U: 展示会话结束、检查结论与需求交付状态
        opt 真人后续队列非空
            C->>DB: 取出下一条排队消息
            C->>F: 提交下一轮需求
        end
    end
```

##### 2.2.2.2 只读预览与算子图

由 Workbench 预览入口按需发起，使用只读业务子进程构图。

```mermaid
sequenceDiagram
    participant U as 界面与 API
    participant W as Workbench worker
    participant R as Forge runtime.env
    participant G as graph 只读业务子进程
    participant E as SDK 计划编译
    U->>W: 选择入口及参数，请求预览
    W->>W: 固定表输入，按声明取得适用的依赖清单
    W->>R: 交付显式项目 Python、固定输入与本次源码绑定
    R->>G: 在隔离范围内运行构图入口
    G->>E: 捕获首个 action 并编译
    E-->>G: 返回计划和算子信息
    G-->>W: 核对源码及参数后返回算子图与定位
    W-->>U: 展示预览结果
```

##### 2.2.2.3 工作流入口

Workbench 以登记表宿主调用 Forge 工作流，按项目注入 `WebAuthority`。只接纳已登记且开启相应权限的项目目录，读取、提交、停止、对账与恢复均按所涉项目核验。提交、调度与续跑的时序见 [2.1.2.5 工作流提交与子 Run 调度](#2125-工作流提交与子-run-调度)。

##### 2.2.2.4 Notebook 文档与内核

由数据页发起，文档与内核各有生命周期，独立于 Forge 与计算底座。

```mermaid
sequenceDiagram
    participant U as Notebook 界面
    participant N as notebooks 与 Jupyter Server
    participant K as 项目 Python 内核
    U->>N: 保存或重开 Notebook 文档
    N-->>U: 返回文档和已保存的输出
    opt 启动、重启或切换内核
        N->>N: 读取项目登记的显式项目 Python 并校验执行权限，只读登记的项目明确拒绝
        N->>N: 由项目登记核验依赖声明并固定已声明源码包快照
        N->>K: 以显式项目 Python 和白名单环境启动原生内核，快照目录置于导入路径最前
        K-->>N: 建立当前内核连接
    end
    U->>N: 对当前内核派发 Cell 或请求中断
    N->>K: 按当前连接和请求身份执行或中断
    K-->>N: 按该次执行身份返回输出或完成状态
    N-->>U: 关联原 Cell 展示
```

##### 2.2.2.5 数据查询、Case 与媒体访问

由数据分析入口发起查询与媒体读取；Case 分支仅说明历史兼容协议，不定义独立的数据页主流程。

```mermaid
sequenceDiagram
    participant U as 获准的数据分析调用方
    participant D as 数据目录与查询
    participant C as 历史 Case 与标注记录
    participant M as 媒体访问
    U->>D: 选择获准的固定表版本或提交查询
    D->>D: 按槽位与探测到的 CPU、内存准入，在私有子进程执行 SQL，采样耗时、RSS、临时区与 cgroup 内存，越界即终止
    D-->>U: 读取开放表文件并返回字段、来源与受限结果，或报明触发的守护项
    opt 访问历史 Case
        U->>C: 按固定来源与视图查询已有记录
        C-->>U: 返回稳定 Case 身份及已存标注
    end
    opt 读取关联媒体
        U->>M: 请求当前获准材料的读取凭证与范围
        M-->>U: 绑定来源交付所请求字节
    end
    opt 受支持的旧接口保存标注
        U->>C: 提交答案、材料依据和 expected 版本
        C-->>U: 返回新 revision 或并发冲突
    end
```

### 2.3 计算底座（Engine / SDK）

新运行默认使用算子级独立异步 checkpoint：各算子在自己的合法边界冻结输入进度、状态和必要原输出，在有界内存中合批，由原 Worker 保存器后台持久化；确认不要求其他算子进入同一轮。交换与恢复复用同一批原输出材料，保留仍需补发的范围。共享可变实例按实际共享状态形成一个原子边界，任意用户迭代器仍须等待自身可安全保存的位置。

保存成功、确认进度、传输 ACK 和目标发布分别核验。下游确认依赖原上游已确认的材料覆盖；恢复扣除已处理及状态中持有的输入，再补发所需原答案。外部可变回调没有可恢复状态时，仍只允许当前尝试执行；完整原结果可以继续发布，部分进度不能授权重新构造回调。容量不足明确背压或失败，不回退到全图 cut。旧封存计划按原协议读取和恢复，原 `checkpoint_rows`／`checkpoint_interval_ms` 仅供旧 cut 计划解释，新运行不使用它们发起统一轮次。

#### 2.3.1 子模块职责与边界

| 子模块 | 职责 | 边界 | 代码入口 |
|---|---|---|---|
| 01　Pipeline 入口与运行上下文 | 绑定业务入口、运行参数、run 与 attempt，管理 RunContext、RunAction 和取消请求。 | 一个 run 可以包含多个 action。受管入口提供已准入的 attempt，原生上下文绑定其运行身份。 应用核验总预算，运行上下文保留调用方获准的上限。受管入口核验项目授权，原生上下文核验运行身份与租约。停止受理、实际退出和资源清理分别确认。 | [run 上下文](../demiflow/execution/pipeline/run_context.py)、[pipeline 入口](../demiflow/execution/pipeline/driver.py) |
| 02　Dataset API 与执行端口 P1 | 定义 Dataset、数据与类型、函数与 Actor 的声明、Pipeline 配置和终结动作，记录 source 与 LogicalPlan，经 P1 交给所选 executor。 | SDK 明确定义业务回调的输入、返回值和中途上报，内部持久化与通信记录由平台组装。动作向业务交付约定的行、迭代器、标量或回执，引擎一侧组装 ActionRequest。executor 按需装配，SDK 冷导入独立于 Forge 和 Workbench。take 限制交付行数。 | [Dataset](../demiflow/data/dataset.py)、[动作契约](../demiflow/data/execution_contract.py)、[执行端口](../demiflow/execution/executors/base.py)、[动作入口](../demiflow/execution/executors/dataflow_api.py) |
| 03　Action driver | 处理一个 ActionRequest，协调阶段、整批准入截止、逐项放置重试和终止，持有 ActionHandle。 | 等待与重试截止归 driver，单项选机与租约归 07，物理分配和实际退出归 08。 | [DataflowExecution](../demiflow/execution/action_driver/dataflow.py) |
| 04　编译器 | 完成逻辑降级，再依据真实分片与策略选择 stage、融合及 exchange，生成逻辑和物理计划。 按实际同时驻留的阶段核算窗口和资源请求。 | 物理规划消费实际 splits、主机描述和常量引用。读取源元数据归 05，发布封存归 06。 内存交接须容纳同时驻留的上下游，持久化交接可分时启动。资源请求按执行方式推导，无法可靠推导的共享实例或自定义恢复任务保留固定需求。 | [逻辑编译](../demiflow/planning/dataflow_compile.py)、[物理规划](../demiflow/planning/dataflow_place.py)、[算子登记](../demiflow/planning/dataflow_registry.py) |
| 05　数据源 | 固定源版本并生成 SourceSnapshot、SourceSplit 与起始游标，在 worker 打开对应读取器。 普通源依据执行策略 default_partitions 切分，原生队列源沿自身布局。 | 源格式负责解析位置与产生带来源位置的记录，恢复从原位置继续。07 选机，08 在所选主机派发，09 执行分区。 | [源声明](../demiflow/data/sources.py)、[源切分](../demiflow/execution/sources/snapshots.py)、[Lance 读取](../demiflow/lance/read.py) |
| 06　程序准备与封存 | 固定程序、图、常量、源及实际物理计划，使既有 action 可重载并核验 SealedExecution。 | 引擎封存对应原生 action。项目入口、参数和应用依赖版本由上层固定，局部版本相容性、材料核验与提交归 13。 原 action 重载原物理计划。封存载荷字节可用于核算程序加载缓冲，解码后的 Python 堆占用仍取决于对象实现。 | [程序准备与封存](../demiflow/execution/seal/plan.py) |
| 07　调度器 | 判断整批可行性，按当前占用和有效上限逐项选机、预留、发放 WorkerLease，观察退役。 | 03 持有重试和截止时间。07 给出 host、租约或等待原因，由 08 向后端申请和归还物理资源。 | [DataflowScheduler](../demiflow/execution/scheduler/placement.py) |
| 08　主机适配与资源管理 | 在选定主机准备 endpoint 并派发任务。ResourceManager 向 provider 申请、核对和收回物理资源。 | 按给定 assignment、租约和资源计划记录实际分配、退出或待清理证据。选机归 07。ExecutionUnit 与 ResourceLease 绑定物理实例。每个实例有唯一生命周期所有者及计量记录，按部署域核算 CPU、内存、磁盘、FD 和并发。 同一部署域计入 driver、supervisor、worker 及退出未确认的占用，每个 worker 使用获配额度。后端按实际能力施加限制，部分失败时逐实例对账，未确认退出仍占额度。 | [主机端点](../demiflow/execution/hosts/endpoints.py)、[ResourceManager](../demiflow/resources/manager.py) |
| 09　Worker 与分区执行 | 执行分区循环，装配并调用算子，处理批次、进度与取消，逐算子冻结局部状态并由同一有界保存器后台合批保存。 接收输入、产生输出和保存状态时核算同时存活的数据。 | 09 驱动行或批的处理，具体算法归 10，跨分区传输和确认归 11。 工作区使用获配额度，任务状态与恢复镜像受 max_state_bytes 约束。 | [分区执行](../demiflow/execution/worker/dataflow_execution.py)、[图推进](../demiflow/execution/worker/dataflow_graph_runner.py)、[算子绑定与调用](../demiflow/execution/kernels/operator.py) |
| 10　算子实现 | 实现普通函数、Actor、关系计算、模型、检索及媒体操作，经获准的账本或服务端口处理外部效果。 | 同一算子的不同算法遵守相同公开契约。算子确认请求、响应及未明结果，服务管理器持有 service、endpoint、lease 及就绪、观察和停止。搜索与模型操作沿各自的领域协议。 算子内 Agent 受行预算和公开工具契约约束。max_requests 约束节点跨 worker 的新请求，并发与受支持的重试影响实际请求数，结果未明须沿原账本处理。 | [算子实现](../demiflow/operators/)、[关系计算](../demiflow/operators/relational.py)、[原生键匹配](../demiflow/operators/typed_join.py)、[Prompt](../demiflow/operator_llm/runtime.py)、[Embedding](../demiflow/embeddings/)、数据获取类算子（[SearchWeb](../demiflow/collect/operators.py)、[Fetch](../demiflow/collect/fetch_flow.py)、[ReadDocuments](../demiflow/collect/reading.py)、[RegisterDocuments](../demiflow/collect/document_library.py)、[DecodeDocument](../demiflow/collect/documents.py)、[EncodeImage](../demiflow/collect/image_resize.py)、[ParseWikitext](../demiflow/collect/wiki_syntax.py)）、[模型服务](../demiflow/services/manage.py) |
| 11　Exchange | 管理跨分区投递登记、路由、额度、ACK 和恢复所需的通道进度。 | Driver 授权通道并核对流尾。同机常驻且整条链满足条件的内存边由两端 Worker 直接交接描述和回执，其他边保留原路径。恢复按确认范围补发原输出，发布由 12/13 核实。 融合算子可在分区内传值，物理计划存在跨分区边时才经过 exchange。 | [通道与传输](../demiflow/execution/exchange/)、[投递状态](../demiflow/execution/exchange/deliveries.py) |
| 12　终端结果交付与写出 | 经 Dataset.run 或直接消费接口交付行、物化结果和写入回执；count 保持惰性聚合。需要写出时，由对应 sink 准备输出、检查发布并提交。 | 终端返回值依其公开契约交付，写出状态依目标协议确认。 | [终端](../demiflow/execution/outputs/terminals.py)、[sink](../demiflow/execution/outputs/sinks.py)、[写出契约](../demiflow/data/datasink.py) |
| 13　Checkpoint 与提交 | 核验各算子局部版本、原材料及直接输入依赖，经 15 原子确认，负责恢复选择和原目标对账。 | 不组织新运行的全图采集轮次；等待依赖时释放保存器和事务。存储成功与传输 ACK 不代替确认。外部写入仍经原 CommitCoordinator 按目标能力发布，prepared 记录必须依原材料和回执对账。 | [局部核验](../demiflow/execution/checkpoint/operator_validation.py)、[结果发布](../demiflow/execution/checkpoint/operator_publication.py)、[原提交](../demiflow/execution/checkpoint/commit.py) |
| 14　运行产物存储 | 按 ArtifactRef 保存和校验有界字节，管理引用、租约、释放与安全回收。 | 存储对字节与引用负责，ResultRef、ArtifactRef 保留生产者、输入、程序和环境来源。sink、Notebook 和查询分别确认自己的结果发布，产品核验后登记引用。 状态制品与 dataflow 字节对象沿各自存储写入。 | [对象存储](../demiflow/execution/storage/objects.py)、[引用与租约](../demiflow/execution/storage/lease.py)、[回收](../demiflow/execution/storage/gc.py) |
| 15　运行账本、观测与历史接口 | 沿原事务记录运行事实、观测和用量，按 run/attempt 提供只读历史与 P4 读取接口。 | 观测由事件生产者记录，历史按指定 attempt 返回有界日志、指标、节点映射与新鲜度。取消及恢复仍经有授权的控制入口。 运行与故障信息标明来源、版本、时间与覆盖范围。 | [账本](../demiflow/execution/journal/run_journal.py)、[观测](../demiflow/execution/journal/run_telemetry.py)、[历史读取](../demiflow/execution/journal/run_reader.py)、[P4 端口](../demiflow/execution/host/) |
| 16　声明、协议与编码 | 定义逻辑声明、跨模块消息与身份、受支持的编码和解码。 | 公共协议表达中立身份和可校验的值。引擎通过绑定核验 fence，各领域自行授权、执行和确认。 | [逻辑声明](../demiflow/data/plan.py)、[引擎协议](../demiflow/execution/contracts/)、[恢复协议](../demiflow/execution/contracts/recovery_contract.py)、[资源协议](../demiflow/resources/contracts.py) |
| 17　原专用执行模块已退役 | 获取、搜索等领域实现归 10 的普通算子；输出由下游显式 write 声明交 12。 | 交换与背压归 11，检查点及发布确认归 13，存储和原运行账分别归 14/15；不保留业务队列、专用调度或另一套确认协议。 | [普通获取](../demiflow/execution/operator_bindings/dataflow_fetch.py)、[普通搜索](../demiflow/execution/operator_bindings/dataflow_search.py)、[统一写入](../demiflow/execution/outputs/write_operator.py)、[原提交协调](../demiflow/execution/checkpoint/commit.py) |

#### 2.3.2 子模块时序图

##### 2.3.2.1 从 Dataset 到可激活的分区

展开运行阶段中的 action 启动，包含新编译与原封存重载。[2.1.2.4 单项目 Run 的准备、启动与恢复](#2124-单项目-run-的准备启动与恢复)

```mermaid
sequenceDiagram
    participant A as Dataset 与 P1
    participant D as Action driver
    participant P as 编译器（04）
    participant F as 程序准备与封存
    participant S as 数据源
    participant Q as 调度器
    participant H as 选定主机的 endpoint
    participant R as ResourceManager 与 provider
    A->>D: 交付绑定当前运行身份与终结动作的 ActionRequest
    alt 首次建立封存
        D->>P: 逻辑降级 ActionRequest
        P-->>D: CompiledDataflow
        D->>F: 暂存程序并绑定图节点
        F-->>D: 带程序引用的图
        D->>S: 固定源版本，普通源按执行策略的目标并行度切分
        S-->>D: snapshots 和 splits
        D->>F: 固定执行常量
        D->>P: 图、实际分片、常量引用、主机能力、预算
        P-->>D: PhysicalDataflow，含选定阶段的资源计划
        D->>F: 按 action 封存并准备运行包
    else 已有封存
        D->>F: 加载原图、物理计划和程序并校验绑定
        F-->>D: 原计划及引用
    end
    opt 需要运行 worker（已确认的完整结果或满足上限的前缀可直接读取）
        D->>Q: 提交本阶段 ReadyWork、每项需求与有效总额度
        Q-->>D: 每项选定的 host
        loop driver 在本阶段准入截止前逐项 place，保留待重试项
            D->>Q: place，携带 driver 的准备回调
            opt 首次准备这项分配
                Q->>D: 给出 lease，准备启动材料
                D->>D: 按 lease 登记 worker 及权限
                D->>H: 按选定主机暂存 assignment 和恢复材料
                H-->>D: 已准备
                D-->>Q: 已准备的 lease
                Q->>R: 按所选主机、实例和额度申请物理分配
            end
            Q->>R: reconcile 并观察原分配
            R-->>Q: RUNNING 或 pending 或失败
            Q-->>D: 已确认租约、可重试 pending 或永久失败
        end
        alt 整批就绪
            D->>H: 逐项 activate，再 resume
        else 部分分配或激活失败
            D->>Q: 退役已取得的实例
            Q->>R: 按原分配身份请求释放
            R-->>Q: 返回已确认退出和仍待清理的实例
        end
    end
```

##### 2.3.2.2 行处理、投递与提交

**减少跨分区传输。** 04 根据固定来源的实际分片和完整字段定义规划读取。固定 Lance 单分片经过选列或删列做全量计数时，可以保持单分区。带键重分区或同名整数键内连接后连续选列、删列、改名时，只有原始行和中间行都能通过校验，才把所需字段回推给来源。键、重复行、列顺序和原始错误语义保持不变。

单个普通单流 Map 后接选列、改名和整表写入时，04 可以先选列再把窄行分到原来的桶。连续两个 Map 保留原融合分组，避免在同一条保存路径上继续增加算子。改名保留原并行度，写入仍读取原桶序的有限封存结果。每个算子保留独立进度与恢复材料。布局和读取列随计划封存，恢复不重新选择。

**块与信用。** 长期允许停驻的 Worker 可以继续合并同一目标的记录。实际暂停、输入结束、额度不足或最早截止到达时发出尾块。普通可重放数据源向默认单并发 map 全量交付时，规划器可在现有行数和字节预算内扩大隐式传输窗口。显式窗口、业务批次、提前停止和动态选路的约束保持不变。

**动态分流。** 04 只为无序、逐行等价、全量 `run` 的单链选择至多一条动态边。固定版本单匹配 Lookup 之后可接选列、删列和改名。字段链与 Lookup 等宽，保持一对一传递或原有局部融合。全宽放不下时，规划器可试两个常驻接收者，来源按原分片分批启动。另一种可选布局保留单个 Map 的执行位置和并发，只把其输出到末端字段算子的既有无键 1→多轮询换成动态分流。保持原分区、交换窗口和保存窗口。已知行数的 Range 经不扩行 Map，按行数和最大行宽可装入一个接收窗口时，保留轮询。

07 负责资源和 Work 的分配、排空和释放。09 在 11 的行数和字节信用范围内为新输出选目标，扣除已选未发的记录，同等条件下优先同机。物理计划封存的逻辑分区与算子身份贯穿恢复。尚未派发的 Work 可换承载者，已经记账的输出按原目标、原序号补缺，不按新负载重选。活跃流不在线改变分区数。物理退出、独立保存确认和正文释放各自核实。

**直连范围。** 完整分区执行 `run` 或单一 `take_all` 并启用算子级独立保存时，11 按同批启动、完整驻留的内存连通分量判断。分块调度、提前停止、有序合并、固定批、持久增量以及写入前的有限封存使用原协议。内存输入需要完整收齐（`finite_complete`）时，算子可能持有原记录直到关闭，所在分量也沿用原协议。已绑定直连的分区启动时不先停驻。直连 Work 退出仍要等流尾核验和真实物理释放。

**跨机许可。** 默认保留跨机 Driver 控制。受信宿主可在 `PipelineWorkerDeployment` 的可选 `peer_control_network` 中声明一个隔离网络域 `domain` 和 `hosts`（主机标识、数据 IPv4 地址对的列表）。该网络需要允许双方使用动态 TCP 端口，随机授权仅用于匹配本次连接。08 核对 native_remote 已认证会话的域、主机启动身份及地址，或原 Ray Core 连接、NodeID 及节点地址。16 仅传本次观测。普通 SDK 配置、裸集群连接和业务参数均不能开启。无许可、缺少可靠观测、窗口不足或接收端明确不支持时，整个受影响分量在首次授权前沿用原路径。

03 先核对所有可能的物理对和监听地址，再逐对安装接收端与生产端，双方确认后登记，整批完成后激活。跨机使用完整 v4 控制帧。11 复用原有传输线程，接收窗口满时暂停读入，继续发送反向回执。绑定后不切换交付路径。身份冲突、半安装、部分激活、结果不明或链路中断时终止本次尝试。地址、授权、即时信用和队列回执不进入恢复材料。恢复重新观测和授权，可更换物理承载者及控制路径。03 仍负责低频流尾、终端、取消、保存确认和资源回收。

**交付与确认。** 本机跨进程连接只有一条已授权路由时，两端可用该路由还原控制帧的固定字段。11 只合并同一投递尚未发出的完整接收回执与实际释放回执。09 仍分别核对消费进度和正文释放。最终结果交给 Driver，`take_all` 超限按失败处理，`take(n)` 等提前停止路径继续由 Driver 协调。

**保存与回收。** 15 在入队和执行时分别复核授权，执行时与 13 复用 16 已校验的同一份请求。14 先按原顺序处理未决回收意图，再用剩余名额查询可回收对象。缺少在线回收授权的存储域保留原材料和费用，等待原运行的独占回收。

接续分区激活，展开行处理、跨分区投递、局部确认和目标提交。Prompt 调用、跨分区传输和 sink 按实际计划参与。[2.3.2.1 从 Dataset 到可激活的分区](#2321-从-dataset-到可激活的分区)

```mermaid
sequenceDiagram
    participant D as Action driver
    participant W as Worker（09）
    participant O as 算子实现（10）
    participant J as 原账本或对应的具名接口
    participant X as Exchange（11，按流部署在 Worker 或 Driver）
    participant T as 终端订阅（12）
    participant C as Checkpoint 与 CommitCoordinator
    participant K as 写出目标的 sink（12）
    participant S as 原制品与状态存储
    Note over J,C: 账本合并为一列，worker 请求事实与 driver 提交事实各用原接口
    D->>W: 绑定本次 Work 的实际路由，再允许发送和恢复补发
    W->>O: 按计划传入行、批或左右分区输入及已绑定的节点接口
    opt Prompt 外部调用
        O->>J: 查请求记录，确需新调用时预留额度
        J-->>O: 已存响应、获准请求或结果未明
        opt 获准向模型发起请求
            O->>O: 调用节点声明的模型并处理响应
            O->>J: 记录确认的响应或依协议登记失败
        end
        Note over O,J: 结果未明沿原账本上报，禁止自动重发
    end
    O-->>W: 结果行、批、聚合状态或错误
    opt 跨分区
        W->>X: 先确定目标，再按该流的行数、字节和截止时间封块
        alt 已授权的同机常驻流
            X->>W: 生产端直接通知接收端入队，沿已绑定通道读取正文
            W-->>X: 返回队列决定、实际消费前缀和最后视图释放
            X-->>W: 完整接管归还信用，实际释放后解除正文持有
            W->>D: 全部接管后按目标上报原流尾
            D->>W: 转交原流尾，接收端核对连续进度并直回确认
        else 其他通道
            X->>W: 沿原路径通知目标分区读取
            W->>X: 来自预期接收者的 ACK
            X-->>W: 按通道协议归还生产者额度
        end
    end
    opt 有终端订阅
        W->>X: 登记终端投递
        X-->>T: 提供已登记结果的定位
        T->>X: 读取或关闭后确认传输
    end
    loop 每个算子的合法局部边界
        W->>O: 固定本算子输入进度、状态与必要输出
        O-->>W: 不可变镜像／原材料引用
        W->>W: 有界内存合批，计算继续推进
        W->>S: 原保存器后台写材料，复用原输出块
        W->>C: 原候选身份、版本和保存事实
        C->>S: 核验原材料与可重放范围
        C->>J: 核直接输入依赖、fence 和原 head
        alt 依赖完整
            C->>J: 原子推进局部 head 与保留关系
            C-->>W: 原确认回执
        else 依赖尚未确认
            C-->>W: 等待依赖，释放保存器与事务
        end
    end
    Note over W,C: 无全图参与者轮次；下游不参与本次保存或另行 ACK
    D->>C: 真实终结／写目标依赖就绪后发布原结果
    C->>J: 经原事务记录提交意图
    C->>S: 核验已保存的原制品引用
    C->>K: 准备原目标和固定输入的输出
    C->>J: 持久记录 prepared 描述
    C->>K: 按 sink 检查或发布，恢复时对账
    C->>J: 按原事务记录各 sink 的发布回执与完成状态
    C-->>D: 已确认目标回执及原结果
```

##### 2.3.2.3 取消、清理与恢复

展开运行中的取消、清理与显式恢复。取消可与发布重叠，关闭订阅另有传输释放动作。[2.1.2.4 单项目 Run 的准备、启动与恢复](#2124-单项目-run-的准备启动与恢复)

```mermaid
sequenceDiagram
    participant U as 调用方
    participant R as RunContext 与原 journal
    participant M as 受管运行入口
    participant B as 业务进程与 Dataset 入口
    participant D as Action driver
    participant W as Worker 与算子
    participant Q as 调度器与资源后端
    participant C as Checkpoint 与各效果账本
    participant S as 存储 GC
    alt 内部宿主请求取消
        U->>R: 内部 RunContext.cancel 校验原 RunRef，登记 stopping
        R-->>U: 返回请求受理结果
    else 受管 Pipeline 请求取消
        U->>M: 按 run_id 和预期 attempt 请求停止
        M->>R: 在已核验的 attempt 上将运行状态转为 stopping
        R-->>M: 返回该 attempt 的状态转换结果
        M-->>U: 返回受理结果或当前身份冲突
    end
    R-->>D: 执行侧在停止检查中观察请求
    D->>D: 关闭新模型请求准入，排空已启动的发布
    D->>C: 核对已确认头、在途候选与未决目标发布
    opt 旧封存计划的 cut 仍待处理
        D->>C: 按原协议 abort 旧 cut
    end
    D->>W: 停止、排空并关闭本地句柄
    D->>Q: 退役或关闭物理分配
    Q-->>D: 已确认退出或明确的未确认状态
    opt 满足原有回收条件
        D->>S: 发起维护或交给 run 收尾
        S->>R: 核对所有者与仍可达引用
    end
    opt 调用方显式恢复
        alt 直接 SDK
            U->>B: 原 Dataset.run(resume=原结果／引用／目录)
            B->>R: 内部校验原 RunRef 与配置，取得运行上下文
            B->>R: 进入上下文，取得运行租约并建立后续 attempt
        else 受管 Pipeline
            U->>M: 以原 run_id、预期 attempt 与封存依据请求恢复
            M->>R: 准入后在原 journal 建立后续 attempt
            M->>B: supervisor 启动业务子进程
            B->>R: 进入 RunContext.attach，绑定该 attempt
        end
        B->>D: 通过 Dataset 执行端口重新发起原 action
        D->>D: 准备阶段加载并核验原封存（2.3.2.1）
        D->>C: 核验原检查点或受支持的原生结算事实，校验格式、工件与未决效果
        C-->>D: 返回已确认终态、可继续位置或不兼容原因
        Note over D,W: 需要继续时按 2.3.2.1 启动，按领域账本核实未决效果
    end
```
