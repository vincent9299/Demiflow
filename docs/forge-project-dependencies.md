# Forge 项目依赖

本节说明工程操作。模块职责见 [DemiFlow 架构规约](demiflow-architecture.md)。

业务项目以根目录的 `pyproject.toml` 作为唯一依赖声明，直接运行在显式配置的项目 Python 环境中（不创建隐藏 `.forge/venv/`，也不维护独立的 `.forge/deps.lock.json` 锁文件或手工摘要审批）。

- **A 类依赖（`[project].dependencies`）**：安装到项目显式 Python 环境中的标准 PEP 508 分发包。
- **B 类依赖（`[tool.demiflow.packages]`）**：只读的外部 Python 源码包，支持 `vendored`（受管副本位于 `packages/<包名>`）和 `local_ref`（指向当前沙箱可读的非敏感外部绝对包目录）。
- 无 `[tool.demiflow.packages]` 表的旧项目沿用原行为；仅使用 A 类包的新项目可通过空 `[tool.demiflow.packages]` 表启用依赖管理。

```toml
[project]
name = "example-project"
version = "0.1.0"
dependencies = ["numpy>=2"]

[tool.demiflow.packages]
research_model = { source = "local_ref", path = "/approved/research_model" }
helpers = { source = "vendored", path = "packages/helpers" }
```

## 统一 Forge CLI

```sh
demiflow forge dep list --root /project [--python /project-env/bin/python] [--json]
demiflow forge dep verify --root /project [--python /project-env/bin/python] [--json]
demiflow forge dep vendor helpers /approved/helpers --root /project [--json]
demiflow forge dep remove helpers --root /project [--json]
demiflow forge dep install --root /project --python /project-env/bin/python [--json]
```

- 可先在 `pyproject.toml` 中声明多个缺失包，再逐个执行 `demiflow forge dep vendor`；缺少 A 类环境包时仍可正常获取 B 类源码包。
- `demiflow forge dep remove <name>` 按包名解除 `pyproject.toml` 中的声明，并仅删除项目内受管副本 `packages/<name>`，绝不触碰外部 `local_ref` 源目录。
- `demiflow forge dep install` 必须由受信项目所有者在终端显式指定项目 Python 执行，受限开发沙箱内保持离线。

## B 类源码包边界与静态检查

`forge dep vendor` 与 `demiflow forge check` 复用同一份单包校验规则：

- 包必须具有合法顶层 Python 标识符名称与 `__init__.py`（所有子包同理），不与项目角色目录、标准库或已安装模块撞名；
- 仅接纳直接的常规 `.py` 源码文件（忽略正常 `__pycache__` 目录），拒绝软链、硬链、权重、数据、压缩归档、Notebook 及反向导入项目角色目录或 `demiflow`；
- 体积与数量上限：单文件 512 KiB，单包 256 文件 / 8 MiB，单项目 16 包 / 512 文件 / 16 MiB；
- 所有消费者在枚举、读取或计算外部源码哈希前，统一核验调用方授予的目录范围。

`demiflow forge check --root /project [--python /project-env/bin/python]` 实时核验 4 类问题并定位到声明项或源码行：B 类包缺失/非法/`packages/` 孤儿目录、明确的 B 类子模块缺失、传 `--python` 时的 A 类版本不符与已安装模块撞名、以及业务源码中可静态确认的缺失导入（`TYPE_CHECKING` 与 `try ... except ImportError` 仅豁免缺失诊断，导入边界继续生效；未传 `--python` 时明确标出跳过的环境核验）。

## 沙箱、评审、运行与 Notebook

终端和工作台的受限开发会话默认可读普通外部目录。宿主状态、账号私密路径和凭据由沙箱隔离，开发者无需在工作台填写目录白名单。添加依赖不会改变沙箱范围。已显式收窄的宿主授权同样约束上下文、依赖获取和宿主取证；独立评审只读取限定材料。依赖包另须通过无符号链接及内容边界校验。独立评审使用脱敏声明和检查摘要，依赖 URL 中的身份凭据、查询参数和片段不会发送给评审模型。轮换凭据也会使旧评审回执失效。

在 Linux 上，普通项目和外部参考目录可以列举并读取。若某一父目录同时含整棵拒读子目录，Landlock 可按路径开放普通兄弟目录，但会限制列举该父目录。启动时仅枚举拒读路径沿途的同级条目，达到准入预算时明确报错。

- **开发与评审沙箱**：开发沙箱写边界由 Forge 统一限定在项目根目录与 `$TMPDIR`（项目外不可写），开发 Agent 可直接新建、编辑、原子替换和保存 `pyproject.toml` 并正常 `import` 已声明包；`packages/` 与 `.forge/` 受 Forge 保护钩子守护（macOS/容器同时只读挂载），开发助手不得直接修改，受限会话中的 `demiflow forge dep vendor/remove` 经受控宿主通道执行并同回合生效；在当前沙箱可读范围内直接修改 `local_ref` 路径，下一条 `python`/`pytest` 即自动加载新版本。独立评审保持只读，使用脱敏且保留行号的 `pyproject.toml` 及包摘要，不展开大包正文，并将原文哈希与包树哈希纳入 `evidence_id`。
- **预览与受管运行**：控制服务留在宿主 Python，业务子进程由 `demiflow.forge.runtime` 按显式项目 Python 与单包精确加载器启动（同级目录不可见）。正式运行首次启动核对当前声明与环境，中断后即使外部包升级，恢复也严格读取原封存字节并校验原 Python 环境。
- **Notebook**：内核独立于 Forge，直接使用 `projects` 登记的项目 Python。每次启动、重启或切换内核时，工作台项目登记经 `forge.runtime.env` 实时核验声明、包源码与项目环境，按核验版本固定 B 类源码快照，并经内核配置把快照目录作为普通路径交给启动器；启动器只将其置于内核导入路径最前，内核中不运行 Forge 加载器。新内核读取最新核验版本，已打开内核保持启动时固定的快照版本；核验失败时新内核拒绝启动并给出原因，已运行内核不受影响。只读内核沙箱已下线，不再提供写保护；仍登记为只读的项目在启动内核时被明确拒绝，须显式切换为 `off`。
