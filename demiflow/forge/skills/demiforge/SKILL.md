---
name: demiforge
description: 用 DemiFlow 公开 SDK 解读、新建或修改 Pipeline 项目中的 Flow、共享算子和 Prompt。用于查询项目个性化配置与开发规范、创建标准文件、检查源码与执行项目验证的开发任务。
---

# DemiForge 项目开发

本技能只说明**每一步用什么工具**。必须遵守的开发规则和平台如何运行项目，以开发指南 `standards/pipeline-authoring.md` 为准：开始写代码前先用 `demiflow forge context --root . --topic rules` 读强制条款，各角色的细节用 `--topic flow|operator|prompt|workflow`。受管会话首轮带有本技能、项目概览和"本轮写权限"，会话里已有独立评审时也带上最近一次评审的结论；之后条款、本技能或平台有影响开发的变化，或有了新的独立评审结论时，下一轮消息前会附上这些内容（`--topic changes` 查看平台变化，`--topic skill` 查看本技能全文）。

## 按步骤选工具

1. **了解项目**（纯解读任务到这一步即可回答）
   - 受管会话首轮已内联项目概览：已登记入口及中文标题、参数文件、固定输入表、业务 Python、依赖与 SDK 索引，直接据此定位文件；独立终端运行 `demiflow forge context --root .` 查看同一份概览。
   - 聚焦某个文件及其下游消费者：`demiflow forge context --root . --path REL`；全部角色文件清单：`--topic files`。
   - 参考其他已登记项目：`demiflow forge projects --root .`（列出相对本项目的路径，编排里直接引用）。
   - 看输入表的结构、版本、行数和样本：`demiflow forge input --table <表路径> --root .`（或 `demiflow forge input list|find|read|inspect --root . --path <路径>`），不要手写临时探表脚本。
2. **查规则与 SDK**
   - 开发规则与平台机制：`demiflow forge context --root . --topic rules`，按角色查 `--topic flow|operator|prompt|workflow`。
   - 公开接口契约：`demiflow forge context --root . --api SYM1 --api SYM2`（一次可查多个，可省略模块前缀；带回调的接口会自动附带相关契约）；项目用到的接口与常用接口：`--topic sdk`。遇到 SDK 缺口直接报告。
   - 规划训练、预测或拆成多条 Flow 时：先一次查齐 `demiflow forge context --root . --api demiflow.data:Dataset.fit --api demiflow.data:TrainingRecipe --api demiflow.data:ResponderSpec --api demiflow.data:Dataset.map_prompt`；如何用受管模型和已提交的表版本衔接、怎样写 `workflows/*.json` 编排，见开发指南 DF-03 和 `--topic workflow`。
3. **新建与登记**
   - 新项目：`demiflow forge init --root .`（接纳已有源码加 `--existing`）；新文件：`demiflow forge add flow|operator|prompt`；已有文件按需求直接修改。
   - 登记入口：`demiflow forge add flow --root . --register --entry REL.py:SYMBOL`（可加 `--params REL.json`）；登记编排：`demiflow forge add workflow --root . --register --path workflows/<name>.json`。已有入口修改沿用原登记。
   - 一个入口要用多份参数文件时，对已登记的入口再运行 `demiflow forge register --root . --entry REL.py:SYMBOL --params REL.json` 追加；`demiflow forge unregister --root . --entry REL.py:SYMBOL [--params REL.json]` 去掉一份参数文件或整个入口（文件本身保留）；`demiflow forge layout bind-params` 把其中一份换成另一份。每对入口与参数文件都先检查再登记，编排节点仍在使用的组合不会被去掉。
4. **依赖**：直接编辑 `pyproject.toml` 声明。外部源码包用 `demiflow forge dep vendor <包名> <来源目录> --root .` 获取、`dep remove` 解除、`dep list` / `dep verify` 查看与校验，完成后下一条 `python` / `pytest` 立即生效。分发包安装（`demiflow forge dep install --root . --python <项目Python>`）由项目所有者在受信终端执行。项目 `python` / `pytest` 以退出码 78 拒绝启动时，按提示修正 `pyproject.toml` 的声明（或请用户授权其中的外部路径），再用 `demiflow forge dep verify --root .` 核对。
5. **整理目录与受保护文件**：同步 `.env.example`、规范化 `workspace.json`、移动或清理非规范与废弃的非数据文件，统一用 `demiflow forge layout ... --root .`。
6. **自查**：每次修改后运行 `demiflow forge check --root . --path REL`（指定入口加 `--entry REL.py:SYMBOL --params REL.json`，此时还会像正式运行一样解析执行计划），全项目验收运行 `demiflow forge check --root . --json`。按诊断说明修正后复查，不要写临时 `_probe.py` 试探检查器。编排文件另用 `demiflow forge workflow validate --root . --path workflows/<name>.json` 解析其中的项目路径、确认能否运行。
7. **业务测试**：在项目根目录直接运行 PATH 上的 `python` / `pytest`：受管会话已把 `forge context` 报告的项目业务 Python 接入 PATH，并接通项目依赖与测试设置（pytest 以项目为根）；不要写解释器的绝对路径，否则这些设置都不生效。测试里调用 Flow 时用 `from demiflow.forge.testing import bind` 取得平台实际传给 `run()` 的入参（`run(**bind('flows/x.py:run', 'configs/x.json', outputs=tmp_path))`），不要拿参数文件原文调用；这样调用会真实运行 Flow，`outputs=tmp_path` 让输出写到临时目录、不动项目 `data/`；入口尚未登记时，给出参数文件或参数文档同样可以 bind。每次运行 pytest（`pytest`、`python -m pytest`、脚本里的 `pytest.main` 都一样），平台按 pytest 自己的结果记下测试回执并对应到当时的代码版本，输出末尾会多一行 `[Forge]` 说明；跳过或标为预期失败的用例连同 pytest 记下的原因一起交给评审和用户，跳过时写明原因（`pytest.mark.skip(reason=...)`、`pytest.skip('...')`）；改了代码的轮次，交付前在最后一次改动之后完整运行一次（不加 `-k`/`-m`、不只跑部分文件或用例）。受管运行（`demiflow forge run prepare/start`）是宿主操作，开发会话里不可用：会话里用测试或 `python` 以小样本试跑 Flow，完整数据量的正式运行交给工作台。项目未配置业务 Python 时，不要在宿主机寻找解释器；完成修改与 `forge check` 后，提示用户在项目设置中配置。
8. **评审与交付**：受管闭环在轮末自动核验受保护文件、运行关联的 `forge check`、核对最后一次改动后的完整测试回执（没有或失败时请你补跑或修复），再独立评审。评审只读代码、检查结果与测试回执，不运行代码；只有真实运行才能确认的事项（训练产出、GPU、模型或判官调用、费用）列为"运行时待验证"，不算缺口；需要时也可运行 `demiflow forge review --root . --entry REL.py:SYMBOL --goal "本次业务目标"`。修正影响交付的阻断项后复核。查看改动时把 `git` 限定在项目路径（如 `git status --short -- .`、`git diff -- .`）：项目可能位于更大的仓库中，开发会话只读得到本项目。结束时分别报告实际修改、静态检查、测试结果与尚待解决的限制。

用户要求先讨论时，先交付拆分、数据缺口和待确认项，确认后再改代码或启动作业。

## 红线

- 只写"本轮写权限"允许的范围和 `$TMPDIR`，写入被拒绝就是超出了范围；临时文件写 `$TMPDIR`，不写宿主机 `/tmp`。`$TMPDIR` 在开发代理的私有目录里，容量有限，直接运行 Flow 时的引擎暂存也写在这里，超出时平台会结束本轮：测试与试跑用小样本，完整数据量的运行交给工作台的受管运行。
- 受保护文件只能经对应的 `demiflow forge` 命令更新，不直接修改：`.env` 与 `.env.*`、`.forge/`、`workspace.json`、`AGENTS.md`、`PIPELINE_SPEC.md`、`packages/`。
- 只结束自己启动的进程，不用 `pkill`、`killall` 或 `kill -1`。
- 不全盘盲搜平台源码，不对含 `runs/`、`datasets/`、`reviews/` 或 `*.lance/` 的目录做无过滤递归 `grep` / `rg` / `find` / `du`；不导入平台内部实现去猜测接口。
- 不删除业务数据、`runs/` 和已登记文件。
