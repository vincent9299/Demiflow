# 写入 Lance 表

`Dataset.write_lance` 声明惰性写入，返回包含原始行的 Dataset；调用 `run()` 或其他消费动作才执行。默认 `commit_scope="whole"` 整体发布选中的输入；`commit_scope="batch"` 按批独立确认，merge 只支持 whole。专业入口与通用 `write(target, ...)` 共用原有提交和恢复协议。

## 四种写入方式

```python
from demiflow import data

rows = data.from_items([{"id": 1, "title": "a"}, {"id": 2, "title": "b"}])

rows.write_lance("/data/items.lance", mode="create").run()      # 只在表不存在时创建
rows.write_lance("/data/items.lance").run()                     # 默认 append：不存在则创建，存在则追加
rows.write_lance("/data/items.lance", mode="overwrite").run()   # 用本次数据替换当前内容
```

| `mode` | 行为 | 说明 |
|---|---|---|
| `create` | 表不存在时创建 | 表已存在则报错；不接受 `expected_version` |
| `append`（默认） | 创建或追加 | 已有表要求 schema 一致 |
| `overwrite` | 替换当前内容，保留已有列的类型约束 | 旧版本仍可按版本号读取 |
| `merge` | 按主键更新已有行的部分列 | 见下一节 |

其他参数：

- `schema`：显式指定 Arrow 类型。给了 schema，空输入也能创建或覆盖为空表；没有 schema 的空输入报错。
- `expected_version`：提交时检查表仍在这个版本，否则报并发冲突。
- 声明返回 Dataset；通过 `result = rows.write_lance(...).run()` 的 `result.write_receipts` 读取已确认回执。不再接受旧立即执行接口的 `return_receipt` 参数。
- `when`：选择要写出的行，所有原始行仍向下游传递。`output_ref`：只给选中的行添加已确认表引用。
- `storage_options`：对象存储的访问参数。

## 只更新部分列：`mode='merge'`

```python
patch = data.from_items([{"id": 1, "title": "updated a"}, {"id": 2, "title": "updated b"}])
patch.write_lance("/data/items.lance", mode="merge", on="id").run()
```

- `on` 是主键列（可以是多列）。键必须唯一、非空。
- 默认更新输入里所有非主键列；`update_columns=[...]` 可以显式限定，输入的列与它不一致时报错。
- 输入里没有的列保持原值；输入里显式的 null 会把该值清空。
- 目标表里找不到的键由 `when_not_matched` 决定：

| `when_not_matched` | 行为 |
|---|---|
| `error`（默认） | 报错，不提交 |
| `ignore` | 跳过这些行 |
| `insert` | 插入为新行，输入里没有的列为 null |

- 普通 merge 不隐式扩展目标字段。新增字段需使用本地绝对路径、固定 `expected_version`，并在 `schema` 中只声明原主键和新增的可空基础类型字段；`when_not_matched` 仅支持 error/ignore，不带 storage_options。不能同时修改旧列或任意改变已有类型。

## 失败时会怎样

- 键重复、键为空、列不匹配、类型不符、找不到键（默认策略下）都会在提交前报错，表保持原版本。
- 中断后通过 `Dataset.run(resume=原结果／引用／目录)` 继续。恢复核对原准备材料、目标版本和回执，不重复已确认的发布；无法核实的结果保持 `UNKNOWN_EFFECT`，连接失败不能当作未写入证明。
- 旧版本始终保留，可以按版本号读回。

## 大表上的 merge

物理写入方式由平台选择，没有需要调的参数。满足下列条件时，平台只重写被更新的列，不读也不重写其余列：

- `when_not_matched` 为默认的 `error`；
- 输入至少更新一个非主键列，并且至少有一个目标列不在输入里；
- 输入直接来自固定版本的 Lance 读取（没有过滤和回调），且行数不超过目标表；
- 涉及的字段不是 Blob 或 Arrow 扩展类型。

其他情况按 Lance 的默认方式写入，无索引时通常会重写整行。

需要知道的限制：

- 只改少量行也可能写出较多数据：替换的列文件以数据分片为单位。
- 大补丁的 merge 需要较多内存。平台会限制它的内存和临时磁盘用量，超出时停止并报错，表保持原版本；不会自动换一种更省内存的方式重试。
- 这项优化目前只在 Linux 本地执行时启用。

`overwrite` 不隐式删除旧列或改变已有类型；缺失的可空列补 null，缺失的非空列拒绝。新列须有明确的可空类型。保留模型失败行的标准写法见[调用大模型](llm.md#保留失败行并写表)。
