# 流式执行与并发

`Dataset.map` 默认逐行串行执行。给它加上并发参数，这个节点就按流式方式运行：多行同时处理，节点之间用有界队列连接，下游慢了会自动让上游等待。

## 快速开始

```python
from demiflow import data

def prepare(row, *, scale):
    return {**row, "value": row["value"] * scale}

result = (
    data.from_items([{"value": i} for i in range(12)])
    .map(prepare, fn_kwargs={"scale": 2},
         concurrency=4, queue_depth=2, execution="thread", label="prepare")
    .materialize()
)
print(sorted(row["value"] for row in result.take_all(max_rows=1000, max_bytes=8 * 1024**2)))
# [0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22]
```

并发执行不保证输出顺序，所以例子里先排序再打印。

## 调度参数

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `concurrency` | `1` | 这个节点最多同时处理多少行 |
| `queue_depth` | 等于 `concurrency` | 这个节点的输入队列最多排多少行 |
| `execution` | `'inline'` | `'inline'` 在事件循环里执行；`'thread'` 用这个节点专用的线程池 |
| `catch` | `()` | 异常类型的 tuple；命中的行被丢弃并计数，不重试 |
| `label` | 函数名 | 统计里显示的节点名 |
| `callable_scope` | `'stage'` | `'stage'` 整个节点共用一个可调用对象；`'worker'` 每个 worker 一个独立实例 |

选择 `execution`：

- 函数里有阻塞 I/O（HTTP 请求、读文件），或调用会释放 GIL 的库，用 `'thread'`。
- `'inline'` 的同步函数会占住事件循环，只增大 `concurrency` 不会让它并行。
- 纯 Python 的 CPU 计算用线程不会线性加速。
- 同步和异步函数都通过 `map` 声明；异步函数使用 inline 执行。

## 怎么执行

| 方法 | 行为 |
| --- | --- |
| `run()` | 执行整条链，返回确认后的 `RunResult`，不收集业务行 |
| `materialize()` | 执行并把结果固定下来，之后可以用有界 `take_all` 读取，也可以继续聚合或做关系运算 |
| `take` / `take_all` / `iter_rows` / `iter_batches` | 直接执行并交付有界结果或迭代器 |

`write(target, mode=...)` 声明惰性写入，随后通过 `run()` 或其他消费动作执行；`count()` 也是惰性聚合。上述消费动作不要求先调用 `run()`。

Local 和 Ray Core 复用同一数据流运行时。运行配置通过 `run(execution=ExecutionConfig(...))` 传入。

## 处理异常

没有声明的异常会终止整条流。只想跳过坏行时用 `catch`：

```python
def parse(row):
    if row["value"] % 5 == 0:
        raise ValueError("bad row")
    return row

stats = (
    data.from_items([{"value": i} for i in range(12)])
    .map(parse, catch=(ValueError,), concurrency=2, label="parse")
    .run()
)
print(stats.committed_output_rows)  # 9
print(stats.run_ref)               # 原运行目录和身份
```

- `catch` 只管逐行调用抛出的异常。读数据源、写表、对象构造和清理的失败不会被它吞掉。
- 流因异常终止时，调用方拿到的是原异常类型（`ValueError`、`KeyError`、`TimeoutError` 等常见内置类型）。自定义的子类会还原成它最近的内置父类，例如 `class BadRecord(ValueError)` 还原为 `ValueError`，报文不变。
- `run(stall_timeout=秒数)`：所有节点在这段时间内都没有进展时抛 `StallError`。
- 线程不能被强制终止。有阻塞 I/O 的函数要自己设置超时。

## 有状态的处理：每个 worker 一个实例

需要每个 worker 各自持有状态（连接、计数器、模型句柄）时，传入**类**并设置 `callable_scope='worker'`：

```python
class Normalize:
    def __init__(self, offset):
        self.offset = offset

    def __call__(self, row):
        return {**row, "value": row["value"] + self.offset}

stats = (
    data.from_items([{"value": i} for i in range(100)])
    .map(Normalize, fn_constructor_args=[3], callable_scope="worker",
         concurrency=4, execution="thread", label="normalize")
    .run()
)
```

- 实例在第一行到达时创建，最多 `concurrency` 个；一个实例不会同时处理两行。
- 可选的生命周期方法：`astart`（开始前一次）、`astop`（节点处理完后）、`aclose`（退出时）。失败和取消时也会清理。
- 隔离的只是实例自己的属性。构造参数里传进来的共享对象仍然是共享的，需要自己保证线程安全。
- worker 不绑定固定的操作系统线程，不要依赖线程亲和性。
- 默认的 `'stage'` 下，整个节点共用一个函数或实例，线程安全由调用方负责。

## 返回值规则

- 整行 `map`：返回完整的行映射；筛选通过 `filter` 表达。
- 用 `inputs` / `output` / `outputs` 绑定字段时，未涉及的字段原样保留；此时返回 `None` 是一个合法的列值，不表示丢行。

## 顺序与重复执行

- `concurrency=1` 的 inline 节点按收到的顺序处理。多线程、多 worker 的输出顺序不保证；依赖顺序的逻辑要自己处理。
- 普通 `map` 不保证副作用只发生一次：运行中断后恢复时，尚未提交的行可能重新执行。
- 新运行使用 `ds.run(directory="runs/example")`；中断后重建同一 Dataset 声明，再用 `ds.run(resume="runs/example")` 显式继续。也可传原 `RunRef` 或未完成的 `RunResult`，无需手动管理运行上下文。已完成运行不能再次继续。

## 内存估算

并发和队列大小约束行数。执行还会按已准入的字节预算核算输入、输出、保留的原生缓冲、回调状态和 checkpoint 窗口；小切片也可能持有较大的父缓冲。

实际并发同时受声明的并发上限和调用窗口限制。窗口满后，新调用等待已准入的调用及异步保存释放容量，不会自动扩大资源。不可拆分的单行、状态镜像或原生分配无法放入额度时明确失败。

宽行场景可先投影所需字段、限制响应大小，再降低并发或队列深度。普通 Python 回调仍需约束临时分配和 I/O 超时，引擎不能为它们施加进程内分配硬上限。

## 结果与进度

`run()` 返回 `RunResult`：`run_ref` 标识原运行，`completion` 表示完成原因，`committed_output_rows` 是已确认行数（可能为 `None`），`write_receipts` 保存各写入节点最后确认的回执。需要运行中的统计时，通过 `on_progress` 回调接收 `StreamStats`。回调不参与提交决策。

独立运行遇到工作进程连接丢失，可在原恢复校验及清理通过后自动继续一次，沿用同一身份和剩余预算；取消、业务异常和外部结果未知不会触发这一重试。调用进程本身退出后，需要宿主重新启动并显式继续。

长动作默认约每 30 秒输出一次仍在运行的提示，包含当前阶段、耗时和已确认输出行数；后者暂时不变不等于死锁。更细的业务进度用 `on_progress` 观察。
