# 获取、运行与文档

下载使用当前公开算子 `Dataset.map_fetch`。它取得完整原始内容并校验，不解析网页、解码图片或作业务筛选。

## 下载

```python
from demiflow import data
from demiflow.collect import FetchPolicy

flow = data.from_items([
    {"id": "a", "request": "https://example.org/page"},
]).map_fetch(
    policy=FetchPolicy(max_object_bytes=1024 * 1024),
    layout="bytes", max_bytes=1024 * 1024, concurrency=2,
)
rows = flow.take_all(max_rows=10, max_bytes=4 * 1024**2)
print(rows[0]["result"])
```

`request` 是请求列，`output` 是结果列，默认分别为 `request`、`result`。空请求透传空值，不发出 I/O。输出顺序不保证。

- `layout="reference"` 是默认值，结果中的 `raw_ref` 引用原运行存储中的已验证材料。
- `layout="bytes"` 将原始字节放入结果的 `body`，受 `max_bytes` 和运行内存额度约束。
- 已验证的输入材料引用复用原依赖。外部本地 URI/SHA256 引用需要声明 `policy.local=LocalSource(...)`；根目录、重定位和布局随运行固定，不搜索目录猜测路径。
- 本地文件错误返回 `status="error"`；业务可以用普通 `filter` 筛选或在 `map` 中报错。取消、资源不足和无法确认的持久化失败不能当成成功结果。

## 运行与继续

立即取回有界结果可以直接使用 `take_all`，无需先调用 `run()`。需要明确运行目录和继续执行时：

```python
result = flow.run(directory="runs/fetch")
print(result.run_ref)
```

中断后重建同一个 Dataset 声明，再显式执行：

```python
result = flow.run(resume="runs/fetch")
```

也可传原 `RunRef` 或未完成的 `RunResult`；已完成运行不能再次继续。已确认的原始材料复用于恢复。工作进程配置通过 `run(execution=ExecutionConfig(...))` 传入，不需要用户创建运行上下文。

## 请求与资源

`FetchPolicy` 控制单对象大小、尝试次数、总超时、重定向和来源配置。凭据通过 `Secret("环境变量名")` 引用；内网或本机测试需要明确声明 `HttpSource(allow_private=True)`。来源约束在恢复时保持一致。

并发和队列限制行数，不能替代单对象字节上限。下载完成不表示内容已获业务认可；解析、图片解码及质量判断应接在后续算子中。原始材料引用仍受运行的保留关系约束，不能当作无限期独立保留的外部文件。

旧队列模块及 `enqueue`、`read_queue`、`ack_queue` 和队列示例已退役，不作为当前 SDK 用法。具体签名和文档处理接口通过 `demiflow forge context --root . --api Dataset.map_fetch` 及相关公开 API 查询。

`Dataset.write_datasink(sink)` 保留为惰性写入声明，通过 `run()` 或其他 Dataset 消费动作执行，沿用目标自身的提交与恢复能力。
