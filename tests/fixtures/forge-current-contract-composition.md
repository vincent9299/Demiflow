# Forge 静态接线测试输入：题目筛选组合（现行写入声明）

本文件只是 `tests/test_forge_flow_checks.py` 的 `composition` fixture 读取的测试输入，不是设计方案、规约或标准，
也不替代任何现行文档。测试按顺序取出下面两个 Python 代码块：第一个写成 `operators/question_rules.py`，
第二个写成 `flows/questions.py`。

## 出处

两个代码块取自历史测试材料 `tests/fixtures/forge-stage2-contract-design-20261102.md`
（第 361–388 行的算子块与第 400–447 行的 Flow 块）。该历史文件保持原样，不再被测试读取。

## 与历史代码块的差别

- 算子块：逐字节相同。
- Flow 块只有两处不同：
  - 增加一行 `from demiflow.lance import LanceWriteSpec`；
  - 结尾由直接写入动作
    `selected.write_lance(target["uri"], mode="create", return_receipt=True)`
    改为图内写入声明加消费动作
    `selected.write(LanceWriteSpec(target["uri"], mode="create"), mode="create").run()`。

## 为什么更新

`Dataset.write_lance` 直接动作已退出公开接口（提交 f520a596）。写入现在是图内屏障
`Dataset.write(LanceWriteSpec(...), mode=...)`，由 `run()` 消费并给出写入确认。读取、两次 map、join、filter
的接线、字段、阈值参数与目标表都没有变化。

## 算子

```python
from typing import TypedDict


class SelectionRow(TypedDict):
    selected: bool


def normalize_question(text: str | None, *, max_chars: int = 4096) -> str:
    """将空题面归一为空串，合并空白；拒绝超长输入。"""
    if not 1 <= max_chars <= 4096:
        raise ValueError("max_chars must be within 1..4096")
    if text is None:
        return ""
    if len(text) > max_chars:
        raise ValueError("question exceeds max_chars")
    return " ".join(text.split())


def above_threshold(score: float, *, minimum: float) -> bool:
    """评分与阈值均在 0..1，返回本条是否达标。"""
    if not 0.0 <= score <= 1.0 or not 0.0 <= minimum <= 1.0:
        raise ValueError("score and minimum must be within 0..1")
    return score >= minimum


def keep_selected(row: SelectionRow) -> bool:
    """filter 只消费 selected 字段，其余列由原生节点保留。"""
    return row["selected"]
```

## Flow

```python
from demiflow import data
from demiflow.lance import LanceWriteSpec
from operators.question_rules import (
    normalize_question,
    above_threshold,
    keep_selected,
)


def _select(*, candidates, scores, target, minimum):
    source = data.read_lance(
        candidates["uri"], version=candidates["version"],
        columns=["case_id", "question", "image_uri"],
    )
    normalized = source.map(
        normalize_question,
        inputs={"text": "question"},
        output="normalized_question",
        fn_kwargs={"max_chars": 4096},
    )
    grades = data.read_lance(
        scores["uri"], version=scores["version"],
        columns=["case_id", "score"],
    )
    joined = normalized.join(grades, on="case_id", how="inner")
    marked = joined.map(
        above_threshold,
        inputs={"score": "score"},
        output="selected",
        fn_kwargs={"minimum": minimum},
    )
    selected = marked.filter(keep_selected)
    return selected.write(
        LanceWriteSpec(target["uri"], mode="create"),
        mode="create",
    ).run()


def select_a(*, candidates, scores, target):
    """方案 A：评分至少 0.80。"""
    return _select(
        candidates=candidates, scores=scores, target=target, minimum=0.80,
    )


def select_b(*, candidates, scores, target):
    """方案 B：评分至少 0.90。"""
    return _select(
        candidates=candidates, scores=scores, target=target, minimum=0.90,
    )
```
